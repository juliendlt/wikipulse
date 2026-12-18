"""Lac : lectures et écritures Spark des fichiers bruts (CSV, JSON Lines) et des tables
Delta.

Une table est un dossier Delta désigné par son emplacement, sans catalogue ; cet
emplacement est donné par le `Storage` de l'environnement.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from pyspark.sql import functions as F

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import StructType


def read_csv(spark: SparkSession, uri: str, schema: StructType, sep: str = ",") -> DataFrame:
    """Tous les CSV du dossier, avec leur schéma déclaré et la colonne `_source_file`.

    FAILFAST : une ligne malformée fait échouer la lecture au lieu de devenir des null.
    Un guillemet dans une valeur est doublé (`""`), comme dans beaucoup d'exports : sans
    `escape='"'`, Spark garderait les guillemets dans la valeur, sans erreur.

    `enforceSchema=false` : l'en-tête de chaque fichier est comparé au schéma. Une
    colonne ajoutée, retirée ou déplacée par la source fait échouer la lecture, au
    lieu de décaler les valeurs en silence.
    """
    df = (
        spark.read.options(header="true", sep=sep, mode="FAILFAST", quote='"', escape='"', encoding="UTF-8", enforceSchema="false")
        .schema(schema)
        .csv(uri)
    )
    return df.select("*", F.col("_metadata.file_path").alias("_source_file"))


def read_json_lines(spark: SparkSession, uri: str, schema: StructType) -> DataFrame:
    """Tous les fichiers JSON Lines du dossier, avec la colonne `_source_file`."""
    df = spark.read.options(mode="FAILFAST").schema(schema).json(uri)
    return df.select("*", F.col("_metadata.file_path").alias("_source_file"))


def read_delta(spark: SparkSession, uri: str) -> DataFrame:
    return spark.read.format("delta").load(uri)


class DataQualityError(Exception):
    """Une table ne respecte pas sa clé. Le message est lisible tel quel."""


def check_key(df: DataFrame, table: str, key: list[str]) -> None:
    """Contrôle d'une table avant son écriture : au moins une ligne, et une clé
    renseignée et unique. Une seule passe sur les données, en plus de l'écriture."""
    key_is_null = F.lit(False)
    for column in key:
        key_is_null = key_is_null | F.col(column).isNull()
    counts = df.agg(
        F.count(F.lit(1)).alias("row_count"),
        F.count_if(key_is_null).alias("null_key_count"),
        # count_distinct ignore les lignes dont une colonne de la clé est nulle.
        F.count_distinct(*[F.col(column) for column in key]).alias("key_count"),
    ).first()
    names = ", ".join(key)
    if counts.row_count == 0:
        raise DataQualityError(f"{table} : aucune ligne à écrire")
    if counts.null_key_count:
        raise DataQualityError(f"{table} : {counts.null_key_count} ligne(s) sans clé ({names})")
    duplicates = counts.row_count - counts.key_count
    if duplicates:
        raise DataQualityError(f"{table} : {duplicates} ligne(s) en double sur la clé ({names})")


def write_delta(df: DataFrame, uri: str) -> int | None:
    """Remplace le contenu de la table (schéma compris) et retourne le nombre de lignes
    écrites, lu dans l'historique Delta sans recalculer le DataFrame."""
    from delta.tables import DeltaTable

    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(uri)
    metrics = DeltaTable.forPath(df.sparkSession, uri).history(1).select("operationMetrics").first()[0] or {}
    rows = metrics.get("numOutputRows")
    return int(rows) if rows is not None else None


def append_delta(df: DataFrame, uri: str, key: list[str]) -> int | None:
    """Ajoute à la table les lignes de `df` dont la clé n'y est pas encore, sans toucher
    aux lignes en place : c'est ce qui conserve l'historique d'un bronze, dont la clé
    est le fichier d'origine (`_source_file`) alors que la landing est purgée. Rejouer
    le même ajout n'ajoute rien. Retourne le nombre de lignes ajoutées.

    La première fois, la table est créée. Une colonne ajoutée à `df` est ajoutée à la
    table (`mergeSchema`) ; les lignes anciennes la gardent à null.
    """
    from delta.tables import DeltaTable

    spark = df.sparkSession
    if not DeltaTable.isDeltaTable(spark, uri):
        return write_delta(df, uri)
    version_before = DeltaTable.forPath(spark, uri).history(1).select("version").first()[0]
    known = read_delta(spark, uri).select(*key).distinct()
    df.join(known, on=key, how="left_anti").write.format("delta").mode("append").option("mergeSchema", "true").save(uri)
    last = DeltaTable.forPath(spark, uri).history(1).select("version", "operationMetrics").first()
    if last["version"] == version_before:
        # Rien à ajouter : Delta n'a pas créé de version.
        return 0
    rows = (last["operationMetrics"] or {}).get("numOutputRows")
    return int(rows) if rows is not None else None


def merge_delta(df: DataFrame, uri: str, key: list[str]) -> int | None:
    """Fusionne `df` dans la table par sa clé : les lignes connues sont mises à jour, les
    nouvelles ajoutées, les autres gardées. C'est ce qui conserve l'historique d'une
    table dont la source ne livre que les derniers jours. Rejouer la même fusion ne
    change rien. Retourne le nombre de lignes ajoutées ou mises à jour.

    La première fois, la table est créée. Une colonne ajoutée à `df` est ajoutée à la
    table (`withSchemaEvolution`) ; les lignes anciennes la gardent à null.
    """
    from delta.tables import DeltaTable

    spark = df.sparkSession
    if not DeltaTable.isDeltaTable(spark, uri):
        return write_delta(df, uri)
    same_key = " AND ".join(f"target.`{column}` = source.`{column}`" for column in key)
    (
        DeltaTable.forPath(spark, uri)
        .alias("target")
        .merge(df.alias("source"), same_key)
        .withSchemaEvolution()
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    metrics = DeltaTable.forPath(spark, uri).history(1).select("operationMetrics").first()[0] or {}
    return int(metrics.get("numTargetRowsInserted", 0)) + int(metrics.get("numTargetRowsUpdated", 0))
