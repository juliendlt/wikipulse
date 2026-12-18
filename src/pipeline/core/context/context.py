"""Context : ce dont une étape a besoin pour s'exécuter, construit par l'ExecutionContext."""

from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

from pipeline.core.config.tables import get_table
from pipeline.core.spark import lake

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

    from pipeline.core.storage import Storage


@dataclass
class Context:
    """Session Spark et stockage partagés par les étapes d'une exécution. Une table est désignée par son
    identifiant de `config/tables.yaml` : `silver.regional_energy`."""

    spark: SparkSession
    appName: str
    storage: Storage

    def table_uri(self, table: str) -> str:
        """Emplacement, pour Spark, d'une table de `config/tables.yaml`."""
        return self.storage.spark_uri(get_table(table).path)

    def read(self, table: str) -> DataFrame:
        """Lit une table du lac : `silver.regional_energy`."""
        return lake.read_delta(self.spark, self.table_uri(table))

    def write(self, df: DataFrame, table: str, key: list[str] | None = None) -> int | None:
        """Remplace une table du lac ; retourne le nombre de lignes écrites.

        `key` est la clé de la table (silver et gold) : si elle est vide, absente ou en
        double dans `df`, l'étape échoue et la table en place n'est pas remplacée.
        """
        if key:
            lake.check_key(df, table, key)
        return lake.write_delta(df, self.table_uri(table))

    def append(self, df: DataFrame, table: str, key: list[str]) -> int | None:
        """Ajoute à une table historisée les lignes de `df` dont la clé n'y est pas encore
        (bronze : `_source_file`) ; retourne le nombre de lignes ajoutées. Les lignes en
        place ne sont ni modifiées ni supprimées."""
        return lake.append_delta(df, self.table_uri(table), key)

    def merge(self, df: DataFrame, table: str, key: list[str]) -> int | None:
        """Fusionne `df` dans une table historisée, par sa clé ; retourne le nombre de
        lignes ajoutées ou mises à jour. Les lignes absentes de `df` sont conservées."""
        lake.check_key(df, table, key)
        return lake.merge_delta(df, self.table_uri(table), key)

    def stop(self) -> None:
        if self.spark is not None:
            self.spark.stop()
