"""Bronze eco2mix : toutes les extractions déposées dans la landing, toutes colonnes en
chaîne, historisées.

Chaque exécution ajoute au bronze les fichiers de la landing qu'il ne contient pas
encore (`_source_file`) : la landing est purgée, le bronze garde tout. Les
extractions successives se recouvrent (fenêtre glissante de 48 h) : le bronze garde
les doublons, avec `_source_file` pour savoir quelle extraction est la plus récente.
Le dédoublonnage se fait en silver.
"""

from __future__ import annotations

from pyspark.sql.types import StringType, StructField, StructType

from ...core.context import Context
from ...core.landing.files import landing_uri
from ...core.spark.lake import read_csv
from . import LANDING_FOLDER

# Colonnes demandées à l'extraction (`landing.PARAMS["select"]`), dans cet ordre.
SCHEMA = StructType(
    [
        StructField("code_insee_region", StringType(), True),
        StructField("libelle_region", StringType(), True),
        StructField("date_heure", StringType(), True),
        StructField("consommation", StringType(), True),
        StructField("eolien", StringType(), True),
        StructField("solaire", StringType(), True),
    ]
)


def regional_energy(ctx: Context) -> int | None:
    df = read_csv(ctx.spark, landing_uri(ctx.storage, LANDING_FOLDER), SCHEMA, sep=";")
    return ctx.append(df, "bronze.regional_energy", key=["_source_file"])
