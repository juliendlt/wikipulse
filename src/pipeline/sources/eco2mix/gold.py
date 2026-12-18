"""Gold eco2mix : production éolienne et consommation par région et par jour."""

from __future__ import annotations

from typing import TYPE_CHECKING

from pyspark.sql import functions as F

from ...core.context import Context

if TYPE_CHECKING:
    from pyspark.sql import DataFrame

# Durée d'une mesure eco2mix, en heures : une puissance moyenne en MW × 0,25 h = une énergie en MWh.
MEASURE_HOURS = 0.25
# Un jour compte 96 quarts d'heure ; en dessous de ce nombre il est dit incomplet (90 %).
MIN_QUARTER_HOURS = 86
# Les jours sont ceux du calendrier français.
DAY_TIME_ZONE = "Europe/Paris"


def transform(energy: DataFrame) -> DataFrame:
    """Bilan par région et par jour (heure de Paris), une ligne par région et par jour.

    - `wind_energy_mwh`, `consumption_mwh` : énergie du jour, somme des puissances
      moyennes de chaque quart d'heure × 0,25 h ;
    - `wind_coverage_pct` : production éolienne / consommation du jour ;
    - `is_complete` : le jour compte assez de quarts d'heure pour être comparé aux autres.
    """
    day = F.to_date(F.from_utc_timestamp(F.col("measured_at"), DAY_TIME_ZONE))

    return energy.groupBy(F.col("region_code"), day.alias("day")).agg(
        F.max("region_name").alias("region_name"),
        F.count("*").cast("int").alias("measure_count"),
        (F.count("*") >= F.lit(MIN_QUARTER_HOURS)).alias("is_complete"),
        F.round(F.sum("wind_mw") * F.lit(MEASURE_HOURS), 1).alias("wind_energy_mwh"),
        F.round(F.sum("consumption_mw") * F.lit(MEASURE_HOURS), 1).alias("consumption_mwh"),
        # try_divide : une consommation nulle donne null au lieu de faire échouer l'étape en mode ANSI.
        F.round(F.try_divide(F.sum("wind_mw"), F.sum("consumption_mw")) * F.lit(100), 2).alias("wind_coverage_pct"),
        F.max("measured_at").alias("last_measured_at"),
    )


def regional_energy_daily(ctx: Context) -> int | None:
    df = transform(ctx.read("silver.regional_energy"))
    return ctx.write(df, "gold.regional_energy_daily", key=["region_code", "day"])
