"""Transformations de la source d'exemple, sur de petits DataFrames écrits en ligne."""

from datetime import UTC, date, datetime, timedelta

from chispa import assert_df_equality

from pipeline.sources.eco2mix import gold, silver

BRONZE_COLUMNS = (
    "code_insee_region string, libelle_region string, date_heure string, consommation string, eolien string, "
    "solaire string, _source_file string"
)
SILVER_COLUMNS = "region_code string, region_name string, measured_at timestamp, consumption_mw double, wind_mw double"


def test_silver_types_the_columns_and_keeps_the_latest_extraction(spark):
    bronze = spark.createDataFrame(
        [
            ("44", " Grand Est", "2026-12-05T11:45:00+00:00", "5000", "1000", "10", "file:/raw/20261205T120000Z.csv"),
            # Même quart d'heure, extraction plus récente : c'est elle qui est gardée.
            ("44", "Grand Est", "2026-12-05T11:45:00+00:00", "5100", "1100", "12", "file:/raw/20261205T130000Z.csv"),
            # Quart d'heure à venir, publié vide : écarté.
            ("44", "Grand Est", "2026-12-05T12:00:00+00:00", None, None, None, "file:/raw/20261205T130000Z.csv"),
        ],
        BRONZE_COLUMNS,
    )
    expected = spark.createDataFrame(
        [("44", "Grand Est", datetime(2026, 12, 5, 11, 45, tzinfo=UTC), 5100.0, 1100.0, 12.0, "file:/raw/20261205T130000Z.csv")],
        "region_code string, region_name string, measured_at timestamp, consumption_mw double, wind_mw double, "
        "solar_mw double, source_file string",
    )

    assert_df_equality(silver.transform(bronze), expected, ignore_nullable=True)


def test_silver_empty_bronze_gives_no_row(spark):
    assert silver.transform(spark.createDataFrame([], BRONZE_COLUMNS)).count() == 0


def test_gold_sums_the_day_in_paris_time_and_flags_incomplete_days(spark):
    # Le 5 décembre à Paris commence le 4 à 23 h UTC.
    start = datetime(2026, 12, 4, 23, 0, tzinfo=UTC)

    def measures(first, count):
        return [("44", "Grand Est", first + timedelta(minutes=15 * index), 4000.0, 1000.0) for index in range(count)]

    energy = spark.createDataFrame(measures(start, 96) + measures(start + timedelta(days=1), 10), SILVER_COLUMNS)
    last = datetime(2026, 12, 5, 22, 45, tzinfo=UTC)
    expected = spark.createDataFrame(
        [
            ("44", date(2026, 12, 5), "Grand Est", 96, True, 24000.0, 96000.0, 25.0, last),
            ("44", date(2026, 12, 6), "Grand Est", 10, False, 2500.0, 10000.0, 25.0, last + timedelta(minutes=150)),
        ],
        "region_code string, day date, region_name string, measure_count int, is_complete boolean, "
        "wind_energy_mwh double, consumption_mwh double, wind_coverage_pct double, last_measured_at timestamp",
    )

    assert_df_equality(gold.transform(energy), expected, ignore_row_order=True, ignore_nullable=True)


def test_gold_zero_consumption_gives_a_null_coverage(spark):
    energy = spark.createDataFrame([("44", "Grand Est", datetime(2026, 12, 5, 11, 45, tzinfo=UTC), 0.0, 0.0)], SILVER_COLUMNS)

    assert gold.transform(energy).first().wind_coverage_pct is None
