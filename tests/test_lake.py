"""Lecture des fichiers bruts et contrôle des clés (avec Spark)."""

import pytest
from pyspark.sql.types import StringType, StructField, StructType

from pipeline.core.spark.lake import DataQualityError, check_key, read_csv


def test_read_csv_fails_when_the_header_differs_from_the_schema(spark, tmp_path):
    schema = StructType([StructField("a", StringType(), True), StructField("b", StringType(), True)])
    expected, shifted = tmp_path / "expected", tmp_path / "shifted"
    expected.mkdir()
    shifted.mkdir()
    # Avec la marque d'ordre des octets (BOM) de certains exports.
    (expected / "file.csv").write_bytes("\ufeffa;b\n1;2\n".encode())
    (shifted / "file.csv").write_bytes(b"b;a\n1;2\n")

    rows = read_csv(spark, str(expected), schema, sep=";").collect()
    assert (rows[0].a, rows[0].b) == ("1", "2")
    assert rows[0]["_source_file"].endswith("file.csv")
    with pytest.raises(Exception, match="(?i)header"):
        read_csv(spark, str(shifted), schema, sep=";").collect()


def test_check_key_rejects_empty_null_and_duplicate_keys(spark):
    schema = "region_code string, measured_at string, wind_mw double"
    key = ["region_code", "measured_at"]
    check_key(spark.createDataFrame([("44", "t1", 1.0), ("44", "t2", 2.0)], schema), "silver.t", key)
    with pytest.raises(DataQualityError, match="aucune ligne"):
        check_key(spark.createDataFrame([], schema), "silver.t", key)
    with pytest.raises(DataQualityError, match="1 ligne\\(s\\) sans clé"):
        check_key(spark.createDataFrame([("44", None, 1.0)], schema), "silver.t", key)
    with pytest.raises(DataQualityError, match="1 ligne\\(s\\) en double"):
        check_key(spark.createDataFrame([("44", "t1", 1.0), ("44", "t1", 2.0)], schema), "silver.t", key)
