import io
import os
import re
import shutil
import subprocess
import sys
from datetime import UTC, datetime

import pytest

from pipeline.core.context import LocalExecutionContext


class FakeS3:
    """Le sous-ensemble de l'API boto3 utilisé par le stockage S3, en mémoire."""

    def __init__(self):
        self.objects: dict[tuple[str, str], tuple[bytes, datetime]] = {}

    def put_object(self, Bucket, Key, Body):
        self.objects[(Bucket, Key)] = (Body, datetime.now(UTC))

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[(Bucket, Key)][0])}

    def delete_object(self, Bucket, Key):
        del self.objects[(Bucket, Key)]

    def get_paginator(self, name):
        assert name == "list_objects_v2"
        client = self

        class Paginator:
            def paginate(self, Bucket, Prefix):
                contents = [
                    {"Key": key, "Size": len(body), "LastModified": modified}
                    for (bucket, key), (body, modified) in client.objects.items()
                    if bucket == Bucket and key.startswith(Prefix)
                ]
                yield {"Contents": contents} if contents else {}

        return Paginator()


class NoSparkExecutionContext(LocalExecutionContext):
    """Environnement local sans session Spark : pour les étapes qui n'en ont pas besoin."""

    def get_spark(self, app_name):
        return None


@pytest.fixture
def local_execution(tmp_path) -> NoSparkExecutionContext:
    """Environnement local dont les données sont dans un dossier temporaire."""
    return NoSparkExecutionContext(data_dir=tmp_path / "data")


@pytest.fixture
def fake_s3() -> FakeS3:
    return FakeS3()


def _java_major() -> int:
    if shutil.which("java") is None:
        return 0
    output = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr
    match = re.search(r'version "(\d+)(?:\.(\d+))?', output)
    if not match:
        return 0
    major = int(match.group(1))
    return int(match.group(2)) if major == 1 else major


@pytest.fixture(scope="session")
def spark():
    """Session Spark locale partagée par tous les tests (sans Delta, pour la vitesse).

    Spark 4 demande Java 17 ou plus : sans lui, les tests qui utilisent cette fixture
    sont ignorés (le conteneur et la CI l'ont toujours).
    """
    if _java_major() < 17:
        pytest.skip("Spark 4 demande Java 17 ou plus")
    from pyspark.sql import SparkSession

    # Sous Windows, Spark cherche `python3` pour ses processus Python : on lui donne celui des tests.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # Comme en production : un `cast` invalide fait échouer la transformation.
        .config("spark.sql.ansi.enabled", "true")
        .getOrCreate()
    )
    yield session
    session.stop()
