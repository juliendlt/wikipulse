"""Environnement `github` : GitHub Actions, données sur un stockage objet S3 (ici
Backblaze B2, par son API compatible S3)."""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

from pipeline.core.context.executionContext import ExecutionContext
from pipeline.core.storage import S3, S3Storage, Storage

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class GithubExecutionContext(ExecutionContext):
    name = "github"

    def __init__(self, s3: S3 | None = None):
        # Stockage du projet : à adapter au bucket créé pour lui (voir README).
        self.s3 = s3 or S3(
            bucket="wikipulse-lake",
            region="eu-central-003",
            endpoint="https://s3.eu-central-003.backblazeb2.com",
            prefix="wikipulse",
        )

    def get_spark(self, app_name: str) -> SparkSession:
        from pipeline.core.spark.session import build_spark

        return build_spark(app_name, self.s3)

    def get_storage(self) -> Storage:
        return S3Storage(self.s3)

    def may_write(self, force: bool = False) -> bool:
        """Les tables sur S3 n'ont pas de verrou : seul le workflow GitHub Actions, qui ne
        tourne qu'une fois à la fois, y écrit. Depuis un poste, il faut `--force`."""
        return force or os.environ.get("GITHUB_ACTIONS") == "true"
