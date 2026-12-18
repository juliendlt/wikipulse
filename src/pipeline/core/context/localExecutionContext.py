"""Environnement `local` : tout sous `data/` dans le projet."""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from pipeline.core.config.settings import PROJECT_ROOT
from pipeline.core.context.executionContext import ExecutionContext
from pipeline.core.storage import LocalStorage, Storage

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class LocalExecutionContext(ExecutionContext):
    name = "local"

    def __init__(self, data_dir: Path = PROJECT_ROOT / "data"):
        self.data_dir = data_dir

    def get_spark(self, app_name: str) -> SparkSession:
        from pipeline.core.spark.session import build_spark

        return build_spark(app_name)

    def get_storage(self) -> Storage:
        return LocalStorage(self.data_dir)
