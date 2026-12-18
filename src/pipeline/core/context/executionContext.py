"""ExecutionContext : un environnement d'exécution et les clients qu'il fournit.

Chaque environnement (`local`, `github`) est une sous-classe qui dit comment obtenir
la session Spark et le stockage. C'est le seul endroit qui sait où vivent les
données ; les étapes ne voient que le `Context`.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING

from pipeline.core.context.context import Context

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

    from pipeline.core.storage import Storage


class ExecutionContext(ABC):
    # Nom de l'environnement, choisi par `--env`.
    name: str

    def configure(self, app_name: str = "pipeline") -> Context:
        """Context d'une exécution de jobs : démarre la session Spark."""
        return Context(spark=self.get_spark(app_name), appName=app_name, storage=self.get_storage())

    @abstractmethod
    def get_spark(self, app_name: str) -> SparkSession:
        """Session Spark, avec l'accès au stockage de l'environnement."""

    @abstractmethod
    def get_storage(self) -> Storage:
        """Stockage des données : landing, tables et supervision."""

    def may_write(self, force: bool = False) -> bool:
        """Les jobs peuvent-ils écrire dans cet environnement depuis ce processus ?"""
        return True
