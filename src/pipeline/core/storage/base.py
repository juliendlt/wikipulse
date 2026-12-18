"""Stockage : l'endroit où vivent les données d'un environnement, disque ou S3.

C'est le seul client qui change d'un environnement à l'autre. Il donne l'emplacement
d'un chemin de données (`silver/regional_energy`, `raw/odre/eco2mix_regional`) à Spark
et aux bibliothèques qui lisent les tables sans Spark (`deltalake`) ; ce sont eux qui
lisent et écrivent les tables.

`read_file`, `write_file`, `list_files` et `delete_file` ne concernent pas les tables :
ils servent aux fichiers écrits sans Spark, ceux de la landing (réponse d'une source
déposée telle quelle) et de la supervision.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from datetime import datetime


class Storage(ABC):
    """`path` est un chemin de données, relatif à la racine du stockage."""

    @abstractmethod
    def uri(self, path: str) -> str:
        """Emplacement pour une lecture sans Spark (bibliothèque `deltalake`)."""

    @abstractmethod
    def spark_uri(self, path: str) -> str:
        """Emplacement pour Spark."""

    @abstractmethod
    def storage_options(self) -> dict[str, str] | None:
        """Options d'une lecture sans Spark (bibliothèque `deltalake`) pour atteindre le stockage."""

    @abstractmethod
    def read_file(self, path: str) -> bytes:
        """Contenu du fichier ; vide s'il n'existe pas."""

    @abstractmethod
    def write_file(self, path: str, content: bytes) -> None:
        """Crée ou remplace le fichier, qui n'est visible qu'une fois entièrement écrit."""

    @abstractmethod
    def list_files(self, folder: str) -> list[tuple[str, datetime]]:
        """Fichiers du dossier : (chemin, date de dernière écriture) ; [] s'il n'existe pas."""

    @abstractmethod
    def delete_file(self, path: str) -> None:
        """Supprime le fichier."""
