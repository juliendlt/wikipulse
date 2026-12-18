"""Landing : dépôt des fichiers bruts extraits des sources, dans le dossier `raw/` du
stockage.

Chaque extraction dépose un fichier horodaté (`20261214T154020Z.csv`) dans le dossier
de sa source. Le bronze relit tout le dossier ; les fichiers trop anciens sont purgés.
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ..storage import Storage


def file_name(landed_at: datetime, extension: str) -> str:
    return f"{landed_at.astimezone(UTC):%Y%m%dT%H%M%SZ}.{extension}"


def folder_path(folder: str) -> str:
    """Chemin, dans le stockage, du dossier d'une source (`odre/eco2mix_regional`)."""
    return f"raw/{folder.strip('/')}"


def save(storage: Storage, folder: str, content: bytes, extension: str, landed_at: datetime) -> str:
    """Dépose `content` dans le dossier de la source ; retourne son emplacement."""
    path = f"{folder_path(folder)}/{file_name(landed_at, extension)}"
    storage.write_file(path, content)
    return storage.uri(path)


def purge(storage: Storage, folder: str, before: datetime) -> int:
    """Supprime les fichiers déposés avant `before` ; retourne leur nombre."""
    old = [path for path, modified_at in storage.list_files(folder_path(folder)) if modified_at < before]
    for path in old:
        storage.delete_file(path)
    return len(old)


def landing_uri(storage: Storage, folder: str) -> str:
    """Emplacement, pour Spark, du dossier d'une source."""
    return storage.spark_uri(folder_path(folder))
