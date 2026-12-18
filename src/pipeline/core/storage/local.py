"""Stockage local : un dossier du disque (`data/` dans le projet)."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from .base import Storage


class LocalStorage(Storage):
    def __init__(self, root: Path):
        self.root = root

    def uri(self, path: str) -> str:
        return str(self.root / path)

    def spark_uri(self, path: str) -> str:
        return str(self.root / path)

    def storage_options(self) -> dict[str, str] | None:
        return None

    def read_file(self, path: str) -> bytes:
        file = self.root / path
        return file.read_bytes() if file.exists() else b""

    def write_file(self, path: str, content: bytes) -> None:
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        # Fichier temporaire puis renommage : ni Spark ni un arrêt en cours d'écriture
        # ne voient un fichier à moitié écrit.
        partial = file.with_name(f".{file.name}.partial")
        partial.write_bytes(content)
        partial.replace(file)

    def list_files(self, folder: str) -> list[tuple[str, datetime]]:
        directory = self.root / folder
        if not directory.is_dir():
            return []
        files = []
        for file in sorted(directory.iterdir()):
            # Les fichiers temporaires (`.nom.partial`) ne sont pas des données.
            if file.is_file() and not file.name.startswith("."):
                modified_at = datetime.fromtimestamp(file.stat().st_mtime, UTC)
                files.append((f"{folder.strip('/')}/{file.name}", modified_at))
        return files

    def delete_file(self, path: str) -> None:
        (self.root / path).unlink()
