"""Stockage objet S3 : ses réglages, son client boto3 et le `Storage` qui s'en sert.

Les clés d'accès ne sont jamais dans le code : variables d'environnement
AWS_ACCESS_KEY_ID et AWS_SECRET_ACCESS_KEY.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import datetime

from .base import Storage


@dataclass(frozen=True)
class S3:
    bucket: str
    region: str
    # Absent pour AWS S3 ; adresse du service pour un stockage compatible.
    endpoint: str | None = None
    # Dossier du projet dans le bucket.
    prefix: str = "pipeline"

    def key(self, path: str) -> str:
        """Clé de l'objet d'un chemin de données (`monitoring/runs/2026-12.jsonl`)."""
        return f"{self.prefix}/data/{path}"


def s3_client(s3: S3):
    """Client boto3 du stockage objet ; les clés viennent des variables d'environnement AWS."""
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=s3.endpoint,
        region_name=s3.region,
        # Les sommes de contrôle ajoutées par défaut depuis boto3 1.36 ne sont pas
        # acceptées par tous les stockages compatibles S3.
        config=Config(request_checksum_calculation="when_required", response_checksum_validation="when_required"),
    )


class S3Storage(Storage):
    def __init__(self, s3: S3, client=None):
        self.s3 = s3
        self._client = client

    @property
    def client(self):
        if self._client is None:
            self._client = s3_client(self.s3)
        return self._client

    def uri(self, path: str) -> str:
        return f"s3://{self.s3.bucket}/{self.s3.key(path)}"

    def spark_uri(self, path: str) -> str:
        # Spark lit S3 par le connecteur `s3a://`.
        return f"s3a://{self.s3.bucket}/{self.s3.key(path)}"

    def storage_options(self) -> dict[str, str] | None:
        options = {
            "AWS_REGION": self.s3.region,
            # Un seul écrivain à la fois (workflow sans exécution concurrente) : pas de
            # verrou externe nécessaire pour écrire une table Delta sur S3.
            "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
        }
        if self.s3.endpoint:
            options["AWS_ENDPOINT_URL"] = self.s3.endpoint
            options["AWS_VIRTUAL_HOSTED_STYLE_REQUEST"] = "false"
        for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
            if os.environ.get(name):
                options[name] = os.environ[name]
        return options

    def _list_keys(self, prefix: str) -> list[tuple[str, datetime]]:
        pages = self.client.get_paginator("list_objects_v2").paginate(Bucket=self.s3.bucket, Prefix=prefix)
        return [(item["Key"], item["LastModified"]) for page in pages for item in page.get("Contents", [])]

    def read_file(self, path: str) -> bytes:
        key = self.s3.key(path)
        if not any(found == key for found, _ in self._list_keys(key)):
            return b""
        return self.client.get_object(Bucket=self.s3.bucket, Key=key)["Body"].read()

    def write_file(self, path: str, content: bytes) -> None:
        # Un objet S3 n'est visible qu'une fois entièrement écrit : pas de fichier temporaire.
        self.client.put_object(Bucket=self.s3.bucket, Key=self.s3.key(path), Body=content)

    def list_files(self, folder: str) -> list[tuple[str, datetime]]:
        root = self.s3.key("")
        keys = self._list_keys(self.s3.key(f"{folder.strip('/')}/"))
        return [(key.removeprefix(root), modified_at) for key, modified_at in sorted(keys)]

    def delete_file(self, path: str) -> None:
        self.client.delete_object(Bucket=self.s3.bucket, Key=self.s3.key(path))
