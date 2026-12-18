"""Stockage des données d'un environnement : `Storage` et ses implémentations."""

from .base import Storage
from .local import LocalStorage
from .s3 import S3, S3Storage

__all__ = ["S3", "LocalStorage", "S3Storage", "Storage"]
