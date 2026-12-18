"""Emplacements fixes du projet : sa racine et ses fichiers de config. Ce qui dépend de
l'environnement (local ou S3) est dans `core/context/`."""

from __future__ import annotations

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[4]
CONFIG_DIR = PROJECT_ROOT / "config"
