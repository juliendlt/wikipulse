"""Tables du lac, déclarées dans `config/tables.yaml`.

Le code désigne une table par son identifiant, `<couche>.<table>`
(`silver.regional_energy`) ; son chemin dans le lac et sa version viennent du YAML.
"""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import yaml

from .settings import CONFIG_DIR

TABLES_FILE = CONFIG_DIR / "tables.yaml"
LAYERS = ("bronze", "silver", "gold")


@dataclass(frozen=True)
class Table:
    # Identifiant utilisé par le code : `silver.regional_energy`.
    name: str
    # Chemin dans le lac, relatif à sa racine : `silver/regional_energy`.
    path: str
    # Version du schéma de la table, augmentée à chaque changement incompatible.
    version: int


def load_tables(file: Path = TABLES_FILE) -> dict[str, Table]:
    """Tables du YAML, par identifiant. Une couche inconnue ou un champ absent ou en
    trop fait échouer le chargement."""
    with open(file, encoding="utf-8") as stream:
        layers = yaml.safe_load(stream) or {}
    unknown = sorted(set(layers) - set(LAYERS))
    if unknown:
        raise ValueError(f"{file.name} : couche inconnue {', '.join(unknown)} (parmi {', '.join(LAYERS)})")
    tables = {}
    for layer, entries in layers.items():
        for key, fields in (entries or {}).items():
            name = f"{layer}.{key}"
            try:
                tables[name] = Table(name=name, **fields)
            except TypeError as error:
                raise ValueError(f"{file.name} : table {name} mal déclarée (attendu : path, version)") from error
    return tables


TABLES = load_tables()


def get_table(name: str) -> Table:
    if name not in TABLES:
        raise KeyError(f"Table {name} absente de config/{TABLES_FILE.name}")
    return TABLES[name]
