"""Description d'une source de données : d'où elle vient et sous quelle licence."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Source:
    key: str
    # Libellé lisible, utilisé dans les logs et la documentation.
    label: str
    license: str
    url: str
