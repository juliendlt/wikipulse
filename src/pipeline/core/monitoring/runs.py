"""Supervision : une ligne par étape exécutée, dans un fichier JSON Lines par mois
(`monitoring/runs/2026-12.jsonl`), dans le stockage de l'environnement.

Écrite et lue sans Spark : une étape qui fait échouer Spark est tout de même
enregistrée, et un export peut la relire sans session. Si la session ne démarre pas du tout,
la commande s'arrête avant la première étape, sans ligne de supervision.
Chaque exécution relit le fichier du mois, y ajoute ses lignes et le
réécrit ; c'est sûr parce qu'un seul écrivain tourne à la fois. Les logs détaillés
restent dans la sortie de la commande (les logs de GitHub Actions en CI) ; chaque
exécution garde le lien vers la sienne.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ...jobs import StepRun
    from ..storage import Storage

RUNS_FOLDER = "monitoring/runs"
# Mois relus pour la supervision, mois en cours compris.
MONTHS_READ = 3


def month_path(year: int, month: int) -> str:
    return f"{RUNS_FOLDER}/{year:04d}-{month:02d}.jsonl"


def recent_month_paths(now: datetime) -> list[str]:
    """Fichiers du mois en cours et des mois précédents, du plus récent au plus ancien."""
    paths = []
    year, month = now.year, now.month
    for _ in range(MONTHS_READ):
        paths.append(month_path(year, month))
        year, month = (year, month - 1) if month > 1 else (year - 1, 12)
    return paths


def log_url() -> str | None:
    """Lien vers les logs de l'exécution GitHub Actions en cours ; None hors CI."""
    server, repository, run_id = (os.environ.get(name) for name in ("GITHUB_SERVER_URL", "GITHUB_REPOSITORY", "GITHUB_RUN_ID"))
    if not (server and repository and run_id):
        return None
    return f"{server}/{repository}/actions/runs/{run_id}"


def to_line(run: StepRun, url: str | None) -> str:
    row = asdict(run) | {"log_url": url}
    row["started_at"] = run.started_at.astimezone(UTC).isoformat()
    row["ended_at"] = run.ended_at.astimezone(UTC).isoformat()
    return json.dumps(row, ensure_ascii=False)


def from_line(line: str) -> dict[str, Any]:
    row = json.loads(line)
    row["started_at"] = datetime.fromisoformat(row["started_at"])
    row["ended_at"] = datetime.fromisoformat(row["ended_at"])
    return row


def save_runs(runs: list[StepRun], storage: Storage) -> None:
    """Ajoute les étapes d'une exécution au fichier de leur mois (celui de la première étape)."""
    if not runs:
        return
    started = runs[0].started_at.astimezone(UTC)
    path = month_path(started.year, started.month)
    url = log_url()
    lines = "".join(to_line(run, url) + "\n" for run in runs)
    storage.write_file(path, storage.read_file(path) + lines.encode("utf-8"))


def load_runs(storage: Storage, now: datetime | None = None) -> list[dict[str, Any]]:
    """Étapes enregistrées sur les derniers mois, de la plus récente à la plus ancienne ;
    [] si rien n'a encore été enregistré."""
    runs = []
    for path in recent_month_paths(now or datetime.now(UTC)):
        content = storage.read_file(path).decode("utf-8")
        runs += [from_line(line) for line in content.splitlines() if line.strip()]
    return sorted(runs, key=lambda run: run["started_at"], reverse=True)
