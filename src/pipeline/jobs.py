"""Jobs : la liste ordonnée des étapes de chaque source, et leur exécution.

Une étape est une fonction `étape(ctx) -> lignes écrites`. Dans un job, les étapes
s'exécutent dans l'ordre (landing → bronze → silver → gold) ; après un échec, les
suivantes ne sont pas lancées. Les extractions ne dépendent d'aucune autre source ;
un gold qui lit le gold d'une autre source demande que le job de celle-ci ait tourné.
"""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime

from .core.context import Context
from .sources.eco2mix import bronze as eco2mix_bronze
from .sources.eco2mix import gold as eco2mix_gold
from .sources.eco2mix import landing as eco2mix_landing
from .sources.eco2mix import silver as eco2mix_silver

logger = logging.getLogger(__name__)

Step = Callable[[Context], int | None]

# Un job par source. `eco2mix` est la source d'exemple du template.
JOBS: dict[str, list[Step]] = {
    "eco2mix": [
        eco2mix_landing.regional_energy,
        eco2mix_bronze.regional_energy,
        eco2mix_silver.regional_energy,
        eco2mix_gold.regional_energy_daily,
    ],
}

# Longueur maximale du message d'erreur gardé dans la supervision ; la trace complète
# est dans les logs de l'exécution.
ERROR_MAX_LENGTH = 500

# La supervision peut être publiée : un jeton ou une clé cité dans un message d'erreur
# (URL, en-tête) est masqué.
_AUTHORIZATION = re.compile(r"""(?i)(authorization["']?\s*[:=]\s*["']?)(?:(?:bearer|basic|token)\s+)?[^\s"',;&]+""")
_SECRET = re.compile(r"""(?i)([\w-]*(?:token|api[_-]?key|password|passwd|secret)["']?\s*[=:]\s*["']?)[^\s&,;"']+""")


def step_name(step: Step) -> str:
    """`<source>.<couche>.<table>` : `eco2mix.silver.regional_energy`."""
    source, layer = step.__module__.split(".")[-2:]
    return f"{source}.{layer}.{step.__name__}"


def all_step_names() -> list[str]:
    return [step_name(step) for steps in JOBS.values() for step in steps]


@dataclass(frozen=True)
class StepRun:
    """Résultat d'une étape, enregistré dans la supervision."""

    execution_id: str
    job: str
    step: str
    status: str  # success, failed ou skipped
    started_at: datetime
    ended_at: datetime
    rows: int | None = None
    error: str | None = None


def redact(message: str) -> str:
    return _SECRET.sub(r"\1***", _AUTHORIZATION.sub(r"\1***", message))


def summarize(error: Exception) -> str:
    """Message lisible et masqué : la première ligne de l'exception, sans la trace Java de Spark."""
    first_line = (str(error).strip().splitlines() or [""])[0]
    return redact(f"{type(error).__name__} : {first_line}")[:ERROR_MAX_LENGTH]


def run_job(job: str, ctx: Context, execution_id: str, runs: list[StepRun]) -> None:
    """Exécute les étapes du job et ajoute chacune à `runs` dès qu'elle est terminée :
    après une interruption, la liste contient les étapes déjà finies."""
    failed: str | None = None
    for step in JOBS[job]:
        name = step_name(step)
        started_at = datetime.now(UTC)
        if failed is not None:
            runs.append(StepRun(execution_id, job, name, "skipped", started_at, started_at, error=f"Non lancé : {failed} en échec"))
            continue
        logger.info("Début de %s", name)
        clock = time.monotonic()
        try:
            rows = step(ctx)
        except Exception as error:
            logger.exception("Échec de %s", name)
            failed = name
            runs.append(StepRun(execution_id, job, name, "failed", started_at, datetime.now(UTC), error=summarize(error)))
        else:
            logger.info("Fin de %s : %s lignes en %.1f s", name, rows, time.monotonic() - clock)
            runs.append(StepRun(execution_id, job, name, "success", started_at, datetime.now(UTC), rows=rows))
