"""Extraction d'eco2mix régional : les dernières heures, en CSV, vers la landing."""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime, timedelta

from ...core.context import Context
from ...core.landing.files import purge, save
from ...core.landing.http_client import http_get
from . import LANDING_FOLDER, SOURCE

logger = logging.getLogger(__name__)

# Fenêtre demandée à chaque extraction. ECO2MIX_LOOKBACK_HOURS l'élargit le temps d'une
# exécution, pour recharger l'historique (lancement manuel du workflow).
LOOKBACK_HOURS = int(os.environ.get("ECO2MIX_LOOKBACK_HOURS") or 48)
# Fichiers plus anciens supprimés à chaque extraction : le bronze en garde le contenu.
RETENTION_DAYS = 3

URL = "https://odre.opendatasoft.com/api/explore/v2.1/catalog/datasets/eco2mix-regional-tr/exports/csv"
PARAMS = {
    # L'ordre des colonnes est celui du schéma bronze (`bronze.SCHEMA`).
    "select": "code_insee_region,libelle_region,date_heure,consommation,eolien,solaire",
    "where": f"date_heure >= now(hours=-{LOOKBACK_HOURS}) and eolien is not null",
    "order_by": "date_heure",
    "delimiter": ";",
}


def count_csv_rows(content: bytes) -> int:
    """Lignes de données d'un CSV (en-tête et lignes vides exclues)."""
    lines = [line for line in content.decode("utf-8-sig").splitlines() if line.strip()]
    return max(len(lines) - 1, 0)


def regional_energy(ctx: Context) -> int:
    """Dépose l'extraction du jour ; une réponse vide ne dépose rien : le bronze
    n'a alors rien à ajouter."""
    now = datetime.now(UTC)
    content = http_get(URL, PARAMS, SOURCE.label)
    rows = count_csv_rows(content)
    if rows == 0:
        logger.warning("%s : réponse vide, aucun fichier déposé ; les données précédentes restent en place", SOURCE.label)
    else:
        path = save(ctx.storage, LANDING_FOLDER, content, "csv", now)
        logger.info("%d lignes déposées dans %s", rows, path)
    purged = purge(ctx.storage, LANDING_FOLDER, now - timedelta(days=RETENTION_DAYS))
    logger.info("%d fichier(s) de plus de %d jours supprimé(s)", purged, RETENTION_DAYS)
    return rows
