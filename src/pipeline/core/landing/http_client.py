"""Requête HTTP avec la bibliothèque standard : délai maximal et nouvelles tentatives."""

from __future__ import annotations

import http.client
import logging
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping

logger = logging.getLogger(__name__)

USER_AGENT = "wikipulse (projet data)"
TIMEOUT_SECONDS = 30
RETRIES = 3
# Attente avant la tentative n : n × BACKOFF_SECONDS.
BACKOFF_SECONDS = 5


class SourceUnavailableError(Exception):
    """La source n'a pas répondu correctement. Le message est lisible tel quel."""


def http_get(url: str, params: Mapping[str, str], label: str) -> bytes:
    """Contenu brut de `url`. Une erreur réseau, un 5xx ou un 429 est retenté ; un autre
    4xx ne l'est pas. `label` nomme la source dans les messages."""
    full_url = f"{url}?{urllib.parse.urlencode(params)}" if params else url
    request = urllib.request.Request(full_url, headers={"User-Agent": USER_AGENT})
    last_error = ""
    for attempt in range(1, RETRIES + 1):
        try:
            with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:
                content = response.read()
            logger.info("%s : %d octets reçus (tentative %d)", label, len(content), attempt)
            return content
        except urllib.error.HTTPError as error:
            last_error = f"HTTP {error.code} {error.reason}"
            if 400 <= error.code < 500 and error.code != 429:
                break
        # HTTPException : réponse coupée en cours de lecture (IncompleteRead).
        except (urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError) as error:
            last_error = str(getattr(error, "reason", error))
        logger.warning("%s : tentative %d/%d en échec (%s)", label, attempt, RETRIES, last_error)
        if attempt < RETRIES:
            time.sleep(BACKOFF_SECONDS * attempt)
    raise SourceUnavailableError(f"{label} injoignable : {last_error}")
