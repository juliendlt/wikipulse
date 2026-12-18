"""Source d'exemple du template : RTE eco2mix régional temps réel, publié par ODRÉ
(production électrique par filière et par région, au quart d'heure).

À supprimer quand la première vraie source du projet est branchée.
"""

from ..source import Source

SOURCE = Source(
    key="eco2mix",
    label="RTE eco2mix régional temps réel (ODRÉ)",
    license="Licence Ouverte Etalab 2.0",
    url="https://odre.opendatasoft.com/explore/dataset/eco2mix-regional-tr/",
)

# Dossier des fichiers extraits, sous la landing.
LANDING_FOLDER = "odre/eco2mix_regional"
