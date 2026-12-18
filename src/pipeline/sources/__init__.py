"""Sources de données : un dossier par source, un module par couche
(`landing`, `bronze`, `silver`, `gold`), une fonction par table."""

from .eco2mix import SOURCE as ECO2MIX

SOURCES = [ECO2MIX]
