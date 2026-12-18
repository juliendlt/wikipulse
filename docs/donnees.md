# Dictionnaire de données

Une section par table, tenue à jour par la factory à chaque US.

Les tables `regional_energy*` sont celles de la source d'exemple `eco2mix` : à supprimer avec elle.

## silver.regional_energy

| | |
|---|---|
| Grain | une ligne par région et par quart d'heure |
| Clé d'unicité | `region_code`, `measured_at` |
| Source | RTE eco2mix régional temps réel (ODRÉ), Licence Ouverte Etalab 2.0 |
| Fréquence | à chaque exécution du job `eco2mix` (fusion) |

| Colonne | Type | Description |
|---|---|---|
| region_code | string | code INSEE de la région |
| region_name | string | nom de la région |
| measured_at | timestamp | début du quart d'heure (UTC) |
| consumption_mw | double | consommation moyenne, en MW |
| wind_mw | double | production éolienne moyenne, en MW |
| solar_mw | double | production solaire moyenne, en MW |
| source_file | string | fichier de landing d'où vient la mesure |

## gold.regional_energy_daily

| | |
|---|---|
| Grain | une ligne par région et par jour (heure de Paris) |
| Clé d'unicité | `region_code`, `day` |
| Source | `silver.regional_energy` |
| Fréquence | à chaque exécution du job `eco2mix` (réécriture) |

| Colonne | Type | Description |
|---|---|---|
| region_code | string | code INSEE de la région |
| day | date | jour, heure de Paris |
| region_name | string | nom de la région |
| measure_count | int | quarts d'heure mesurés dans le jour |
| is_complete | boolean | au moins 86 quarts d'heure sur 96 |
| wind_energy_mwh | double | énergie éolienne du jour, en MWh |
| consumption_mwh | double | consommation du jour, en MWh |
| wind_coverage_pct | double | production éolienne / consommation, en % |
| last_measured_at | timestamp | dernière mesure du jour |

<!--
## <couche>.<table>

| | |
|---|---|
| Grain | une ligne par … |
| Clé d'unicité | … |
| Source | … |
| Fréquence | … |

| Colonne | Type | Description |
|---|---|---|
| | | |
-->
