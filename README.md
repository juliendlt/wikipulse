# wikipulse

> Projet data — PySpark, Delta Lake, développé avec l'AI Factory.

## Objectif

WikiPulse est un démonstrateur Spark Structured Streaming sur le flux public
`recentchange` de Wikimedia (EventStreams). Il montre, sur données réelles : la collecte
continue, la reprise sur incident, le dédoublonnage, les fenêtres sur l'heure de
l'événement, le watermark et le traitement à état.

Il tourne en local, en continu (devcontainer, dossier `data/`). Il vise des tables Delta
gold requêtables en SQL : éditions par minute et par heure, top des articles, alertes sur
pic d'édition. Spec : [`docs/specs/2026-12-18-wikipulse-streaming.md`](docs/specs/2026-12-18-wikipulse-streaming.md).

## Architecture

Schéma générique du socle :

```mermaid
flowchart LR
    S[Sources] --> L[landing<br/>fichiers bruts] --> B[(bronze)] --> SV[(silver)] --> G[(gold)] --> E[Exposition]
```

Architecture cible (en cours de construction, Kafka seul est disponible) :

```mermaid
flowchart LR
    W[EventStreams<br/>recentchange] --> C[collecteur] --> K[(Kafka local)] --> B[(bronze)] --> SV[(silver)] --> G[(gold)]
```

Choix de Kafka et du streaming : [`docs/decisions/2026-12-18-streaming-kafka.md`](docs/decisions/2026-12-18-streaming-kafka.md).

Chaque source a son dossier (`src/pipeline/sources/<source>/`) et un module par couche.
Les jobs enchaînent les étapes et enregistrent chacune dans la supervision
(`monitoring/runs/<année>-<mois>.jsonl`).

## Démarrer

Dans VS Code : *Reopen in Container* (Java 17, Spark, uv et Claude Code sont fournis).

```bash
uv sync
uv run pytest -q
uv run pipeline run            # tous les jobs, données dans data/
```

### Kafka local

Kafka 4.4.0 est installé dans l'image du devcontainer : après la mise à jour du dépôt,
reconstruire le devcontainer une fois (*Rebuild Container*).

```bash
scripts/kafka.sh start     # démarre Kafka (127.0.0.1:9092) et crée le topic wikimedia.recentchange
scripts/kafka.sh status    # code de sortie 1 si Kafka est arrêté
scripts/kafka.sh stop      # arrête Kafka
```

Les données sont dans `data/kafka/` (changer avec `KAFKA_DATA_DIR`). Le topic a une
partition et une rétention de 24 h. `start` peut être relancé sans risque.

Les commandes `pipeline collect` et `pipeline stream` arriveront avec les US #4 et #3.

## Exécution sur GitHub Actions

Le workflow `Pipelines` lance les jobs sur un stockage objet S3. Pour l'activer :

1. Créer le bucket et renseigner `GithubExecutionContext`
   (`src/pipeline/core/context/githubExecutionContext.py`).
2. Ajouter les secrets `S3_ACCESS_KEY_ID` et `S3_SECRET_ACCESS_KEY` au dépôt.
3. Lancer le workflow à la main, puis décommenter `schedule` pour le planifier.

## Documentation

- Specs : [`docs/specs/`](docs/specs/)
- Dictionnaire de données : [`docs/donnees.md`](docs/donnees.md)
- Décisions : [`docs/decisions/`](docs/decisions/)
- Historique : [`CHANGELOG.md`](CHANGELOG.md)
