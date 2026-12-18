# wikipulse

> Projet data — PySpark, Delta Lake, développé avec l'AI Factory.

## Objectif

<!-- Rempli après /cadrer -->

## Architecture

```mermaid
flowchart LR
    S[Sources] --> L[landing<br/>fichiers bruts] --> B[(bronze)] --> SV[(silver)] --> G[(gold)] --> E[Exposition]
```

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
