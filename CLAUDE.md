# wikipulse

Projet data développé avec l'AI Factory. Les règles communes (workflow, PySpark, tests,
lakehouse, Git) sont chargées depuis la base de connaissance de la factory : ne pas les
recopier ici. Ce fichier décrit le socle livré par le template et ce qui est **propre à
ce projet**.

## Commandes

```bash
uv sync                                   # installer l'environnement
uv run pipeline run                       # lancer tous les jobs, en local (dossier data/)
uv run pipeline run <job> [<job> …]       # lancer certains jobs
uv run pytest -q                          # tests, sans réseau
uv run ruff check . && uv run ruff format --check .
```

`--env local|github` choisit l'emplacement des données : `local` (défaut, dossier `data/`)
ou `github` (stockage objet S3, clés dans `AWS_ACCESS_KEY_ID` et `AWS_SECRET_ACCESS_KEY`).
Sur S3, seul le workflow GitHub Actions écrit (un écrivain à la fois) : depuis un poste,
`pipeline run --env github` demande `--force`.

## Structure

```
config/tables.yaml          tables du lac : chemin et version, par couche
src/pipeline/main.py        commande `pipeline`
src/pipeline/jobs.py        jobs (listes d'étapes) et leur exécution
src/pipeline/core/          socle technique, sans règle métier :
  config/                   racine du projet, tables de config/tables.yaml
  context/                  Context des étapes ; un ExecutionContext par environnement
  storage/                  Storage : base.py, local.py (disque), s3.py
  landing/                  http_client.py (requêtes, reprises), files.py (dépôt, purge)
  spark/                    session.py (session Spark), lake.py (fichiers bruts, tables Delta)
  monitoring/               runs.py : une ligne par étape exécutée, fichiers mensuels
src/pipeline/sources/       une source par dossier, un module par couche
tests/                      pytest + chispa, sans réseau ; fixture `spark` dans conftest.py
docs/specs/                 specs validées (produites par /cadrer)
docs/donnees.md             dictionnaire de données
docs/decisions/             décisions d'architecture du projet
```

## Code

- **Source** : `src/pipeline/sources/<source>/`, avec `__init__.py` (la `Source` : libellé,
  licence, URL ; listée dans `sources/__init__.py`) et un module par couche (`landing`,
  `bronze`, `silver`, `gold`). Brancher une source : skill `nouvelle-source`.
- **Étape** : une fonction `table(ctx) -> lignes écrites`, nommée comme sa table, ajoutée à
  son job dans `jobs.py` (landing → bronze → silver → gold). Son nom de supervision,
  `<source>.<couche>.<table>`, est déduit. Ajouter une table : skill `nouveau-pipeline`.
- **Table** : déclarée dans `config/tables.yaml`, désignée par `<couche>.<table>`, lue par
  `ctx.read(table)`. La même table garde le même nom d'une couche à l'autre.
- **Écriture** : `ctx.write(df, table, key=[...])` remplace la table ; `ctx.append(df, table,
  key=["_source_file"])` ajoute à un bronze historisé les fichiers qu'il n'a pas encore ;
  `ctx.merge(df, table, key=[...])` fusionne dans un silver historisé. Avant l'écriture, la
  clé est contrôlée : table vide, clé absente ou en double font échouer l'étape, et la
  table en place n'est pas remplacée.
- **Landing** : `http_get` puis `save(ctx.storage, ...)` dépose un fichier horodaté ; elle
  ne lit ni le lac ni une autre source.
- **Bronze** : schéma déclaré, un `StructField` par colonne, tout en `StringType`
  (`lake.read_csv`, `lake.read_json_lines`, qui ajoutent `_source_file`).
- **Silver et gold** : une fonction `transform` pure (un seul `select`, `cast` strict ; en
  gold, jointure à gauche puis un `select`, ou un agrégat). Deux sources ne se croisent
  qu'en gold.
- **Environnement** : seuls les `ExecutionContext` de `core/context/` savent où sont les
  données. Aucune étape ne crée de session Spark ni ne teste l'environnement.
- **Réglages** : pas de fichier de réglages. Les valeurs (URL, fenêtre d'extraction,
  rétention, seuils) sont des constantes nommées à côté du code qui les utilise ; en
  config, seulement les tables.
- Rester simple : des fonctions pour les étapes ; les seules classes sont
  l'`ExecutionContext` et le `Storage`. Pas d'abstraction par anticipation.

## Spécificités du projet

- `eco2mix` est la **source d'exemple** du template : la supprimer (dossier, job, tables de
  `config/tables.yaml`, `tests/test_eco2mix.py`, tests eco2mix de `tests/test_landing.py`)
  quand la première vraie source est branchée.
- **Variante streaming** (source `wikimedia`) : exception aux règles batch ci-dessus, décrite
  dans `docs/decisions/2026-12-18-streaming-kafka.md`. Exécution locale seulement.
  - **Landing** : le topic Kafka `wikimedia.recentchange` (1 partition, rétention 24 h), pas
    un fichier horodaté. Kafka local : `scripts/kafka.sh start|stop|status`, écoute sur
    `127.0.0.1:9092`, données dans `data/kafka/`.
  - **Bronze** : une ligne par message, identifiée par `_kafka_partition` et `_kafka_offset`
    (pas de `_source_file`) ; purgé à 7 jours.
  - **Étape en flux** : elle démarre une requête continue, avec son checkpoint sous
    `data/checkpoints/<source>/<couche>/<table>`. Le contrôle de clé avant écriture est
    remplacé par le dédoublonnage en flux et par un job de contrôle batch.
  - **Silver** : routage des rejets et dédoublonnage avec watermark, donc plus d'un `select`.
    Les transformations restent des fonctions pures, testées sur des DataFrames statiques.
  - **Trois processus** : Kafka, le collecteur (`pipeline collect wikimedia`) et les requêtes
    en flux (`pipeline stream wikimedia`). Ces deux commandes n'existent pas encore : elles
    arrivent avec les US #4 et #3.

<!-- Complété par /cadrer : sources, stockage, contraintes particulières, exceptions aux règles de la factory. -->
