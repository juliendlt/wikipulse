# Streaming : Kafka local et étapes en flux

| | |
|---|---|
| Date | 2026-12-18 |
| Statut | Proposée (validée au merge de l'US #2) |
| Spec | `docs/specs/2026-12-18-wikipulse-streaming.md`, sections 4 et 5 |

## Contexte

WikiPulse est un démonstrateur Spark Structured Streaming sur le flux `recentchange` de
Wikimedia. Il tourne en continu, en local, dans le devcontainer. Le socle du template est
batch : landing en fichiers horodatés, étapes `table(ctx) -> lignes`, clé contrôlée avant
écriture. Ce modèle ne couvre ni la collecte continue ni la fraîcheur visée (p95 < 10 s).
Le devcontainer a Java 17 et n'a pas Docker.

## Décision

| Sujet | Choix | Alternative écartée | Raison |
|---|---|---|---|
| Exécution | Continu, en local seulement | Micro-lots sur GitHub Actions ; serveur 24 h/24 | La fraîcheur en secondes prime sur la disponibilité |
| Transport collecte → Spark | Kafka local, topic `wikimedia.recentchange`, 1 partition | Fichiers landing lus en flux ; source Spark sur mesure | Tampon et offsets comme en production ; ordre du flux conservé |
| Installation de Kafka | Kafka 4.4.0 (`kafka_2.13-4.4.0.tgz`) dans l'image, sous `/opt/kafka` (`KAFKA_HOME`), KRaft à un nœud | Docker dans le devcontainer ; Docker sur l'hôte | Java 17 déjà présent, rien d'autre à installer |
| Reprise du collecteur | `Last-Event-ID` relu dans le dernier message du topic | Fichier d'état local | Une seule source de vérité ; doublons retirés en silver |
| Brut durable | `bronze.recentchange` (Delta) ; Kafka garde 24 h | Kafka comme seule zone brute | Le lac reste la référence, requêtable en batch pour le rejeu |
| Écriture des agrégats | Mode `update`, fusion par clé dans un `foreachBatch` | Mode `append` | En `append`, une fenêtre n'est écrite qu'après le watermark (2 min) |
| Top 20 et alertes | Traitement à état (`transformWithState`) par article | Recalcul batch à chaque micro-lot | Démontrer l'état, les minuteurs, le délai de ré-alerte |
| Rétention | Bronze 7 jours ; silver et gold sans purge | 90 jours et 13 mois | Disque d'un poste |
| Règles de la factory | Exception documentée ici, puis proposition de règles « streaming » | Revenir aux fichiers landing | Voir « Écarts » |
| Client Kafka Python | `confluent-kafka` | `kafka-python` | Voir ci-dessous |
| Connecteur Spark | `org.apache.spark:spark-sql-kafka-0-10_2.13:<version de PySpark>` | Version écrite en dur | Voir ci-dessous |

**Kafka local.** Il écoute sur `127.0.0.1:9092`. Ses données sont dans `data/kafka/` (ignoré
par git). `scripts/kafka.sh start|stop|status` le pilote ; `start` crée le topic (1 partition,
rétention 24 h) et peut être relancé sans effet. Version de Kafka et nom du topic sont des
constantes nommées.

**Trois processus.** Kafka, le collecteur (`pipeline collect wikimedia`, US #4) et les
requêtes en flux (`pipeline stream wikimedia`, US #3). Contrôle et purge restent des jobs
batch de `pipeline run`.

**Client Kafka Python : `confluent-kafka`.** Il s'appuie sur `librdkafka`. Il fournit un
accusé de livraison par message et un producteur idempotent, utiles pour « aucun événement
perdu ». Il sait lire la fin d'une partition, ce que demande la reprise. Vérifié sur PyPI le
2026-12-18 : version 2.16.2, roues binaires `cp312` pour Linux `x86_64` et `aarch64`.
`kafka-python` est lui aussi maintenu (3.0.13, novembre 2026) : la maintenance ne départage
pas. Il est en pur Python, donc plus léger à installer ; c'est son seul avantage ici.
Non vérifié : le fonctionnement des deux clients contre un broker 4.4.0 (à constater dans
l'US #4). La dépendance est ajoutée à `pyproject.toml` par l'US #4.

**Connecteur Spark.** La version est déduite de `pyspark.__version__`, comme
`_hadoop_version()` dans `core/spark/session.py` : le connecteur suit PySpark sans constante à
tenir. PySpark installé : 4.3.0, en Scala 2.13 ; l'artefact 4.3.0 existe sur Maven Central.
Recommandation pour l'US #3 : n'ajouter le paquet qu'à la session de `pipeline stream`, comme
`hadoop-aws` n'est ajouté que pour S3. Les tests n'en ont pas besoin.

## Alternatives écartées

Elles sont dans la troisième colonne du tableau, avec leur raison. Les trois principales :

- **Fichiers landing lus en flux** : conforme au socle, mais des dizaines de milliers de
  petits fichiers par jour et pas d'offsets.
- **Micro-lots planifiés sur GitHub Actions** : gratuit et conforme, mais fraîcheur de 15 à
  30 min au lieu de quelques secondes.
- **Recalcul batch du top et des alertes à chaque micro-lot** : plus simple, mais ne démontre
  pas le traitement à état.

## Écarts aux règles de la factory

Les quatre écarts de la spec :

1. **Landing = topic Kafka.** Règle (`lakehouse-delta.md`) : « Landing : un fichier horodaté
   par extraction, déposé tel que la source l'envoie ». Ici un message par événement. Le reste
   tient : le message est le JSON reçu, et le collecteur ne lit ni le lac ni une autre source.
   Il relit seulement son propre topic pour reprendre.
2. **Bronze par offset, purgé.** Règle (`lakehouse-delta.md`) : « Bronze : toutes les colonnes
   en `StringType`, plus `_source_file` […] ajout par `ctx.append(..., key=["_source_file"])`,
   ne jamais modifier une ligne bronze ». Ici la ligne est identifiée par `_kafka_partition` et
   `_kafka_offset`. `value` reste en `StringType`. Les lignes de plus de 7 jours sont
   supprimées (disque, RGPD) ; aucune ligne n'est modifiée.
3. **Étape en flux.** Règle (`python-pyspark.md`) : « Une étape `table(ctx)` se limite à lire,
   appeler la transformation, écrire et rendre le nombre de lignes écrites ». Une étape en flux
   démarre une requête continue avec checkpoint sous `data/checkpoints/<source>/<couche>/<table>`.
   Règle (`lakehouse-delta.md`) : « table vide, clé nulle ou en double font échouer l'étape
   avant l'écriture ». Ce contrôle est remplacé par le dédoublonnage en flux et par le job de
   contrôle batch, qui échoue au-delà des seuils.
4. **Silver en plusieurs opérations.** Règle du projet (`CLAUDE.md`) : silver = « un seul
   `select`, `cast` strict ». Ici le silver route les rejets et dédoublonne avec un watermark.
   Un rejet n'arrête jamais le flux : un `cast` qui échoue ne convient pas.

Écarts relevés en rédigeant, absents de la spec, à valider avec cette décision :

5. **Contrôle bronze → gold.** Règle (`lakehouse-delta.md`) : « Une table ne lit que la couche
   précédente ». `gold.edits_minute_check` lit le bronze et le gold. C'est l'objet du contrôle :
   recompter depuis le brut.
6. **Une classe hors socle.** Règle du projet (`CLAUDE.md`) : « les seules classes sont
   l'`ExecutionContext` et le `Storage` ». `transformWithState` impose une classe
   `StatefulProcessor` en Python. Elle reste dans le module gold de la source, sans hiérarchie.
   C'est aussi du Python exécuté par ligne, sans équivalent natif (`python-pyspark.md`, UDF).
7. **Deux écrivains sur le bronze.** Règle (`lakehouse-delta.md`) : « Un seul écrivain par
   table à un instant donné ». La requête en flux ajoute pendant que la purge supprime. La
   purge ne touche que des partitions `_received_date` closes.

Ce qui ne change pas : transformations en fonctions pures, testées sur des DataFrames
statiques ; tables déclarées dans `config/tables.yaml` ; un module par couche ; aucune règle
métier dans `core/` ; aucune étape ne crée de session ni ne teste l'environnement ; deux
sources ne se croisent qu'en gold ; chaque table silver ou gold garde une clé documentée.

## Conséquences

- Le socle gagne les étapes en flux et `pipeline stream` (US #3), le collecteur et
  `pipeline collect` (US #4). Le chemin de checkpoint est déduit du nom de l'étape et fourni
  par l'`ExecutionContext`, jamais écrit dans une étape ni dans `config/tables.yaml`.
- Le producteur Kafka n'est pas un `Storage` : pas d'interface commune par anticipation.
- Exécution locale seulement : pas de GitHub Actions ni de S3 pour ces étapes.
- Les tests n'utilisent ni réseau ni Kafka : client HTTP et producteur remplacés, requêtes en
  flux testées sur des tables Delta temporaires.
- L'offset n'identifie une ligne que pour une vie du topic. Supprimer `data/kafka/` remet les
  offsets à zéro : il faut alors repartir d'un bronze et de checkpoints vides.
- Kafka ne garde que 24 h : un arrêt plus long des requêtes en flux perd des événements.
- La supervision (`monitoring/runs.py`, une ligne par étape exécutée) ne s'applique pas telle
  quelle à une requête continue : à définir dans l'US #3.
- Les règles « streaming » seront proposées à la factory après les premières US (`/capitaliser`).

Points à trancher dans les US concernées (analyse, non testée) :

- **Doublons tardifs.** Un dédoublonnage par watermark oublie un `meta_id` après le délai
  (2 min). Un doublon rejoué après une coupure de 10 min peut donc passer. Piste : écrire le
  silver par fusion « insertion seule » sur `meta_id` dans le `foreachBatch`.
- **Purge et lecture en flux.** Une suppression dans le bronze peut arrêter la requête silver
  qui le lit. Piste : supprimer par partition entière et lire avec l'option Delta `ignoreDeletes`.
- **Types du bronze.** La spec ne donne pas le type des colonnes techniques (`_received_at`,
  `_kafka_partition`, `_kafka_offset`, `_received_date`). Les typer est un écart de plus à la
  règle « tout en `StringType` » ; à écrire dans l'US du bronze.

Hypothèses de la spec (section 3), toujours non vérifiées : débit d'environ 5,6 Go de JSON
brut par jour ; historique Wikimedia suffisant pour reprendre après 10 min ; fraîcheur de
10 s au p95 tenable sur un poste ; licence CC0 des métadonnées.
