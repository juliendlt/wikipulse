# Spec — WikiPulse : l'activité de Wikipédia en Spark Structured Streaming

| | |
|---|---|
| Statut | **Validée le 2026-12-18** |
| Epic | #1 |
| Auteur | Julien avec Claude |

Besoin d'origine : `Expression de besoin – WikiPulse.pdf` (18/12/2026). Cette spec l'adapte à
notre stack et en réduit le périmètre ; en cas d'écart, la spec fait foi.

## 1. Contexte et objectif

Wikimedia publie chaque modification de ses wikis dans un flux continu public
(`recentchange`, EventStreams). WikiPulse est un **démonstrateur Spark Structured
Streaming** sur ce flux : il sert à apprendre et à prouver, sur données réelles, la collecte
continue, la reprise sur incident, le dédoublonnage, les fenêtres sur l'heure de l'événement,
le watermark et le traitement à état.

Il tourne **en continu en local** (devcontainer, dossier `data/`), sans engagement de service
24 h/24. Il produit des tables Delta gold requêtables en SQL : éditions par minute et par
heure, top des articles les plus édités, alertes sur pic d'édition.

Le démonstrateur est réussi si :

| Critère | Mesure | Cible |
|---|---|---|
| Reprise | Collecteur et traitements coupés 10 min puis relancés : événements manquants ou en double (`meta_id`) dans le silver | 0 |
| Exactitude | Écart entre `gold.edits_minute` et un recomptage batch du bronze, sur les minutes closes | < 0,1 % |
| Fraîcheur | p95 de `updated_at − last_event_dt` dans `gold.edits_minute`, pipeline en marche | < 10 s |
| Tests | Tout le pipeline est testé sans réseau ni Kafka | `uv run pytest -q` vert |

## 2. Périmètre

**Dans le périmètre**
- Collecte continue du flux `recentchange` (tous les wikis) vers un Kafka local, avec reprise automatique.
- Bronze : 100 % des événements tels que reçus, conservés 7 jours.
- Silver : événements typés, contrôlés (rejets isolés avec leur motif), dédoublonnés, enrichis ; adresses IP hachées.
- Gold : éditions par minute et par heure (Wikipédia, par langue et type d'auteur), top 20 des articles sur 15 min par langue, alertes sur pic d'édition dans une table.
- Contrôle batch : recomptage du bronze, retardataires, fraîcheur.
- Extension du socle pour les étapes en flux, et décision d'architecture associée.
- Retrait de la source d'exemple `eco2mix`.

**Hors périmètre**
- Tableau de bord (US-5.1) : cadrage ultérieur. Supervision du pipeline et alertes d'exploitation (US-7.1).
- Guerres d'édition (US-4.3), blanchiments (US-4.4), envoi des alertes vers une messagerie.
- Exécution sur GitHub Actions ou S3, disponibilité 24 h/24, rétention de 13 mois, test de charge à 5×.
- Autres flux EventStreams, Pageviews, contenu des articles, agrégat par jour.

## 3. Sources de données

| Source | Accès | Format | Volumétrie | Fréquence | Licence |
|---|---|---|---|---|---|
| Wikimedia EventStreams, flux `recentchange` | `https://stream.wikimedia.org/v2/stream/recentchange`, sans authentification, `User-Agent` identifiant le projet exigé, une seule connexion | Server-Sent Events ; un JSON par événement, schéma `/mediawiki/recentchange/1.0.0` | 45,7 évt/s et 1,4 Ko par événement sur l'échantillon | Continu | Métadonnées sous CC0 (hypothèse, à vérifier) |

Constats sur l'échantillon (40 s, vendredi 18/12/2026 à 14 h 33 UTC, 1 839 événements) :
- Aucun JSON invalide, aucun doublon de `meta.id`, un seul schéma (`1.0.0`).
- Types : `edit` 60 %, `categorize` 31 %, `new` 5 %, `log` 4 %.
- Wikipédia = 28 % des événements, 46 langues, 6,9 éditions/s ; Commons et Wikidata dominent.
- 19 événements hors ordre sur `meta.dt` ; `timestamp` et `meta.dt` s'écartent jusqu'à 29 s.
- Aucune adresse IP dans `user` ; les anonymes sont des comptes temporaires (`~2026-66092-02`).
- `length.old` est absent (et non 0) sur les `new` ; `length`, `revision`, `minor` sont absents sur `log` et `categorize` ; `id` est absent sur 30 événements ; `comment` est vide sur 74.
- L'`id` SSE est un tableau JSON `[{topic, partition, offset | timestamp}]`, à renvoyer dans `Last-Event-ID`.

Hypothèses non vérifiées :
- Le débit de l'échantillon est représentatif : environ 5,6 Go de JSON brut par jour.
- Wikimedia conserve assez d'historique pour une reprise après 10 min de coupure (durée réelle non mesurée).
- Des adresses IP peuvent encore apparaître dans `user` sur certains wikis.
- La chaîne Kafka → bronze → silver → gold tient 10 s au p95 sur un poste (à mesurer dès l'US 8).

## 4. Architecture

```mermaid
flowchart LR
    W[Wikimedia SSE] --> C[Collecteur Python]
    C --> K[(Kafka local<br/>topic wikimedia.recentchange)]
    K --> B[(bronze.recentchange)]
    B --> S[(silver.recentchange)]
    B --> R[(silver.recentchange_rejects)]
    S --> M[(gold.edits_minute)]
    S --> H[(gold.edits_hour)]
    S --> T[(gold.top_articles)]
    S --> A[(gold.edit_alerts)]
    B -. batch .-> V[(gold.edits_minute_check)]
    M -. batch .-> V
```

Trois processus tournent en parallèle : Kafka, le collecteur (`pipeline collect wikimedia`)
et les requêtes en flux (`pipeline stream wikimedia`). Le contrôle et la purge sont des jobs
batch ordinaires (`pipeline run`).

Choix retenus et alternatives écartées :

| Décision | Choix | Alternative écartée | Raison |
|---|---|---|---|
| Exécution | Continu en local | Micro-lots sur GitHub Actions ; serveur 24 h/24 | Démonstrateur : la fraîcheur en secondes prime sur la disponibilité |
| Transport collecte → Spark | Kafka local, un topic à une partition | Fichiers landing lus en flux ; source Spark sur mesure | Tampon et offsets comme en production ; l'ordre du flux est conservé |
| Installation de Kafka | Binaire dans l'image du devcontainer, mode KRaft, lancé par script | Docker dans le devcontainer ; Docker sur l'hôte | Java 17 déjà présent, rien d'autre à installer |
| Reprise du collecteur | `Last-Event-ID` relu dans le dernier message du topic | Fichier d'état local | Une seule source de vérité ; les doublons éventuels sont retirés en silver |
| Brut durable | `bronze.recentchange` (Delta) ; Kafka ne garde que 24 h | Kafka comme seule zone brute | Le lac reste la référence, requêtable en batch pour le rejeu |
| Écriture des agrégats | Mode `update`, fusion par clé dans un `foreachBatch` | Mode `append` | En `append`, une fenêtre n'est écrite qu'après le watermark (2 min) : fraîcheur perdue |
| Top 20 et alertes | Traitement à état (`transformWithState`) par article | Recalcul batch à chaque micro-lot | Démontrer l'état, les minuteurs et le délai de ré-alerte |
| Rétention | Bronze 7 jours ; silver et gold sans purge | 90 jours et 13 mois | Disque d'un poste |
| Règles de la factory | Exception documentée dans le projet, puis proposition de règles « streaming » à la factory | Revenir aux fichiers landing | Voir ci-dessous |

Écarts avec les règles de la factory, portés par une décision d'architecture (US 1) :
- La landing est un topic Kafka, pas un fichier horodaté.
- Le bronze identifie ses lignes par `_kafka_partition` et `_kafka_offset`, pas par `_source_file` ; il est purgé à 7 jours.
- Une étape en flux n'est pas une fonction batch `table(ctx) -> lignes` : elle démarre une requête continue avec checkpoint. Le contrôle de clé avant écriture est remplacé par le dédoublonnage en flux et par le job de contrôle.
- Le silver ne se réduit pas à un seul `select` : il route les rejets et dédoublonne avec un watermark.
- Les transformations restent des fonctions pures, testées sur des DataFrames statiques.

## 5. Modèle de données

Source : `wikimedia`. Les tables sont déclarées dans `config/tables.yaml` ; les checkpoints
sont rangés sous `data/checkpoints/`, hors des tables.

### Bronze
- `recentchange` : une ligne par message Kafka. `value` (JSON reçu, `StringType`),
  `_sse_id`, `_received_at` (horodatage Kafka), `_kafka_partition`, `_kafka_offset`,
  `_received_date` (partition). Ajout seul ; purge au-delà de 7 jours.

### Silver
- `recentchange` : une ligne par événement valide, tous wikis. Clé `meta_id`. Partition `event_date`.
  - Repris du flux : `meta_id`, `event_dt`, `wiki`, `server_name`, `type`, `namespace`,
    `title`, `title_url`, `user`, `bot`, `minor`, `length_old`, `length_new`,
    `revision_old`, `revision_new`, `comment`, `log_type`, `log_action`.
  - Dérivés : `project`, `lang`, `author_type`, `size_delta`, `is_article`,
    `is_probable_revert`, `event_date`.
  - Techniques : `_received_at`, `_processed_at`.
- `recentchange_rejects` : une ligne par événement refusé. `value`, `reject_reason`,
  `_received_at`, `_kafka_partition`, `_kafka_offset`. Clé (`_kafka_partition`, `_kafka_offset`).

### Gold
- `edits_minute` : une ligne par minute, langue et type d'auteur (Wikipédia). `minute_start`,
  `lang`, `author_type`, `edits`, `new_articles`, `last_event_dt`, `updated_at`.
- `edits_hour` : une ligne par heure, langue et type d'auteur. `hour_start`, `lang`,
  `author_type`, `edits`, `contributors` (distincts, approché), `size_delta_sum`,
  `probable_reverts`, `updated_at`.
- `top_articles` : une ligne par langue et rang (1 à 20). `lang`, `rank`, `title`,
  `title_url`, `edits_15min`, `contributors_15min`, `updated_at`. Table remplacée à chaque rafraîchissement.
- `edit_alerts` : une ligne par alerte. `lang`, `title`, `alerted_at`, `title_url`, `edits_10min`.
- `edits_minute_check` : une ligne par minute close contrôlée. `minute_start`, `edits_gold`,
  `edits_recount`, `gap_ratio`, `late_events`, `checked_at`.

## 6. Règles de gestion

| ID | Règle | Exemple |
|---|---|---|
| RG1 | Une édition est un événement de `type` `edit` ou `new`. `log` et `categorize` sont gardés en silver, exclus des compteurs. | `categorize` : non compté |
| RG2 | `project` = `wikipedia` si `server_name` finit par `.wikipedia.org`, sinon `other`. `lang` = préfixe de `server_name` pour Wikipédia, nul sinon. | `fr.wikipedia.org` → `fr` |
| RG3 | `author_type` : `bot` si `bot` est vrai ; sinon `anonymous` si `user` est une adresse IPv4/IPv6 ou commence par `~` (compte temporaire) ; sinon `registered`. | `~2026-66092-02` → `anonymous` |
| RG4 | `size_delta` = `length_new − length_old` ; `length_old` absent vaut 0 pour un `new` ; nul si `length` est absent. | `new` de 1 200 octets → 1 200 |
| RG5 | `is_article` = `namespace` vaut 0. Top et alertes ne portent que sur les articles de Wikipédia. | `namespace` 4 → faux |
| RG6 | `is_probable_revert` = `comment` contient un mot-clé de révocation (liste par langue, constante du module ; `fr` et `en` au départ). | « Annulation de la modification… » → vrai |
| RG7 | Unicité : `meta_id` fait foi ; un événement reçu deux fois n'est gardé qu'une fois. | Rejeu après reprise |
| RG8 | Toute fenêtre utilise `event_dt` (`meta.dt`, UTC), jamais l'heure de réception. | — |
| RG9 | Rejet si : JSON illisible ; `meta.id`, `meta.dt`, `wiki`, `type` ou `title` absent ; `type` inconnu ; `namespace` non entier ; `meta.dt` non lisible. Un rejet n'arrête jamais le flux. | `type` = `foo` → `reject_reason` = `type inconnu` |
| RG10 | Une adresse IP dans `user` est remplacée en silver par son haché SHA-256 salé ; le sel vient d'une variable d'environnement. Les pseudos et comptes temporaires sont gardés. | — |
| RG11 | Retard toléré : 2 min (watermark). Un événement plus tardif est exclu des agrégats et compté dans `late_events` par le contrôle. | — |
| RG12 | Top articles : éditions non-bot (RG1) des articles (RG5) sur les 15 dernières minutes, 20 premiers par langue, rafraîchi au moins toutes les 30 s. | — |
| RG13 | Alerte : un article dépasse 10 éditions non-bot en 10 min (seuil par langue, constante ; 10 par défaut). Pas de nouvelle alerte pour le même article avant 1 h. | 11ᵉ édition en 8 min → 1 alerte |

## 7. Exigences non fonctionnelles

- Performance : fraîcheur p95 < 10 s de l'événement à `gold.edits_minute` ; alerte moins de 2 min après le début du pic.
- Garantie : aucun événement perdu après une coupure de 10 min ; « exactement une fois » dans le silver et les agrégats (checkpoints, écritures rejouables, dédoublonnage).
- Coût : nul (local, flux public).
- Qualité des données (contrôles) : rejets motivés (RG9) ; 0 doublon de `meta_id` en silver ; écart au recomptage < 0,1 % ; le job de contrôle échoue au-delà.
- Évolution de schéma : un champ nouveau est ignoré en silver et conservé en bronze ; un champ facultatif absent donne une valeur nulle.
- Sécurité / RGPD : IP hachées en silver (RG10) ; bronze en clair limité à 7 jours ; aucun agrégat par contributeur en gold ; `data/` n'est jamais committé.
- Respect de la source : `User-Agent` nommant le projet et son dépôt, une seule connexion, attente croissante entre deux reconnexions.
- Tests : sans réseau ni Kafka ; le client HTTP et le producteur Kafka sont remplacés, les transformations testées sur des DataFrames statiques, les requêtes en flux sur des tables Delta temporaires.

## 8. Découpage en US

| # | US | Taille | Dépend de |
|---|---|---|---|
| 1 | Décision d'architecture streaming et Kafka dans le devcontainer | M | — |
| 2 | Socle : étapes en flux et commande `pipeline stream` | M | 1 |
| 3 | Collecteur SSE → Kafka avec reprise (`pipeline collect`) | M | 1 |
| 4 | Bronze `recentchange` en flux et purge à 7 jours | M | 2 |
| 5 | Retrait de la source d'exemple `eco2mix` | S | 4 |
| 6 | Silver `recentchange` : typage, rejets, dédoublonnage | M | 4 |
| 7 | Silver `recentchange` : enrichissement et hachage des IP | M | 6 |
| 8 | Gold `edits_minute` et `edits_hour` | M | 7 |
| 9 | Gold `top_articles` par traitement à état | L | 7 |
| 10 | Gold `edit_alerts` | M | 9 |
| 11 | Contrôle batch (recomptage, retardataires, fraîcheur) et guide de démonstration | M | 8 |

## 9. Risques et questions ouvertes

- Fraîcheur : trois requêtes en flux enchaînées peuvent dépasser 10 s sur un poste. Parade : intervalles de déclenchement en constantes, mesure dès l'US 8, ajustement avant l'US 11.
- Petits fichiers : des déclenchements toutes les 1 à 2 s multiplient les fichiers Delta. Parade : compactage dans le job de purge.
- `transformWithState` en Python est une API récente (PySpark 4.3 installé) : la façon de la tester sans flux réel est à établir dans l'US 9.
- Rétention de reprise côté Wikimedia non mesurée : à vérifier dans l'US 3.
- Licence des métadonnées du flux à confirmer avant toute publication de données.
- Le workflow planifié `pipelines.yml` n'a plus de job batch à lancer après le retrait d'`eco2mix`, hormis contrôle et purge qui sont locaux : à désactiver dans l'US 5.
- Après les premières US, proposer à la factory des règles « streaming » (via `/capitaliser`).
