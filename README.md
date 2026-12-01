# bigdata-ia-streaming

Chaîne Big Data complète pour une plateforme de streaming vidéo : **stockage (HDFS) → nettoyage (Pig) → entrepôt SQL (Hive) → intelligence artificielle (Spark MLlib)**, avec un **benchmark** de performance. Tout tourne en local dans **Docker** (Windows 11 + WSL2).

> Projet académique : étudier et mettre en œuvre une solution Big Data avec **Pig, Hive et Spark**, intégrant une composante d'**IA** (recommandation et prédiction du désabonnement).

---

## Sommaire

1. [Objectif](#1-objectif)
2. [Architecture](#2-architecture)
3. [Services Docker et ports](#3-services-docker-et-ports)
4. [Arborescence du projet](#4-arborescence-du-projet)
5. [Les données](#5-les-données)
6. [Prérequis](#6-prérequis)
7. [Installation et démarrage](#7-installation-et-démarrage)
8. [Exécuter le pipeline phase par phase](#8-exécuter-le-pipeline-phase-par-phase)
9. [Résultats](#9-résultats)
10. [Démonstration](#10-démonstration)
11. [Dépannage](#11-dépannage)
12. [Limites connues](#12-limites-connues)
13. [Technologies](#13-technologies)
14. [Auteur](#14-auteur)

---

## 1. Objectif

Une plateforme de streaming collecte des notes, des abonnements, des logs de visionnage et des événements. Le projet répond à quatre questions :

| Question | Réponse dans le projet |
|---|---|
| Où stocker les données ? | **HDFS** |
| Comment les nettoyer ? | **Pig** (rejets conservés avec leur motif) |
| Comment les interroger en SQL ? | **Hive** (tables ORC et Parquet) |
| Comment les utiliser pour recommander des films ? | **Spark MLlib** (ALS, churn) |

Une dernière phase **mesure** le comportement de la chaîne selon le volume, le format de stockage et le nombre de workers Spark.

---

## 2. Architecture

### Vue d'ensemble

```mermaid
flowchart LR
    G[generate_data.py<br/>7 fichiers CSV] --> RAW
    M[(MySQL)] -. import_mysql.sql .- G

    subgraph HDFS["HDFS : stockage distribué (/streaming)"]
        RAW[raw/]
        CLEAN[clean/]
        REJ[rejects/]
        FEAT[features/]
        WH[warehouse/<br/>ORC + Parquet]
        MOD[models/als]
    end

    RAW --> PIG[Pig<br/>nettoyage et transformation<br/>sur YARN / MapReduce]
    PIG --> CLEAN
    PIG --> REJ
    PIG --> FEAT
    CLEAN --> HIVE[Hive<br/>18 tables SQL<br/>metastore PostgreSQL]
    HIVE --> WH
    WH --> SPARK[Spark MLlib<br/>ALS + churn]
    SPARK --> MOD
    SPARK --> RES[spark/results<br/>recommandations, métriques]

    BENCH[bench/<br/>benchmark] -. mesure .-> PIG
    BENCH -. mesure .-> HIVE
    BENCH -. mesure .-> SPARK
```

### Schéma simplifié

```text
CSV / MySQL → HDFS (stockage) → PIG (nettoyage) → HIVE (SQL) → SPARK (IA)
```

Analogie : HDFS est l'entrepôt de matières premières, Pig le tri qualité, Hive le rayonnage classé, Spark l'atelier qui fabrique les recommandations.

### Rôle de chaque brique

| Brique | Rôle | Entrée → Sortie |
|---|---|---|
| **HDFS** | Stockage distribué, socle commun du pipeline | tout le pipeline lit et écrit ici |
| **YARN** | Ordonnanceur des jobs (Pig/MapReduce) | ResourceManager + NodeManager |
| **Pig** | Nettoyage, dédoublonnage, features | `raw/` → `clean/`, `rejects/`, `features/` |
| **Hive** | Entrepôt SQL, tables ORC/Parquet | `clean/` → `warehouse/` |
| **PostgreSQL** | Base du metastore Hive (liste des tables) | utilisé par `hive-metastore` |
| **Spark MLlib** | ALS (recommandation), classification du churn | tables Hive → `models/`, `spark/results/` |
| **MySQL** | Source relationnelle simulée | chargée avec `import_mysql.sql` |
| **Kafka** | Installé et testé, non utilisé dans le pipeline final | extension facultative |

### Arborescence HDFS

```text
/streaming/
├── raw/<table>/<table>.csv        écrit par scripts/load_raw.sh
├── clean/<table>/part-r-0000x     écrit par Pig 01, 02, 03 (données valides)
├── rejects/<table>/part-m-00000   écrit par Pig (lignes refusées + motif)
├── features/                      écrit par Pig 04
│   ├── ratings_enriched/          notes + titre, genres, année du film
│   ├── movie_stats/               statistiques par film
│   └── user_features/             profil par utilisateur
├── models/als/                    modèle ALS sauvegardé par Spark
└── warehouse/                     écrit par Hive
    ├── orc/<table>, parquet/ratings
    └── ml/ratings, user_features, movie_features
```

---

## 3. Services Docker et ports

| Service | Image | Port local | Rôle |
|---|---|---|---|
| `namenode` | bigdata-tools:1.0 | 9870 | HDFS (interface web) |
| `datanode` | bigdata-tools:1.0 | n/a | Stockage des blocs HDFS |
| `resourcemanager` | bigdata-tools:1.0 | 8088 | YARN (interface web) |
| `nodemanager` | bigdata-tools:1.0 | 8042 | Exécution des tâches YARN |
| `tools` | bigdata-tools:1.0 | n/a | Conteneur client (hdfs, pig) |
| `postgres` | postgres:16-alpine | n/a | Metastore Hive |
| `hive-metastore` | bigdata-hive:1.0 | n/a (9083 interne) | Catalogue Hive |
| `hiveserver2` | bigdata-hive:1.0 | 10000, 10002 | SQL Hive (JDBC / beeline) |
| `spark-master` | bigdata-spark:1.0 | 8080 | Master Spark (7077 interne) |
| `spark-worker` | bigdata-spark:1.0 | 8081 | Worker Spark |
| `spark-worker-2` | bigdata-spark:1.0 | n/a | 2ᵉ worker, réservé au benchmark |
| `jupyter` | bigdata-spark:1.0 | 8888, 4040 | Notebooks |
| `mysql` | mysql:8.0 | 3307 | Source relationnelle |
| `kafka` | apache/kafka:3.9.0 | 9092 | Streaming (non utilisé dans le pipeline final) |

Interfaces web : HDFS <http://localhost:9870> · YARN <http://localhost:8088> · Spark <http://localhost:8080>

---

## 4. Arborescence du projet

```text
bigdata-ia-streaming/
├── docker-compose.yml          services principaux
├── docker-compose.bench.yml    services du benchmark (2ᵉ worker Spark)
├── .env                        (optionnel) DATASET=small|medium|large
├── docker/                     un Dockerfile par image : hive, spark, tools (+ mysql/01-load.sh)
├── config/
│   ├── hadoop/                 core-site, hdfs-site, mapred-site, yarn-site, log4j
│   ├── hive/                   core-site, metastore-site
│   └── spark/                  spark-defaults.conf
├── data/generated/
│   ├── small/ medium/ large/   les 7 CSV + _metadata.json + import_mysql.sql
│   └── demo_propre/            jeu sans anomalies (créé pour la démo, supprimable)
├── scripts/                    ÉTAPES 1-2 : données et HDFS
│   ├── generate_data.py        génère les CSV (--size, --seed, --no-dirty, --out)
│   ├── profile_data.py         profil des données
│   ├── load_raw.sh             charge les 7 CSV dans /streaming/raw
│   └── check_stack.sh          teste la pile (groupes : core, hive...)
├── pig/                        ÉTAPE 3 : nettoyage
│   ├── 01_clean_ratings.pig
│   ├── 02_clean_reference.pig
│   ├── 03_clean_logs_events.pig
│   ├── 04_transform.pig
│   ├── run_all.sh
│   └── report.sh
├── hive/                       ÉTAPE 4 : entrepôt SQL
│   ├── 01_tables_csv.hql
│   ├── 02_tables_orc_parquet.hql
│   ├── 03_features_ml.hql
│   └── run_all.sh
├── spark/                      ÉTAPE 5 : intelligence artificielle
│   ├── 01_check_data.py        contrôle des données lues depuis Hive
│   ├── ...                     entraînement ALS, churn, comparaison pandas
│   ├── report.py               relit les résultats sauvegardés
│   ├── run_all.sh              enchaîne les scripts (arrête Hive et Kafka)
│   └── results/                recommandations, métriques
├── bench/                      ÉTAPE 6 : benchmark
│   ├── run.sh, formats.sh, lib.sh, report.sh, report.py
│   ├── results/                counts.csv, formats.csv, sizes.csv, timings.csv
│   └── tmp/                    copies temporaires des scripts par volume
├── docs/                       benchmark_resultats.md, spark_resultats.txt, rapport
├── logs/                       journaux des exécutions
└── ingestion/                  (vide) réservé à Sqoop / Flume / Kafka
```

> Adaptez les entrées marquées `...` à vos fichiers réels (`ls spark/`).

---

## 5. Les données

Sept fichiers CSV, générés avec la graine **42** (résultats reproductibles) :

`movies` · `users` · `subscriptions` · `ratings` · `tags` · `watch_logs` · `kafka_events`

| Jeu | Volume de notes | Usage |
|---|---|---|
| `small` | environ 100 000 | développement et démo |
| `medium` | environ 1 million | benchmark |
| `large` | environ 5 millions | benchmark |

Environ **1 % d'anomalies** sont injectées volontairement (notes hors plage, doublons, durées négatives...) pour montrer le rôle de Pig.

```bash
# Générer un jeu
python3 scripts/generate_data.py --size small --seed 42

# Générer un jeu sans anomalies
python3 scripts/generate_data.py --size small --no-dirty --out data/generated/demo_propre
```

**Modifier les données** : éditez `data/generated/<jeu>/ratings.csv` (par exemple), puis rejouez la chaîne à partir de `load_raw.sh`.

---

## 6. Prérequis

| Élément | Valeur |
|---|---|
| Système | Windows 11 + WSL2 (Ubuntu) |
| Docker | Docker Desktop avec backend WSL2 |
| Ressources WSL | **6 CPU, 8 Go de RAM**, swap 4 Go |
| Disque libre | 20 Go minimum, 30 à 40 Go conseillés |
| Python | 3.x (génération des données) |

Fichier `%USERPROFILE%\.wslconfig` :

```ini
[wsl2]
processors=6
memory=8GB
swap=4GB
```

Puis, dans PowerShell : `wsl --shutdown`, relancer Docker Desktop, et vérifier :

```powershell
docker info --format "CPUs: {{.NCPU}} | RAM: {{.MemTotal}}"
```

> **Contrainte mémoire** : avec 8 Go, **Hive et Spark ne tiennent pas ensemble**. `spark/run_all.sh` arrête Hive et Kafka avant de démarrer Spark.

---

## 7. Installation et démarrage

```bash
git clone https://github.com/<votre-compte>/bigdata-ia-streaming.git
cd bigdata-ia-streaming

# 1. Démarrer le cœur (HDFS, YARN, MySQL, tools)
docker compose up -d --no-build

# 2. Démarrer Hive (recréer le conteneur pour éviter un blocage connu)
docker compose rm -sf hiveserver2
docker compose up -d --no-build hiveserver2

# 3. Attendre que HiveServer2 réponde (1 à 3 minutes)
for i in $(seq 1 30); do
  docker compose exec -T hiveserver2 beeline -u jdbc:hive2://localhost:10000/ --silent=true -e "SHOW DATABASES;" >/dev/null 2>&1 \
    && { echo "HiveServer2 pret"; break; }
  echo "attente ($i/30)..."; sleep 10
done

# 4. Vérifier la pile
bash scripts/check_stack.sh          # attendu : core 11 OK, hive 3 OK
```

Raccourci pratique pour interroger Hive :

```bash
HQ() { docker compose exec -T hiveserver2 beeline -u jdbc:hive2://localhost:10000/streaming --silent=true -e "$1"; }
HQ "SHOW TABLES;"
```

---

## 8. Exécuter le pipeline phase par phase

| Phase | Objectif | Commande | Résultat attendu |
|---|---|---|---|
| 1 | Générer les données | `python3 scripts/generate_data.py --size small --seed 42` | 7 CSV dans `data/generated/small/` |
| 2 | Charger dans HDFS | `bash scripts/load_raw.sh` (autre jeu : `DATASET=medium bash scripts/load_raw.sh`) | 7 lignes `[OK]` |
| 3 | Nettoyer avec Pig | `bash pig/run_all.sh` puis `bash pig/report.sh` | comptes brut / propre / rejets |
| 4 | Construire l'entrepôt Hive | `bash hive/run_all.sh` | 18 tables (CSV, ORC, Parquet, features) |
| 5 | IA avec Spark | `bash spark/run_all.sh 01` (contrôle) puis `bash spark/run_all.sh 02` (réentraînement ALS) | 5 contrôles `[OK]`, métriques ALS |
| 6 | Benchmark | `bash bench/run.sh` puis `bash bench/report.sh` | `bench/results/*.csv`, `docs/benchmark_resultats.md` |

Remarques :

- `load_raw.sh` lit la variable `DATASET` (valeur par défaut : `small`) et **ignore ses arguments**.
- **Pig est long** sur ce PC : environ 568 s pour `01_clean_ratings` sur `small`, et 8 259 s pour les 4 scripts. Ne le lancez pas en direct pendant une démo.
- L'entraînement ALS complet (validation croisée) dure environ 3,5 minutes. L'option `--fast` donne un résultat rapide (environ 13,5 s) mais moins précis.

---

## 9. Résultats

### Qualité des données (Pig, jeu `small`, table `ratings`)

| Mesure | Valeur |
|---|---|
| Notes propres | **99 293** |
| Notes rejetées (motif `note_manquante_ou_invalide`) | **709** |
| Doublons supprimés (comptés à part) | **384** |
| Durées négatives rejetées (`watch_logs`) | 508 |

### Entrepôt Hive

- **18 tables**, formats CSV, **ORC** et **Parquet** ; ORC environ **5 fois plus compact** que le CSV.
- Tables externes : leurs fichiers restent dans HDFS (`/streaming/warehouse`).
- Requête de démonstration (5,8 s mesurées) : abonnés et résiliés par formule

| Plan | Abonnés | Résiliés |
|---|---|---|
| Basic | 329 | 88 |
| Standard | 437 | 107 |
| Premium | 234 | 62 |

### Intelligence artificielle (Spark MLlib)

| Modèle | Métrique | Valeur |
|---|---|---|
| ALS (recommandation) | RMSE | **0,5966** (meilleure référence : 0,8298) |
| ALS | Precision@5 | environ **3,5 fois** le hasard |
| Régression logistique, Random Forest | classification du churn | voir `spark/results/` |

Densité de la matrice utilisateur × film : 19,9 % (99 293 notes sur 500 000 cases), 1 000 utilisateurs, 500 films.

### Benchmark

| Constat | Mesure |
|---|---|
| Pandas vs cluster, 5 M de notes | 42,9 s contre 6 082 s |
| Élagage de partition Hive (`large`) | 1,5 s avec, 2,9 s sans (aucun gain sur small et medium) |
| 2 workers Spark vs 1 | ALS plus lent avec 2 workers |

À ces volumes, **une seule machine est plus rapide que le cluster** : l'intérêt du Big Data apparaît au-delà de la mémoire d'un PC.

---

## 10. Démonstration

Durée conseillée : 12 à 15 minutes. Ordre imposé par la RAM : **Hive avant Spark**.

| # | Étape | Commande clé | À montrer |
|---|---|---|---|
| 1 | Services | `docker compose ps` | conteneurs `Up` |
| 2 | HDFS | `docker compose exec -T tools hdfs dfs -ls /streaming` | dossiers raw, clean, rejects, features, warehouse, models |
| 3 | Pig (avant/après) | `hdfs dfs -cat /streaming/rejects/ratings/part-m-00000 \| head -5` | lignes rejetées avec leur motif |
| 4 | Hive | requête abonnés par plan | 329/88, 437/107, 234/62 |
| 5 | Spark | `bash spark/run_all.sh 01` | 5 contrôles `[OK]` |
| 6 | Résultats IA | `grep "^1," spark/results/recommendations_top.csv` | recommandations de l'utilisateur 1 |
| 7 | Benchmark | `cat docs/benchmark_resultats.md` | tableaux de mesures |
| 8 | Modification en direct | modifier `ratings.csv` puis rejouer la chaîne | la donnée change à chaque étape |

Exemple avant/après Pig pour l'utilisateur 251 (note `-1.0` sur le film 454) :

```bash
# Avant : la ligne invalide est dans raw
docker compose exec -T namenode hdfs dfs -cat /streaming/raw/ratings/ratings.csv | grep "^251,454,"
# Après : absente de clean
docker compose exec -T namenode hdfs dfs -cat /streaming/clean/ratings/part-r-* | grep "^251,454,"
# Conservée à part, avec son motif
docker compose exec -T namenode hdfs dfs -cat /streaming/rejects/ratings/part-m-00000 | grep "^251,454,"
```

**Plan B** : gardez une vidéo de secours et les captures de `check_stack.sh`.

---

## 11. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| `hiveserver2` en `Exited (1)`, message `HiveServer2 running as process 7. Stop it first.` | Ancien conteneur relancé en boucle | `docker compose rm -sf hiveserver2` puis `docker compose up -d --no-build hiveserver2` |
| `check_stack.sh hive` : 2 KO juste après le démarrage | Hive pas encore prêt (1 à 3 min) | Attendre avec la boucle de la section 7 |
| `HQ: command not found` | Raccourci non défini dans ce terminal | Redéfinir la fonction `HQ` (section 7) |
| `hive: command not found` | Hive tourne dans Docker | Utiliser `docker compose exec hiveserver2 beeline ...` |
| `spark/run_all.sh` : worker non enregistré | Un 2ᵉ worker orphelin est actif | `docker stop bigdata-ia-spark-worker-2-1`, puis `docker compose restart spark-master` et `spark-worker` |
| `Exited (137)` | Manque de mémoire | Ne pas lancer Hive et Spark ensemble |
| Bash : `syntax error near unexpected token` | Chevrons `< >` laissés dans une commande | Remplacer `<valeur>` par la vraie valeur |

Vérifier que Spark ne voit qu'un seul worker :

```bash
curl -s http://localhost:8080/json/ | python3 -c "import sys,json; d=json.load(sys.stdin); print([(w['host'], w['state']) for w in d['workers']])"
```

---

## 12. Limites connues

- Cluster **simulé** sur une seule machine (pseudo-distribué).
- Données **synthétiques**.
- Modèle de **churn** sans signal fort dans les données générées.
- Aucune sécurité configurée (authentification désactivée), usage local uniquement.
- Kafka, Sqoop et Flume : installés ou testés, non intégrés au pipeline final.
- Hive et Spark s'excluent mutuellement avec 8 Go de RAM.

---

## 13. Technologies

Docker · WSL2 · Hadoop (HDFS, YARN, MapReduce) · Apache Pig · Apache Hive · PostgreSQL · MySQL · Apache Spark 3.5.9 (MLlib, ALS) · Apache Kafka 3.9.0 · Python · Jupyter

---

## 14. Auteur

**Ines MSALMI**
Projet réalisé dans le cadre de : `<formation / établissement>` · Encadrant : `<nom>` · Année : `<année>`

Dépôt GitHub : `https://github.com/<votre-compte>/bigdata-ia-streaming`
