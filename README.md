# bigdata-ia-streaming

Pipeline Big Data pour une plateforme de streaming vidéo : stockage, nettoyage, entrepôt SQL et recommandation de films par IA. Tout tourne en local avec **Docker**.

## Architecture

```mermaid
flowchart LR
    A[Données CSV<br/>générées] --> B[HDFS<br/>stockage]
    B --> C[Pig<br/>nettoyage]
    C --> D[Hive<br/>entrepôt SQL]
    D --> E[Spark MLlib<br/>recommandation IA]
    F[Benchmark] -. mesure .-> C
    F -. mesure .-> D
    F -. mesure .-> E
```

| Étape | Outil | Rôle |
|---|---|---|
| 1 | **HDFS** | Stocker les données brutes |
| 2 | **Pig** | Nettoyer les données et isoler les lignes invalides |
| 3 | **Hive** | Interroger les données en SQL (formats ORC et Parquet) |
| 4 | **Spark MLlib** | Entraîner le modèle de recommandation (ALS) |
| 5 | **Benchmark** | Comparer les performances selon le volume |

## Structure

```text
bigdata-ia-streaming/
├── docker-compose.yml   services Docker
├── config/              configuration Hadoop, Hive, Spark
├── data/generated/      jeux de données (small, medium, large)
├── scripts/             génération des données et chargement HDFS
├── pig/                 scripts de nettoyage
├── hive/                scripts de l'entrepôt SQL
├── spark/               scripts d'IA
├── bench/               benchmark
└── docs/                résultats et rapport
```

## Prérequis

- Windows 11 avec WSL2 et Docker Desktop
- 6 CPU et 8 Go de RAM alloués à WSL (fichier `.wslconfig`)
- 20 Go d'espace disque libre

## Installation

```bash
# 1. Récupérer le projet
git clone https://github.com/<votre-compte>/bigdata-ia-streaming.git
cd bigdata-ia-streaming

# 2. Démarrer les services
docker compose up -d --no-build

# 3. Générer les données et les charger dans HDFS
python3 scripts/generate_data.py --size small --seed 42
bash scripts/load_raw.sh

# 4. Vérifier que tout fonctionne
bash scripts/check_stack.sh
```

## Exécution du pipeline

```bash
bash pig/run_all.sh      # nettoyage
bash hive/run_all.sh     # entrepôt SQL
bash spark/run_all.sh    # IA
```

> Avec 8 Go de RAM, Hive et Spark ne peuvent pas tourner en même temps : `spark/run_all.sh` arrête Hive avant de démarrer Spark.

## Interfaces web

- HDFS : <http://localhost:9870>
- YARN : <http://localhost:8088>
- Spark : <http://localhost:8080>

## Technologies

Docker · Hadoop (HDFS, YARN) · Pig · Hive · Spark MLlib · PostgreSQL · MySQL · Python

## Auteur

Ines MSALMI
