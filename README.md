# IrrigationFlow Maroc

Plateforme décisionnelle Big Data d'aide à l'irrigation et d'alerte de stress
hydrique pour l'agriculture marocaine.

Projet réalisé dans le cadre du module « Processus Décisionnel BigData » (EMSI),
en trinôme.

## L'idée en quelques lignes

Le Maroc connaît une sécheresse récurrente et l'eau agricole se fait rare.
Notre plateforme reçoit des données météo réelles en continu, les nettoie par
couches, calcule des indicateurs de stress hydrique et prédit, pour chaque
parcelle, si une irrigation sera nécessaire dans les 7 jours.

## Équipe

| Rôle | Nom | Périmètre |
|---|---|---|
| A | Ichqarrane Aymen | Ingestion, lakehouse, qualité |
| B | Moutchou Ihssane | Analytics, Machine Learning |
| C | Youness Boujrada | Orchestration, visualisation, gouvernance |

## Architecture

Architecture **Kappa** : un seul chemin de traitement pour l'historique et le
temps réel. L'historique est rejoué dans Kafka (backfill), puis le flux live
prend le relais ; un rejeu complet permet de recalculer Silver et Gold après
un changement de règle.

```
Open-Meteo (archive + live) --> Kafka meteo.raw ------------+
PostgreSQL parcelles -------> Debezium --> agri.parcelles --+
                                                            v
                          BRONZE (brut, source + ingestion_ts)
                                                            |
                                     Great Expectations + nettoyage
                                                            v
                          SILVER (dédupliqué, typé, pseudonymisé)
                                                            |
                       agrégats, features, cube Spark SQL, cible ML
                                                            v
                          GOLD (météo journalier, indicateurs, alertes)
                                     |                      |
                              MLlib + MLflow          export PostgreSQL
                                                       (schéma service)
                                                            |
                                              Superset + Grafana
                       Airflow orchestre Bronze -> Silver -> Gold -> ML -> export
```

Détails dans `docs/architecture.md`.

## Stack

| Besoin | Choix |
|---|---|
| Journal d'événements | Kafka 3.9 en mode KRaft |
| CDC | PostgreSQL 16 + Debezium 3.7 (Kafka Connect) |
| Traitement | Spark 4.0 (PySpark) + Delta Lake 4.0 |
| Qualité | Great Expectations |
| Machine Learning | Spark MLlib + MLflow |
| Orchestration | Airflow 2.10 (LocalExecutor) |
| Restitution | Superset + Grafana, sur PostgreSQL de service |
| Gouvernance | catalogue et registre RGPD dans `governance/` |

Tout tourne en Docker Compose local, avec des profils pour limiter la mémoire.

## Prérequis

- Docker Desktop avec au moins 8 Go de RAM alloués (16 Go conseillés).
- Python 3.10 ou plus, avec `pip`.
- Ports libres côté PC : 9092, 5433, 8080, 8083, 8088, 3000, 5000.

Le port PostgreSQL est **5433** car le port 5432 est souvent déjà occupé par
une installation locale.

## Installation

```bash
cp .env.example .env
pip install -r requirements.txt
```

## Démarrage des services

Le fichier `.env` contient `COMPOSE_PROFILES=core`, donc la commande simple
démarre uniquement Kafka et PostgreSQL. Les autres groupes se démarrent avec
`--profile`.

```bash
# Socle : Kafka + PostgreSQL
docker compose --env-file .env -f infra/docker-compose.yml up -d

# Spark + Delta (image construite une fois)
docker compose --env-file .env -f infra/docker-compose.yml --profile spark build spark
docker compose --env-file .env -f infra/docker-compose.yml --profile spark up -d spark

# CDC Debezium
docker compose --env-file .env -f infra/docker-compose.yml --profile cdc up -d debezium

# MLflow
docker compose --env-file .env -f infra/docker-compose.yml --profile ml up -d mlflow

# Dashboards
docker compose --env-file .env -f infra/docker-compose.yml --profile bi up -d

# Orchestration
docker compose --env-file .env -f infra/docker-compose.yml --profile airflow up -d airflow
```

| Service | Adresse | Identifiants |
|---|---|---|
| Kafka | `localhost:9092` | — |
| PostgreSQL | `localhost:5433` | `irrigation` / voir `.env` |
| Kafka Connect / Debezium | http://localhost:8083 | — |
| MLflow | http://localhost:5000 | — |
| Airflow | http://localhost:8080 | `admin` / `irrigation` |
| Superset | http://localhost:8088 | `admin` / `irrigation` |
| Grafana | http://localhost:3000 | `admin` / `irrigation` |

## Chaîne complète, étape par étape

### 1. Télécharger la grille météo historique (60 points, 2015-2025)

```bash
py -3 src/ingestion/grille_maroc.py
```

Les réponses sont mises en cache dans `data/cache/grille/` (non versionné).
L'API limite le volume de calcul : compter une vingtaine de minutes.

### 2. Remplir Kafka avec l'historique

```bash
py -3 src/ingestion/backfill_meteo.py --reset-topic
```

Chaque point et chaque heure donnent un message dans `meteo.raw`.

### 3. Flux temps réel (toutes les 15 minutes)

```bash
py -3 src/ingestion/live_meteo.py
```

Un seul tour de vérification :

```bash
py -3 src/ingestion/live_meteo.py --once
```

### 4. Parcelles et CDC

```bash
py -3 src/ingestion/parcelles.py --reset
py -3 src/ingestion/install_debezium.py
py -3 src/ingestion/parcelles.py --modifier   # doit créer un message dans agri.parcelles
```

### 5. Lakehouse

```bash
bash infra/spark/run.sh src/lakehouse/bronze_stream.py
bash infra/spark/run.sh src/lakehouse/silver.py
bash infra/spark/run.sh src/lakehouse/gold.py
bash infra/spark/run.sh src/ml/train.py
bash infra/spark/run.sh src/serving/export_gold.py
```

Le rapport de qualité est écrit dans `reports/quality/silver_meteo.json`, les
scores des modèles dans `reports/ml_metrics.json`.

### 6. Dashboards

```bash
py -3 src/serving/creer_roles.py
py -3 dashboards/superset/provision.py
```

Grafana charge son dashboard automatiquement au démarrage (datasource
`lecteur_bi`, lecture seule).

### 7. Orchestration

```bash
docker exec irrigationflow-airflow airflow dags test irrigationflow_pipeline 2025-12-01
```

### 8. Rejeu Kappa

Après un changement de règle dans `src/lakehouse/silver.py` ou `gold.py` :

```bash
bash infra/spark/run.sh src/lakehouse/silver.py
bash infra/spark/run.sh src/lakehouse/gold.py
bash infra/spark/run.sh src/serving/export_gold.py
```

Bronze conserve l'historique brut : le recalcul ne redemande rien à l'API.

### 9. Effacement RGPD

```bash
py -3 src/serving/effacement_parcelle.py --id 42
bash infra/spark/run.sh src/lakehouse/bronze_stream.py
bash infra/spark/run.sh src/lakehouse/silver.py
bash infra/spark/run.sh src/lakehouse/gold.py
bash infra/spark/run.sh src/serving/export_gold.py
py -3 src/serving/effacement_parcelle.py --id 42 --verifier
```

## Vérifications utiles

```bash
# Nombre de messages dans le topic météo
docker exec irrigationflow-kafka bash -c "cd /opt/kafka/bin && ./kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic meteo.raw"

# Nombre de lignes Bronze
bash infra/spark/run.sh -c "print(1)"   # remplacer par une requête Delta (voir docs)

# Tables de service
docker exec irrigationflow-postgres psql -U irrigation -d irrigationflow -c "SELECT count(*) FROM service.alertes;"
```

## Organisation du dépôt

| Dossier | Contenu |
|---|---|
| `docs/` | fiche de proposition, architecture, glossaire, exigences du CDC, contributions |
| `infra/` | docker-compose, images Spark et Airflow, configuration Superset |
| `data/sample/` | petit échantillon de données versionné |
| `data/cache/` | données téléchargées (non versionnées) |
| `src/ingestion/` | téléchargement, backfill, flux live, parcelles, Debezium |
| `src/lakehouse/` | jobs Spark Bronze, Silver, Gold |
| `src/quality/` | rapport Great Expectations produit par Silver |
| `src/analytics/` | requêtes Spark SQL et cube |
| `src/ml/` | entraînement et évaluation MLlib |
| `src/orchestration/dags/` | DAG Airflow |
| `src/serving/` | export Gold vers PostgreSQL, rôles, effacement |
| `dashboards/` | provisioning Superset et Grafana |
| `governance/` | catalogue de données et registre RGPD |
| `reports/` | rapport technique, diapositives, fiche de contribution |

## Source des données

Données météo : [Open-Meteo](https://open-meteo.com/), licence CC BY 4.0, usage
non commercial. Attribution obligatoire dans le rapport et sur les dashboards.

## Limites connues

- Rétention Kafka par défaut (7 jours) : le rejeu complet doit être fait dans
  cette fenêtre, ou la rétention doit être augmentée.
- La grille de 60 points donne une résolution spatiale grossière ; les
  parcelles sont rattachées au point le plus proche.
- Les parcelles et les exploitants sont fictifs (jeu de démonstration).
- Spark tourne en mode local dans un conteneur : le parallélisme est limité
  aux cœurs de la machine.
- Les règles de qualité et les seuils de la cible ML sont des choix documentés,
  pas des vérités agronomiques.
