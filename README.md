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
- Ports libres côté PC : 9092, 5433, 8080, 8084, 5001, 8088, 3001.

Le port PostgreSQL est **5433** car le port 5432 est souvent déjà occupé par
une installation locale.

## Installation

```bash
cp .env.example .env
pip install -r requirements.txt
```

## Démarrage rapide

Depuis un PC où les images sont déjà construites (Docker Desktop démarré) :

```bash
cp .env.example .env                      # une seule fois
pip install -r requirements.txt           # une seule fois

# 1. Socle : Kafka + PostgreSQL (environ 30 s)
docker compose --env-file .env -f infra/docker-compose.yml up -d --wait

# 2. Spark (environ 5 s)
docker compose --env-file .env -f infra/docker-compose.yml --profile spark up -d spark

# 3. Debezium + MLflow (environ 5 s)
docker compose --env-file .env -f infra/docker-compose.yml --profile cdc --profile ml up -d debezium mlflow

# 4. Airflow (environ 2 min, le plus lent)
docker compose --env-file .env -f infra/docker-compose.yml --profile airflow up -d airflow

# 5. Superset + Grafana (environ 1 min)
docker compose --env-file .env -f infra/docker-compose.yml --profile bi up -d
```

Un démarrage à froid mesuré prend environ 3 min 40 s au total. Les URLs sont
plus bas. Le guide de démonstration pas à pas est dans `docs/guide_demo.md`.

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
| Kafka Connect / Debezium | http://localhost:8084 | — |
| MLflow | http://localhost:5001 | — |
| Airflow | http://localhost:8080 | `admin` / `irrigation` |
| Superset | http://localhost:8088 | `admin` / `irrigation` |
| Grafana | http://localhost:3001 | `admin` / `irrigation` |

## Chaîne complète, étape par étape

### 1. Télécharger la grille météo historique (grille de 60 points, 56 téléchargés, 2015-2025)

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

# Nombre de lignes par couche (Bronze, Silver, rejets, Gold)
bash infra/spark/run.sh src/lakehouse/verification.py

# Tables de service
docker exec irrigationflow-postgres psql -U irrigation -d irrigationflow -c "SELECT count(*) FROM service.alertes;"
```

## Problèmes fréquents

- `port is already allocated` : un autre programme utilise le port. Vérifier
  avec `netstat -ano | findstr :PORT` puis changer le port côté PC dans
  `infra/docker-compose.yml`.
- Compose ne lit pas `.env` : toujours ajouter `--env-file .env` avant
  `-f infra/docker-compose.yml`.
- Kafka reste `starting` : attendre la fin du formatage du journal, puis
  regarder `docker logs irrigationflow-kafka`.
- Debezium ne voit pas les changements : vérifier que `SHOW wal_level;`
  répond `logical` et que le connecteur est `RUNNING`
  (`py -3 src/ingestion/install_debezium.py --etat`).
- Un job Spark échoue avec `Failed to find data source: kafka` : reconstruire
  l'image Spark (`--profile spark build spark`).
- MLflow répond `Invalid Host header` : le serveur doit autoriser l'hôte
  `mlflow:5000` (déjà réglé dans `infra/docker-compose.yml`).
- Le conteneur Spark n'est pas démarré : lancer
  `docker compose --env-file .env -f infra/docker-compose.yml --profile spark up -d spark`.
- Erreur `posthog.greatexpectations.io` dans les logs Spark : c'est la
  télémétrie de Great Expectations, sans effet sur le résultat.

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
  cette fenêtre. Passé ce délai, réinjecter l'historique depuis le cache local
  (`py -3 src/ingestion/backfill_meteo.py --reset-topic`) avant de rejouer
  depuis Kafka.
- La grille compte 60 points, dont 56 téléchargés (quota Open-Meteo) : la
  résolution spatiale reste grossière, et les parcelles sont rattachées au
  point le plus proche.
- Les parcelles et les exploitants sont fictifs (jeu de démonstration).
- Spark tourne en mode local dans un conteneur : le parallélisme est limité
  aux cœurs de la machine.
- Les règles de qualité et les seuils de la cible ML sont des choix documentés,
  pas des vérités agronomiques.
