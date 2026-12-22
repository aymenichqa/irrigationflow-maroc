# Infrastructure locale

Tout tourne avec Docker Compose, sur un seul ordinateur. Le fichier `.env` à
la racine fournit les identifiants et les ports.

## Démarrage

```bash
cp .env.example .env          # une seule fois, puis ajuster si besoin
docker compose --env-file .env -f infra/docker-compose.yml up -d
```

Kafka et PostgreSQL n'ont pas de profil : ils démarrent toujours. Les autres
services sont rangés par groupes pour économiser la mémoire.

```bash
# Spark + Delta (construire l'image une fois)
docker compose --env-file .env -f infra/docker-compose.yml --profile spark build spark
docker compose --env-file .env -f infra/docker-compose.yml --profile spark up -d spark

# CDC
docker compose --env-file .env -f infra/docker-compose.yml --profile cdc up -d debezium

# MLflow
docker compose --env-file .env -f infra/docker-compose.yml --profile ml up -d mlflow

# Dashboards
docker compose --env-file .env -f infra/docker-compose.yml --profile bi up -d

# Airflow
docker compose --env-file .env -f infra/docker-compose.yml --profile airflow build airflow
docker compose --env-file .env -f infra/docker-compose.yml --profile airflow up -d airflow
```

## Services et ports

| Service | Conteneur | Image | Port sur le PC | Rôle |
|---|---|---|---|---|
| Kafka | `irrigationflow-kafka` | `apache/kafka:3.9.0` | 9092 | journal, mode KRaft |
| PostgreSQL | `irrigationflow-postgres` | `postgres:16-alpine` | **5433** | parcelles + base de service |
| Spark | `irrigationflow-spark` | `irrigationflow-spark:latest` | — | jobs Bronze/Silver/Gold/ML/export |
| Debezium | `irrigationflow-debezium` | `quay.io/debezium/connect:3.7` | **8084** | CDC de la table parcelles |
| MLflow | `irrigationflow-mlflow` | `ghcr.io/mlflow/mlflow:v3.18.0` | **5001** | suivi des expériences |
| Airflow | `irrigationflow-airflow` | `irrigationflow-airflow:latest` | 8080 | orchestration |
| Superset | `irrigationflow-superset` | `irrigationflow-superset:latest` (base `apache/superset:4.1.2`) | 8088 | dashboard métier |
| Grafana | `irrigationflow-grafana` | `grafana/grafana-oss:11.3.0` | **3001** | monitoring temps réel |

Les ports 5433, 8084, 5001 et 3001 sont volontaires : les ports habituels
(5432, 8083, 5000, 3000) sont déjà occupés par d'autres applications de la
machine.

## Kafka : deux adresses pour le même courtier

Kafka renvoie au client l'adresse annoncée dans `KAFKA_ADVERTISED_LISTENERS` :

- `EXTERNAL` sur `localhost:9092` : scripts Python lancés sur le PC ;
- `INTERNAL` sur `kafka:29092` : conteneurs Spark, Debezium, Airflow ;
- `CONTROLLER` sur `kafka:9093` : coordination interne.

Un script sur le PC utilise `localhost:9092` ; un job dans un conteneur utilise
`kafka:29092`. C'est pour cela que Spark et Debezium n'ont pas besoin d'être
reconfigurés.

## Profils

| Profil | Services |
|---|---|
| (aucun) | Kafka, PostgreSQL |
| `spark` | conteneur Spark avec Delta, Great Expectations, MLflow client |
| `cdc` | Debezium / Kafka Connect |
| `ml` | MLflow |
| `airflow` | Airflow |
| `bi` | Superset, Grafana |

## Vérifications utiles

```bash
# Kafka répond et liste les topics
docker exec irrigationflow-kafka bash -c "cd /opt/kafka/bin && ./kafka-topics.sh --bootstrap-server localhost:9092 --list"

# Nombre de messages d'un topic
docker exec irrigationflow-kafka bash -c "cd /opt/kafka/bin && ./kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic meteo.raw"

# PostgreSQL
docker exec irrigationflow-postgres pg_isready -U irrigation -d irrigationflow
docker exec irrigationflow-postgres psql -U irrigation -d irrigationflow -c "SHOW wal_level;"

# Debezium
py -3 src/ingestion/install_debezium.py --etat

# Kafka Connect
curl -s http://localhost:8084/connectors
```

`SHOW wal_level;` doit répondre `logical`, sinon Debezium ne peut pas lire les
changements de la table `parcelles`.

## Job Spark

```bash
bash infra/spark/run.sh src/lakehouse/bronze_stream.py
```

Le script délègue au conteneur Spark déjà démarré. Les jars Delta, PostgreSQL
et Kafka sont intégrés à l'image : aucun téléchargement au moment du job.

## Arrêt

```bash
# Pause : tout est conservé, y compris les tableaux de bord Superset (conseillé)
docker compose --env-file .env -f infra/docker-compose.yml --profile spark --profile cdc --profile ml --profile bi --profile airflow stop

# Arrêt avec suppression des conteneurs : les volumes sont conservés, mais Superset
# perd ses tableaux de bord (les recréer avec dashboards/superset/provision.py)
docker compose --env-file .env -f infra/docker-compose.yml --profile spark --profile cdc --profile ml --profile bi --profile airflow down

# Tout supprimer, y compris les données
docker compose --env-file .env -f infra/docker-compose.yml --profile spark --profile cdc --profile ml --profile bi --profile airflow down -v
```

## En cas de problème

- `port is already allocated` : vérifier avec `netstat -ano | findstr :PORT` puis
  changer le port côté PC dans `docker-compose.yml`.
- Kafka reste `starting` : attendre le formatage du journal, puis
  `docker logs irrigationflow-kafka`.
- Debezium ne voit pas les changements : vérifier `wal_level=logical` et que le
  connecteur est `RUNNING` (`py -3 src/ingestion/install_debezium.py --etat`).
- Un job Spark échoue avec `Failed to find data source: kafka` : reconstruire
  l'image Spark (`--profile spark build spark`).
- MLflow répond `Invalid Host header` : le serveur doit autoriser l'hôte
  `mlflow:5000` (déjà réglé dans le compose).
