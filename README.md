![Logo de l'EMSI](docs/logo_emsi.png)

# IrrigationFlow Maroc

Plateforme décisionnelle Big Data d'aide à l'irrigation et d'alerte de stress
hydrique pour l'agriculture marocaine.

Projet réalisé en trinôme dans le cadre du module « Processus Décisionnel BigData »
(EMSI), année universitaire 2026-2027.

**Encadré par** : Mme Lamiaa Karim.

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

Architecture **Kappa** : l'historique et le direct traversent les mêmes couches
(Kafka, Bronze, Silver, Gold), avec le même code et les mêmes règles.

- **Rejeu historique**, lancé à la main : l'archive Open-Meteo 2015-2025 est
  rejouée dans `meteo.raw`. On peut tout recalculer après un changement de règle.
- **Décision live**, toutes les heures : le DAG `irrigationflow_live` récupère la
  journée en cours et la prévision à 7 jours dans `meteo.live`, applique la règle
  et le modèle, puis met à jour les dashboards.

Les tables des deux flux sont séparées pour garder un historique reproductible.

![Schéma d'architecture](reports/schema_architecture.png)

Détails dans [docs/architecture.md](docs/architecture.md).

## Résultat

La décision du jour dans Superset, calculée le 22 décembre 2026 : 12 parcelles à
irriguer sur 180.

![Superset, décision du jour](reports/captures/07_superset_decision.png)

Grafana surveille l'âge du calcul et la qualité des données.

![Grafana, suivi de la chaîne](reports/captures/09_grafana_dashboard.png)

Sur la période de test 2024-2025, la forêt aléatoire retrouve 90 % des besoins
d'irrigation (AUC 0,951), mais seulement 40 % en novembre. La démarche complète est
dans le [rapport](reports/IrrigationFlow_rapport.pdf).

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

Dans `.env`, remplacer la valeur de `SEL_PSEUDONYMISATION` par une longue valeur
aléatoire. Ce sel protège les noms et téléphones des parcelles ; il ne doit jamais
aller dans Git.

## Démarrage

Les services sont répartis en profils, à démarrer dans cet ordre. Au premier
lancement, Docker construit les images, ce qui prend plus de temps.

```bash
# 1. Socle : Kafka + PostgreSQL
docker compose --env-file .env -f infra/docker-compose.yml up -d --wait

# 2. Spark + Delta
docker compose --env-file .env -f infra/docker-compose.yml --profile spark up -d spark

# 3. Debezium + MLflow
docker compose --env-file .env -f infra/docker-compose.yml --profile cdc --profile ml up -d debezium mlflow

# 4. Airflow (le plus lent, environ 2 min)
docker compose --env-file .env -f infra/docker-compose.yml --profile airflow up -d airflow

# 5. Superset + Grafana
docker compose --env-file .env -f infra/docker-compose.yml --profile bi up -d
```

Avec les images déjà construites, le démarrage complet prend environ 4 minutes.
Le détail de chaque service est dans [infra/README.md](infra/README.md).

| Service | Adresse | Identifiants |
|---|---|---|
| Kafka | `localhost:9092` | — |
| PostgreSQL | `localhost:5433` | `irrigation` / voir `.env` |
| Kafka Connect / Debezium | http://localhost:8084 | — |
| MLflow | http://localhost:5001 | — |
| Airflow | http://127.0.0.1:8080 | `admin` / `irrigation` |
| Superset | http://localhost:8088 | `admin` / `irrigation` |
| Grafana | http://localhost:3001 | `admin` / `irrigation` |

## Chaîne complète, étape par étape

### 1. Télécharger la grille météo historique (60 points au Maroc, 2015-2025)

```bash
py -3 src/ingestion/grille_maroc.py
```

Les réponses sont mises en cache dans `data/cache/grille/` (non versionné).
L'API limite le volume gratuit : compter environ 2 min 10 s par point, donc plus
de deux heures pour les 60 points. Le script reprend là où il s'est arrêté.

### 2. Remplir Kafka avec l'historique

```bash
py -3 src/ingestion/backfill_meteo.py --reset-topic
```

Chaque point et chaque heure donnent un message dans `meteo.raw`.

### 3. Chaîne live (toutes les heures)

Le producteur interroge l'API de prévision pour les 60 points et publie dans
le topic `meteo.live` les mesures horaires du jour (`source = live`) et les
cumuls prévus sur 7 jours (`source = prevision`). Il republie seul les jours
manquants, jusqu'à 30 jours en arrière, si le PC est resté éteint.

```bash
# Un cycle manuel, dans l'ordre du DAG (depuis PowerShell) :
docker exec -e KAFKA_BOOTSTRAP=kafka:29092 -e TOPIC_METEO_LIVE=meteo.live irrigationflow-spark python3 /projet/src/ingestion/live_meteo.py --once
bash infra/spark/run.sh src/lakehouse/bronze_stream.py --live
bash infra/spark/run.sh src/lakehouse/silver.py --live
bash infra/spark/run.sh src/lakehouse/gold.py --live
bash infra/spark/run.sh src/ml/predire_live.py
```

Silver contrôle la qualité, Gold calcule les indicateurs et la règle
(ET0 - pluie > 25 mm sur les 7 jours prévus et humidité du sol < 0,15), puis la
dernière étape ajoute la probabilité du modèle et remplace `service.alertes_live`,
`service.suivi_live` et `service.meteo_live_journalier` en une seule transaction.
Si une étape échoue, le dernier résultat valable reste affiché avec sa date. Une
parcelle à qui il manque des jours est signalée « incomplète », sans alerte ni
probabilité.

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

Après une correction de la grille, `py -3 src/ingestion/parcelles.py --recaler`
déplace les parcelles mal placées sans changer leur culture ni leur surface.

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
# Rejeu historique complet, manuel (environ 22 min) :
docker exec irrigationflow-airflow airflow dags test irrigationflow_pipeline 2025-12-01

# Chaîne live : DAG actif, déclenché automatiquement chaque heure.
# Déclenchement manuel pour vérifier :
docker exec irrigationflow-airflow airflow dags trigger irrigationflow_live
docker exec irrigationflow-airflow airflow dags list-runs -d irrigationflow_live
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

# Décision live : dernière exécution, compteurs et probabilité max
docker exec irrigationflow-postgres psql -U irrigation -d irrigationflow -c "SELECT date_donnees, points_suivis, parcelles_suivies, parcelles_incompletes, alertes_prevision, alertes_modele, probabilite_max FROM service.suivi_live;"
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
| `docs/` | architecture détaillée et contributions de l'équipe |
| `infra/` | docker-compose, images Spark et Airflow, configuration Superset |
| `data/sample/` | petit échantillon de données versionné |
| `data/cache/` | données téléchargées (non versionnées) |
| `src/ingestion/` | téléchargement, backfill, flux live, parcelles, Debezium |
| `src/lakehouse/` | jobs Spark Bronze, Silver, Gold |
| `src/analytics/` | requêtes Spark SQL et cube |
| `src/ml/` | entraînement, évaluation MLlib et décision live |
| `src/orchestration/dags/` | les deux DAG Airflow |
| `src/serving/` | export Gold vers PostgreSQL, rôles, effacement |
| `dashboards/` | provisioning Superset et Grafana |
| `governance/` | catalogue de données et registre RGPD |
| `reports/` | rapport du projet (PDF), diapositives de soutenance, schéma, captures, contrôles de qualité et scores des modèles |

## Source des données

Données météo : [Open-Meteo](https://open-meteo.com/), licence CC BY 4.0, usage
non commercial. Attribution obligatoire dans le rapport et sur les dashboards.

## Limites connues

- Rétention Kafka par défaut (7 jours) : le rejeu complet doit être fait dans
  cette fenêtre. Passé ce délai, réinjecter l'historique depuis le cache local
  (`py -3 src/ingestion/backfill_meteo.py --reset-topic`) avant de rejouer
  depuis Kafka.
- La grille compte 60 points au Maroc : la résolution spatiale reste grossière, et
  les parcelles sont rattachées à un point sans correction d'altitude.
- Les parcelles et les exploitants sont fictifs (jeu de démonstration).
- Spark tourne en mode local dans un conteneur : le parallélisme est limité
  aux cœurs de la machine.
- **Modèle prudent en hiver** : le 22 décembre 2026, probabilité maximale
  0,2518, donc 0 alerte du modèle, contre 12 alertes avec la règle sur la
  prévision. Le modèle ne voit que le passé et le jour même.
- La prévision Open-Meteo est une prévision, et son ET0 est environ 7 % plus basse
  que celle de l'archive sur les points comparés.
- Les règles de qualité et les seuils de la cible ML sont des choix documentés,
  pas des vérités agronomiques.
