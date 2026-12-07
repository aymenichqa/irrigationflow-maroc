# IrrigationFlow Maroc

Plateforme décisionnelle Big Data d'aide à l'irrigation et d'alerte de stress hydrique pour l'agriculture marocaine.

Projet réalisé dans le cadre du module « Processus Décisionnel BigData » (EMSI), en trinôme.

## L'idée en quelques lignes

Le Maroc connaît une sécheresse récurrente et l'eau agricole se fait rare. Notre plateforme reçoit des données météo réelles en continu, les nettoie par couches, calcule des indicateurs de stress hydrique et prédit, pour chaque parcelle, si une irrigation sera nécessaire dans les 7 jours.

## Équipe

| Rôle | Nom | Périmètre |
|---|---|---|
| A | Ichqarrane Aymen | Ingestion, lakehouse, qualité |
| B | Moutchou Ihssane | Analytics, Machine Learning |
| C | Youness Boujrada| Orchestration, visualisation, gouvernance |

## Architecture en bref

Architecture **Kappa** : un seul chemin de traitement pour l'historique et le temps réel.

```
Open-Meteo (historique + live) --> Kafka --+
PostgreSQL parcelles --> Debezium (CDC) ---+
                                           v
                     BRONZE (brut)  -->  SILVER (propre)  -->  GOLD (métier)
                                         ^ Great Expectations
                                                  |
                       Spark SQL / MLlib (MLflow) / PostgreSQL de service
                                                  |
                                   Superset (métier) + Grafana (monitoring)
                              Airflow orchestre l'ensemble
```

Détails dans `docs/architecture.md`.

## Démarrage rapide

1. Installer Docker Desktop et Python 3.10 ou plus.
2. Copier `.env.example` en `.env`.
3. `pip install -r requirements.txt`
4. Suivre les étapes du fichier `CONSIGNES.md`. Les instructions de lancement détaillées seront ajoutées ici au fur et à mesure.

## Organisation du dépôt

| Dossier | Contenu |
|---|---|
| `docs/` | fiche de proposition, architecture, glossaire, exigences du CDC |
| `infra/` | docker-compose et configuration des services |
| `data/sample/` | petit échantillon de données versionné |
| `data/cache/` | données téléchargées (non versionnées) |
| `src/ingestion/` | téléchargement, backfill et producteurs Kafka |
| `src/lakehouse/` | jobs Spark Bronze, Silver, Gold |
| `src/quality/` | règles Great Expectations |
| `src/analytics/` | requêtes Spark SQL et cube |
| `src/ml/` | features, entraînement, évaluation, MLflow |
| `src/orchestration/dags/` | DAG Airflow |
| `src/serving/` | export Gold vers PostgreSQL de service |
| `dashboards/` | exports Superset et Grafana |
| `governance/` | catalogue de données, RGPD |
| `reports/` | rapport technique, diapositives, fiche de contribution |

## Source des données

Données météo : [Open-Meteo](https://open-meteo.com/), licence CC BY 4.0, usage non commercial. Attribution obligatoire dans le rapport et sur le dashboard.

## Limites connues

À compléter au fil du projet (rétention Kafka, coût du rejeu, résolution spatiale des données, parcelles fictives).
