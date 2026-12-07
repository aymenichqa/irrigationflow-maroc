# Architecture

## Choix : Kappa

Un seul chemin de traitement. L'historique et le temps réel passent par les mêmes topics Kafka et par le même code Spark.

**Pourquoi Kappa** : les données météo sont des événements horaires, la logique de traitement est la même pour l'historique et le flux, et nous évitons d'écrire la logique métier deux fois (risque principal de Lambda).

**Limites** : la rétention Kafka doit être assez longue pour pouvoir rejouer, et un rejeu complet coûte du temps de calcul.

## Composants (version volontairement légère)

| Composant | Rôle | Remarque |
|---|---|---|
| Kafka (mode KRaft) | journal des événements | pas de Zookeeper |
| PostgreSQL | table des parcelles (source CDC) + base de service | une seule instance, deux schémas |
| Debezium (Kafka Connect) | capture des changements de la table parcelles | |
| Spark + Delta Lake | traitement streaming et batch, stockage lakehouse | stockage sur volume local, pas de MinIO |
| Great Expectations | contrôle qualité à l'entrée de Silver | bibliothèque Python, pas un service |
| MLflow | suivi des expériences ML | |
| Airflow | orchestration | exécuteur local |
| Superset | dashboard métier | lit la base de service |
| Grafana | monitoring temps réel | lit la base de service |

## Flux de données

1. Les producteurs publient les mesures météo dans le topic `meteo.raw` (historique rejoué puis flux live).
2. Debezium publie les changements de la table parcelles dans `agri.parcelles`.
3. Spark Structured Streaming écrit **Bronze** (brut + `source` + `ingestion_ts`).
4. Les contrôles Great Expectations valident les données, puis Spark écrit **Silver** (nettoyé, dédupliqué, typé, pseudonymisé).
5. Spark calcule **Gold** (agrégats journaliers, features ML, indicateurs, cube).
6. MLlib entraîne et évalue le modèle, MLflow garde la trace.
7. Un job d'export copie les tables Gold utiles vers PostgreSQL (couche de service) pour Superset et Grafana.
8. Airflow lance et surveille l'ensemble.

## Schéma

À compléter avec un schéma propre (diagrams.net ou équivalent) pour le rapport. Exporter l'image dans `reports/`.
