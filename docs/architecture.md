# Architecture

## Choix : Kappa

Un seul chemin de traitement. L'historique et le temps réel passent par les
mêmes topics Kafka et par le même code Spark.

**Pourquoi Kappa** : les données météo sont des événements horaires, la logique
de traitement est la même pour l'historique et le flux, et nous évitons
d'écrire la logique métier deux fois (risque principal de Lambda).

**Limites** : la rétention Kafka doit être assez longue pour pouvoir rejouer,
et un rejeu complet coûte du temps de calcul. Bronze conserve les messages
bruts, ce qui permet de recalculer Silver et Gold sans redemander les données
à l'API.

## Composants

| Composant | Rôle | Remarque |
|---|---|---|
| Kafka (mode KRaft) | journal des événements | pas de Zookeeper |
| PostgreSQL | table des parcelles (source CDC) + base de service | une seule instance, bases `irrigationflow`, `airflow`, `superset` |
| Debezium (Kafka Connect) | capture des changements de la table parcelles | topic renommé `agri.parcelles` |
| Spark + Delta Lake | traitement streaming et batch, stockage lakehouse | mode local dans un conteneur, volume du projet |
| Great Expectations | contrôle qualité à l'entrée de Silver | rapport JSON versionné |
| MLflow | suivi des expériences ML | serveur local |
| Airflow | orchestration | LocalExecutor, client Docker pour piloter Spark |
| Superset | dashboard métier | lit le schéma `service` en lecture seule |
| Grafana | monitoring temps réel | même schéma `service`, provisioning automatique |

## Flux de données

1. Les producteurs publient les mesures météo dans `meteo.raw` (backfill
   historique puis flux live toutes les 15 minutes).
2. Debezium publie les changements de la table `parcelles` dans
   `agri.parcelles`.
3. Spark Structured Streaming écrit **Bronze** (brut + `source` +
   `ingestion_ts` + partition et offset Kafka).
4. Les contrôles Great Expectations valident les données, puis Spark écrit
   **Silver** (nettoyé, dédupliqué, typé, pseudonymisé) et les lignes rejetées
   dans `rejected.meteo`.
5. Spark calcule **Gold** : agrégats journaliers, indicateurs, features ML,
   cube région x mois x indicateur, alertes.
6. MLlib entraîne et évalue deux modèles ; MLflow garde la trace.
7. Un job d'export copie les tables Gold utiles vers PostgreSQL (schéma
   `service`) pour Superset et Grafana.
8. Airflow lance et surveille l'ensemble.

## Structure du lakehouse

```
lakehouse/
├── bronze/
│   ├── meteo/            messages météo bruts, avec source et ingestion_ts
│   └── parcelles/        enveloppes Debezium (before, after, op)
├── silver/
│   ├── meteo/            mesures valides, partitionnées par année
│   └── parcelles/        parcelles actives, exploitant pseudonymisé
├── rejected/
│   └── meteo/            lignes écartées avec leur motif
├── gold/
│   ├── meteo_journalier/
│   ├── indicateurs_parcelles/
│   ├── features_ml/
│   ├── cube_region_mois/
│   ├── alertes/
│   ├── metriques_modele/
│   └── model_*/
└── checkpoints/           positions de lecture Kafka
```

## Règles de la cible ML

Une irrigation est nécessaire si, sur les 7 jours **suivants** :

- le cumul d'évapotranspiration dépasse le cumul de pluie de plus de 25 mm ;
- et l'humidité du sol du jour est inférieure à 0,15.

Les features ne regardent que le passé et le jour courant : pluie 7 et 30
jours, ET0 7 jours, déficit hydrique, anomalie de température sur 30 jours,
humidité du sol, mois, jour de l'année, culture, surface.

## Schéma

Le schéma des composants et des flux est décrit ci-dessus. Une version
graphique peut être exportée depuis ce fichier pour le rapport
(`reports/schema_architecture.png` à produire avec diagrams.net ou équivalent).
