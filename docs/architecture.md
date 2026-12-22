# Architecture

## Choix : Kappa

Un seul chemin de traitement. L'historique et le direct passent par les mêmes
couches et par le même code Spark. Ils ont chacun leur topic et leurs tables, pour
garder un historique reproductible.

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
| Great Expectations | contrôle qualité à l'entrée de Silver, avant le nettoyage | arrête le job si moins de 99 % des lignes respectent une règle |
| MLflow | suivi des expériences ML | serveur local |
| Airflow | orchestration | LocalExecutor, client Docker pour piloter Spark |
| Superset | dashboard métier | lit le schéma `service` en lecture seule |
| Grafana | monitoring temps réel | même schéma `service`, provisioning automatique |

## Flux de données

### Rejeu historique (manuel)

1. Le backfill publie l'archive météo 2015-2025 dans `meteo.raw`.
2. Debezium publie les changements de la table `parcelles` dans
   `agri.parcelles`.
3. Spark Structured Streaming écrit **Bronze** (brut + `source` +
   `ingestion_ts` + partition et offset Kafka).
4. Les points hors du Maroc sont écartés, Great Expectations contrôle l'entrée,
   puis Spark écrit **Silver** (nettoyé, dédupliqué, typé, pseudonymisé) et les lignes rejetées
   dans `rejected.meteo`.
5. Spark calcule **Gold** : agrégats journaliers, indicateurs, features ML,
   cube région x mois x indicateur, alertes.
6. MLlib entraîne et évalue deux modèles ; MLflow garde la trace.
7. Un job d'export copie les tables Gold utiles vers PostgreSQL (schéma
   `service`) pour Superset et Grafana.
8. Le DAG `irrigationflow_pipeline` lance et surveille l'ensemble, à la main.

### Décision live (automatique, chaque heure)

1. `live_meteo.py` interroge Open-Meteo pour les 60 points et publie dans
   `meteo.live` : les mesures horaires du jour (`source = live`) et les cumuls
   journaliers prévus à 7 jours (`source = prevision`). Il rattrape seul les
   jours manquants, jusqu'à 30 jours en arrière.
2. `bronze_stream.py --live` copie le topic dans `bronze.live_meteo` et lit aussi
   les changements de parcelles.
3. `silver.py --live` garde la dernière version de chaque heure, contrôle
   l'entrée avec Great Expectations et écarte les lignes hors plage.
4. `gold.py --live` calcule les indicateurs avec les fonctions de l'historique et
   applique la règle à la prévision. Une parcelle à qui il manque des jours est
   marquée incomplète, sans alerte.
   `predire_live.py` ajoute ensuite la probabilité du modèle et remplace
   `service.alertes_live`, `service.suivi_live` et `service.meteo_live_journalier`
   en une seule transaction. En cas d'échec, l'ancien résultat reste affiché.
5. Superset et Grafana affichent la décision du jour en plus du rejeu
   historique.
6. Le DAG `irrigationflow_live` exécute ce cycle toutes les heures. Il est
   actif dès sa création ; le pipeline historique reste manuel.

Le producteur, Bronze, Silver, Gold et la décision sont cinq tâches Airflow : si
l'une échoue, elle est relancée une fois, puis les suivantes ne tournent pas.

## Structure du lakehouse

```
lakehouse/
├── bronze/
│   ├── meteo/            messages météo bruts, avec source et ingestion_ts
│   ├── live_meteo/       flux live (heures du jour) et prévisions journalières
│   └── parcelles/        enveloppes Debezium (before, after, op)
├── silver/
│   ├── meteo/            mesures valides, partitionnées par année
│   ├── live_meteo/       mesures et prévisions live valides
│   └── parcelles/        parcelles actives, exploitant pseudonymisé
├── rejected/
│   ├── meteo/            lignes écartées avec leur motif
│   └── live_meteo/       même chose pour le direct
├── gold/
│   ├── meteo_journalier/
│   ├── indicateurs_parcelles/
│   ├── features_ml/
│   ├── cube_region_mois/
│   ├── alertes/
│   ├── live_meteo_journalier/
│   ├── live_indicateurs/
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

## Tables de service de la chaîne live

| Table / vue | Contenu |
|---|---|
| `service.alertes_live` | 180 parcelles du jour : sol, pluie/ET0 7 jours, déficit passé et prévu, probabilité du modèle, alerte prévision, alerte modèle, `donnees_completes` |
| `service.suivi_live` | une ligne par cycle : date des données, jours d'historique, points et parcelles suivis, parcelles incomplètes, compteurs d'alertes, probabilité max et moyenne |
| `service.meteo_live_journalier` | météo journalière live des 31 derniers jours par point de grille |
| `service.kpi_live_region` | vue par région : parcelles, alertes prévision, probabilité moyenne et max, humidité du sol, déficit prévu moyen |

## Schéma

![Schéma d'architecture](../reports/schema_architecture.png)
