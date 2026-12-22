# IrrigationFlow Maroc — support de soutenance

## Diapositive 1 — Titre

**IrrigationFlow Maroc**
Plateforme décisionnelle d'aide à l'irrigation et d'alerte de stress hydrique

Processus Décisionnel BigData — EMSI
Ichqarrane Aymen, Moutchou Ihssane, Boujrada Youness

## Diapositive 2 — Le problème

- Le Maroc manque d'eau agricole, les sécheresses se répètent.
- L'exploitant décide d'irriguer sans vision agrégée météo + sol.
- Trop tôt : eau gaspillée. Trop tard : rendement perdu.

**Question** : une irrigation sera-t-elle nécessaire dans 7 jours, parcelle par parcelle ?

## Diapositive 3 — Les données

- Open-Meteo, licence CC BY 4.0, données réelles.
- Historique horaire 2015-2025, grille de points sur le Maroc.
- Six variables : température, humidité, pluie, vent, ET0, humidité du sol.
- 180 parcelles fictives (culture, surface, GPS) dans PostgreSQL.
- Flux live toutes les 15 minutes.

## Diapositive 4 — Architecture Kappa

```
Archive + live --> Kafka --> Bronze --> Silver --> Gold --> ML
Parcelles --> Debezium ----^                  |
                                              +--> PostgreSQL --> dashboards
```

- Un seul chemin de traitement.
- L'historique est rejoué, puis le live prend le relais.
- Rejeu possible après changement de règle.

## Diapositive 5 — Ingestion

- Backfill : 5 358 528 messages pour 56 points.
- Trois partitions Kafka, clé = point de grille.
- Flux live : mêmes messages, source `live`.
- CDC Debezium : 180 parcelles, puis chaque changement.
- Cache local : aucune dépendance à l'API pendant la démo.

## Diapositive 6 — Lakehouse

- **Bronze** : message brut, source, horodatage, partition, offset.
- **Silver** : dédupliqué, typé, valeurs hors plage rejetées, parcelles pseudonymisées.
- **Gold** : agrégats journaliers, indicateurs, features, cube, alertes.
- Delta Lake : écritures fiables, historique des versions.

## Diapositive 7 — Qualité

- Great Expectations à l'entrée de Silver.
- Règles : plages physiques, nulls, doublons, cohérence GPS.
- Rapport JSON versionné dans `reports/quality/`.
- Lignes rejetées comptées et conservées avec leur motif.

## Diapositive 8 — Indicateurs métier

- Pluie cumulée 7 et 30 jours.
- ET0 sur 7 jours.
- Déficit hydrique = ET0 - pluie.
- Anomalie de température sur 30 jours.
- Humidité du sol du jour.

## Diapositive 9 — Cible ML

> Irrigation nécessaire si, sur les 7 jours suivants, ET0 - pluie > 25 mm
> et humidité du sol < 0,15.

- Features uniquement sur le passé (pas de fuite).
- Découpage temporel : entraînement ≤ 2023, test ≥ 2024.
- Deux modèles : régression logistique et forêt aléatoire.
- Métriques : AUC, F1, précision, rappel, matrice de confusion.
- Suivi MLflow.

## Diapositive 10 — Résultats ML

| Modèle | AUC | F1 |
|---|---|---|
| Régression logistique | 0,9187 | 0,8488 |
| Forêt aléatoire | 0,9463 | 0,8862 |

- Le modèle sert à prioriser les parcelles, pas à décider seul.
- Seuils à valider avec un agronome.

## Diapositive 11 — Orchestration et restitution

- DAG Airflow : Bronze → Silver → Gold → ML → export.
- Export des tables Gold vers PostgreSQL (schéma `service`).
- Dashboard Superset : alertes par région, culture, priorité.
- Grafana : température, humidité du sol, pluie, ET0, alertes.

## Diapositive 12 — Gouvernance et RGPD

- Catalogue : propriétaire, sensibilité, conservation par table.
- Pseudonymisation dès Silver (SHA-256 salé).
- Rôle `lecteur_bi` en lecture seule sur `service`.
- Effacement propagé de PostgreSQL jusqu'aux dashboards.
- Attribution Open-Meteo (CC BY 4.0).

## Diapositive 13 — Démonstration du rejeu

1. Changer un seuil dans Silver ou Gold (exemple : 25 -> 40 mm).
2. Rejouer depuis Kafka : Bronze, Silver, Gold puis export (ou Gold depuis Bronze
   pour un recalcul local).
3. Aucune requête à l'API : la source est le journal Kafka ou Bronze.
4. Les dashboards affichent les nouveaux indicateurs (28 -> 0 alerte, puis retour
   à 28 après remise du seuil à 25 mm).

**Limite** : la rétention Kafka de 7 jours limite le rejeu depuis Kafka ; le
cache local permet de réinjecter l'historique. Bronze garde l'historique.

**Kappa tient sa promesse** : un seul code, un seul journal.

## Diapositive 14 — Limites et conclusion

- 56 points sur 60 (quota Open-Meteo), 5,36 M messages.
- Résolution spatiale grossière, parcelles fictives.
- Seuils agronomiques à valider.
- Spark en local, rétention Kafka à augmenter.

**Acquis** : chaîne complète, rejeu, qualité, ML évalué, gouvernance.
