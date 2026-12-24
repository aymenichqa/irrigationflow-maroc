# Fiche de contribution individuelle

Projet **IrrigationFlow Maroc**, module « Processus Décisionnel BigData » (EMSI),
année universitaire 2026-2027.

Projet encadré par Mme Lamiaa Karim.
Trinôme : Ichqarrane Aymen, Moutchou Ihssane, Boujrada Youness.

| Membre | Périmètre principal | Contributions détaillées |
|---|---|---|
| **Ichqarrane Aymen** (rôle A) | Ingestion, lakehouse, qualité | scripts de téléchargement et de cache Open-Meteo, producteur de backfill Kafka, producteur temps réel, table des parcelles et mise en place de Debezium, jobs Spark Bronze et Silver, contrôles Great Expectations, correction de la grille, rejeu Kappa |
| **Moutchou Ihssane** (rôle B) | Analytics, Machine Learning | agrégats Gold, indicateurs de stress hydrique, cube Spark SQL région x mois x indicateur, features sans fuite temporelle, entraînement MLlib (régression logistique et forêt aléatoire), évaluation AUC/F1/matrice de confusion, suivi MLflow |
| **Boujrada Youness** (rôle C) | Orchestration, visualisation, gouvernance | DAG Airflow, export vers PostgreSQL de service, dashboard Superset, monitoring Grafana, catalogue de données, registre RGPD, procédure d'effacement, rapport et diapositives |

## Répartition des tâches par étape

| Étape | Responsable principal | Relecture |
|---|---|---|
| 1. Test API sur une ville | Aymen | Ihssane |
| 2. Docker Compose Kafka + PostgreSQL | Aymen | Youness |
| 3. Grille historique et backfill | Aymen | Youness |
| 4. Chaîne live horaire (Kafka, décision, dashboards) | Aymen | Ihssane |
| 5. Parcelles et Debezium | Aymen | Youness |
| 6. Bronze Spark Streaming | Aymen | Ihssane |
| 7. Silver et Great Expectations | Aymen | Ihssane |
| 8. Gold, indicateurs et cube | Ihssane | Aymen |
| 9. MLlib et MLflow | Ihssane | Youness |
| 10. Export, Superset, Grafana | Youness | Ihssane |
| 11. DAG Airflow | Youness | Aymen |
| 12. Gouvernance et RGPD | Youness | Aymen |
| 13. Rejeu Kappa | Aymen | Youness |
| 14. Rapport et diapositives | les trois | — |

## Déclaration

Chaque membre a participé à la conception, aux tests et à la rédaction. Les
tâches ci-dessus indiquent la responsabilité principale, pas une séparation
étanche : les choix d'architecture et les vérifications ont été faits ensemble.
