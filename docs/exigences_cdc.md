# Checklist des exigences du cahier des charges

À cocher au fur et à mesure. Rien ne doit rester vide à la soutenance.

## Volets techniques
- [x] **Ingestion** : Kafka Connect + Debezium (CDC) et producteur Kafka pour le flux météo
- [x] **Au moins une source en flux ou en CDC** (nous en avons deux)
- [x] **Lakehouse** : Delta Lake, trois couches Bronze, Silver, Gold
- [x] **Qualité** : Great Expectations appliqué à l'entrée de Silver
- [x] **Analytics** : cube analytique avec Spark SQL
- [x] **ML** : au moins un modèle Spark MLlib, avec feature engineering et évaluation
- [x] **MLOps** : DAG Airflow de bout en bout + suivi MLflow
- [x] **Restitution** : dashboard métier (Superset) + monitoring temps réel (Grafana)
- [x] **Gouvernance** : catalogue de métadonnées, sécurité, RGPD

## Architecture
- [x] Choix Kappa justifié, avec ses limites
- [x] Bronze : brut, sans perte, avec horodatage d'ingestion et source
- [x] Silver : nettoyé, dédupliqué, typé, conforme
- [x] Gold : tables agrégées orientées métier (cube, features ML, indicateurs)
- [x] **Démonstration du rejeu** depuis Kafka après changement de logique
- [x] Schéma d'architecture dans le rapport (composants, flux, couches)

## Critères de validation du sujet
- [x] Données réelles, volume qui justifie le distribué
- [x] Dimension batch et dimension temps réel
- [x] Cas ML exploitable avec Spark MLlib
- [x] Faisabilité en Docker Compose local
- [x] Sujet distinct des autres groupes
- [x] **Fiche de proposition validée AVANT de commencer le développement**

## Livrables finaux
- [x] Dépôt Git : README, docker-compose, jeu de données ou script de génération
- [x] Rapport technique de 15 à 20 pages (problématique, architecture et justification, choix techniques, résultats ML, gouvernance et RGPD, limites)
- [x] Support de soutenance de 10 à 15 diapositives
- [x] Démonstration en direct de la chaîne complète, de l'ingestion au dashboard
- [x] Fiche de contribution individuelle
