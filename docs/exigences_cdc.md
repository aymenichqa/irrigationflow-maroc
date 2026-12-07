# Checklist des exigences du cahier des charges

À cocher au fur et à mesure. Rien ne doit rester vide à la soutenance.

## Volets techniques
- [ ] **Ingestion** : Kafka Connect + Debezium (CDC) et producteur Kafka pour le flux météo
- [ ] **Au moins une source en flux ou en CDC** (nous en avons deux)
- [ ] **Lakehouse** : Delta Lake, trois couches Bronze, Silver, Gold
- [ ] **Qualité** : Great Expectations appliqué à l'entrée de Silver
- [ ] **Analytics** : cube analytique avec Spark SQL
- [ ] **ML** : au moins un modèle Spark MLlib, avec feature engineering et évaluation
- [ ] **MLOps** : DAG Airflow de bout en bout + suivi MLflow
- [ ] **Restitution** : dashboard métier (Superset) + monitoring temps réel (Grafana)
- [ ] **Gouvernance** : catalogue de métadonnées, sécurité, RGPD

## Architecture
- [ ] Choix Kappa justifié, avec ses limites
- [ ] Bronze : brut, sans perte, avec horodatage d'ingestion et source
- [ ] Silver : nettoyé, dédupliqué, typé, conforme
- [ ] Gold : tables agrégées orientées métier (cube, features ML, indicateurs)
- [ ] **Démonstration du rejeu** depuis Kafka après changement de logique
- [ ] Schéma d'architecture dans le rapport (composants, flux, couches)

## Critères de validation du sujet
- [ ] Données réelles, volume qui justifie le distribué
- [ ] Dimension batch et dimension temps réel
- [ ] Cas ML exploitable avec Spark MLlib
- [ ] Faisabilité en Docker Compose local
- [ ] Sujet distinct des autres groupes
- [ ] **Fiche de proposition validée AVANT de commencer le développement**

## Livrables finaux
- [ ] Dépôt Git : README, docker-compose, jeu de données ou script de génération
- [ ] Rapport technique de 15 à 20 pages (problématique, architecture et justification, choix techniques, résultats ML, gouvernance et RGPD, limites)
- [ ] Support de soutenance de 10 à 15 diapositives
- [ ] Démonstration en direct de la chaîne complète, de l'ingestion au dashboard
- [ ] Fiche de contribution individuelle
