# Fiche de proposition : IrrigationFlow Maroc

**Trinôme** :Ichqarrane Aymen, Moutchou Ihssane , Boujrada Youness
**Date** : 27/11/2026

## 1. Titre et problème métier

**IrrigationFlow Maroc : plateforme décisionnelle d'aide à l'irrigation et d'alerte de stress hydrique.**

Le Maroc subit une sécheresse récurrente et l'eau agricole est rare. Les exploitants manquent d'un outil simple pour décider quand irriguer. Notre plateforme prédit, parcelle par parcelle, si une irrigation sera nécessaire dans les 7 prochains jours et déclenche des alertes de stress hydrique par région.

## 2. Sources de données

- **Historique (batch)** : météo horaire ERA5 de 2015 à 2025 via l'API d'archive Open-Meteo (température, humidité, précipitations, vent, évapotranspiration, humidité du sol), pour une grille d'environ 60 points sur le Maroc. Plusieurs millions de lignes.
- **Flux (temps réel)** : valeurs courantes et prévisions de la même API, interrogées toutes les 15 minutes et publiées dans Kafka.
- **CDC** : table PostgreSQL des parcelles et exploitants (nom, téléphone, GPS, culture, surface), captée par Debezium. Les parcelles sont générées par un script à partir de coordonnées réalistes.
- Licence CC BY 4.0, usage non commercial, attribution à Open-Meteo.

## 3. Architecture : Kappa

Médaillon Bronze / Silver / Gold sur Delta Lake. Les données sont des événements horaires et la logique est unique pour l'historique et le temps réel. L'historique est rejoué dans Kafka (backfill), puis le flux live prend le relais. Nous démontrerons le **rejeu** depuis Kafka après un changement de règle de qualité.

Limites : durée de rétention Kafka et coût d'un rejeu complet.

## 4. Question prédictive et indicateurs

Classification : « une irrigation sera-t-elle nécessaire dans les 7 prochains jours ? » avec Spark MLlib.

Indicateurs : déficit hydrique, cumul de pluie sur 7 et 30 jours, anomalie de température, humidité du sol, nombre de parcelles en alerte par région.

## 5. Données personnelles et RGPD

Nom, téléphone et coordonnées GPS des exploitants. Mesures : pseudonymisation dans Silver, accès restreint par rôle, minimisation des données, droit à l'effacement propagé jusqu'à Gold, registre des traitements dans le catalogue.

## 6. Répartition des rôles et stack

- **A** : ingestion, lakehouse, qualité (Kafka, Debezium, Delta Lake, Great Expectations).
- **B** : analytics et ML (Spark SQL, MLlib, MLflow).
- **C** : orchestration, visualisation, gouvernance (Airflow, Superset, Grafana, catalogue).

Le tout tourne en Docker Compose en local.
