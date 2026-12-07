# Consignes de travail du projet

Ce fichier est la référence de l'équipe : il décrit comment on travaille et dans quel ordre. À lire en premier à chaque session.

## 1. Le projet en bref

**IrrigationFlow Maroc** : plateforme décisionnelle Big Data (cahier des charges EMSI « Processus Décisionnel BigData »). Données météo réelles du Maroc (Open-Meteo), architecture **Kappa** en médaillon (Bronze, Silver, Gold) sur Delta Lake. On prédit si une irrigation sera nécessaire dans les 7 prochains jours pour chaque parcelle.

Les exigences du CDC sont dans `docs/exigences_cdc.md`. Elles sont **non négociables** : on ne retire rien, on n'ajoute rien qui complique inutilement.

## 2. Priorités, dans cet ordre

1. **Conformité exacte au CDC** (checklist `docs/exigences_cdc.md`).
2. **Simplicité** : le moins de composants possible, la solution la plus directe qui marche.
3. **Compréhension** : le débutant de l'équipe doit pouvoir tout expliquer à l'oral.
4. **Originalité** : elle vient du cas métier marocain, des données réelles et du volet RGPD, pas de complications techniques.

## 3. Méthode de travail (règle des trois temps)

Pour **chaque étape** :
- **Avant** : expliquer en 5 lignes simples ce qu'on va faire et pourquoi (une image ou une analogie aide).
- **Pendant** : faire une petite chose à la fois, avec un code court, lisible, commenté en français simple.
- **Après** : montrer comment vérifier le résultat (une commande, une requête SQL), expliquer ce qu'on voit, puis remplir `JOURNAL.md`.

On ne passe à l'étape suivante que quand l'étape courante est vérifiée et comprise.

## 4. Règles de rédaction et de forme

- Ne mentionner dans le projet (code, commentaires, README, rapport, commits, messages de commit, fichiers de configuration, diapositives) **aucun nom d'outil d'assistance, aucun nom de modèle ou d'éditeur d'IA**. Pas de « généré par », pas de signature automatique, pas de ligne `Co-Authored-By` dans les commits.
- Les commits sont écrits au nom de l'équipe, en français, courts et clairs (ex. `ajout du producteur Kafka historique`).
- Documents et commentaires en français, noms de variables et de fonctions en anglais.
- Rédaction naturelle, comme un binôme d'étudiants : pas de formules pompeuses, pas d'emojis dans le code ni dans le rapport.
- Tout ce qui est écrit dans le projet doit être vrai et vérifié (chiffres, résultats, captures).

## 5. Stack imposée et légère

| Besoin | Choix | Notes |
|---|---|---|
| Journal d'événements | Kafka en mode KRaft | pas de Zookeeper |
| CDC | PostgreSQL + Debezium (Kafka Connect) | |
| Traitement | Spark (PySpark) avec Delta Lake | stockage sur volume local |
| Qualité | Great Expectations | bibliothèque dans les jobs Spark |
| ML | Spark MLlib | + MLflow pour le suivi |
| Orchestration | Airflow | exécuteur local |
| Restitution | Superset + Grafana | lisent une base PostgreSQL de service |
| Gouvernance | tables Spark commentées + `governance/*.md` | catalogue léger |

Contraintes :
- Tout doit tourner en **Docker Compose en local** sur un ordinateur portable normal. Prévoir des profils Compose pour démarrer les services par groupes (core, spark, airflow, bi) afin de limiter la mémoire.
- Pas de MinIO, pas de Hive Metastore, pas de composants non demandés.
- Les dashboards ne lisent pas Delta directement : un job d'export copie les tables Gold utiles dans PostgreSQL (couche de service).
- La démonstration ne doit **jamais** dépendre d'une API externe en direct : les données sont téléchargées une fois puis mises en cache dans `data/cache/` (non versionné), avec un petit échantillon dans `data/sample/`.

## 6. Données

- **Historique** : API d'archive Open-Meteo, 2015 à 2025, grille d'environ 60 points sur le Maroc. Variables : température 2 m, humidité relative, précipitations, vent 10 m, évapotranspiration ET0, humidité du sol. À vérifier d'abord sur UNE ville avant de passer à l'échelle.
- **Flux** : API de prévision et valeurs courantes, interrogée toutes les 15 minutes par un producteur Kafka.
- **Parcelles** : script de génération (identifiant, nom fictif d'exploitant, téléphone fictif, latitude, longitude, culture, surface) dans une table PostgreSQL ; chaque parcelle est rattachée au point de grille le plus proche.
- Respecter les limites d'usage de l'API (requêtes espacées, reprise possible, cache).
- Attribution à Open-Meteo (CC BY 4.0) dans le rapport et le dashboard.

## 7. Couches du médaillon

- **Bronze** : message tel que reçu, sans perte, avec `source` et `ingestion_ts`.
- **Silver** : dédupliqué, typé, valeurs hors plage rejetées ou marquées. Contrôles Great Expectations à l'entrée (plages physiques, nulls, doublons, cohérence des coordonnées). Téléphone et nom pseudonymisés.
- **Gold** : agrégats journaliers par point de grille et par parcelle, features ML, indicateurs (déficit hydrique, pluie cumulée 7 et 30 jours, anomalie de température), cube Spark SQL région x mois x indicateur.

## 8. Machine Learning

- Cible : « irrigation nécessaire dans les 7 prochains jours » (0 ou 1). Définition simple et expliquée : le cumul d'évapotranspiration des 7 prochains jours dépasse le cumul de pluie d'un seuil donné et l'humidité du sol est basse. Les seuils sont documentés dans le rapport.
- Features calculées uniquement à partir du **passé** (pas de fuite d'information du futur).
- Découpage **temporel** : entraînement sur les années anciennes, test sur les plus récentes.
- Un premier modèle simple (régression logistique), puis un second (forêt aléatoire) pour comparer. Métriques : AUC, F1, matrice de confusion. Tout est suivi dans MLflow.

## 9. Étapes (chacune se termine par une vérification et une entrée dans JOURNAL.md)

| N° | Étape | Terminé quand |
|---|---|---|
| 0 | Structure du dépôt (fournie) | `README.md` et dossiers en place, premier commit |
| 1 | Test de l'API pour UNE ville sur un mois | on affiche 5 lignes de données propres |
| 2 | `docker-compose` minimal : Kafka + PostgreSQL | un message envoyé puis relu dans Kafka |
| 3 | Téléchargement de la grille historique en cache + producteur de backfill vers `meteo.raw` | le topic contient des millions de messages (compter) |
| 4 | Producteur live toutes les 15 minutes vers le même topic | de nouveaux messages arrivent régulièrement |
| 5 | Table parcelles + Debezium vers `agri.parcelles` | une modification de parcelle apparaît dans Kafka |
| 6 | Job Spark Streaming vers Bronze (Delta) | requête SQL sur Bronze avec `source` et `ingestion_ts` |
| 7 | Great Expectations + Silver | rapport de qualité, lignes rejetées comptées |
| 8 | Gold : agrégats, features, cube Spark SQL | 3 requêtes métier qui répondent |
| 9 | ML MLlib + MLflow | modèle évalué, runs visibles dans MLflow |
| 10 | Export Gold vers PostgreSQL, dashboard Superset, monitoring Grafana | dashboards fonctionnels avec attribution Open-Meteo |
| 11 | DAG Airflow de bout en bout | un run complet passe au vert |
| 12 | Gouvernance et RGPD : catalogue, pseudonymisation, effacement jusqu'à Gold, rôles | `governance/` complété, démonstration d'un effacement |
| 13 | Démonstration du rejeu Kappa | changement de règle, rejeu, Silver et Gold recalculés |
| 14 | Rapport (15 à 20 pages), diapositives (10 à 15), fiche de contribution | livrables dans `reports/` et `docs/` |

## 10. Qualité du dépôt

- Un README à jour : prérequis, commandes de lancement, ordre de démarrage, problèmes fréquents.
- Chaque service documenté dans `infra/`.
- Aucun secret dans Git (utiliser `.env`).
- Tests de vérification simples (scripts ou requêtes) dans chaque dossier `src/`.
- Limites assumées et listées honnêtement dans le README et le rapport.
