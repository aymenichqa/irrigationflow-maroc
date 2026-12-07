# Glossaire : les notions en langage simple

| Notion | Comment je l'explique |
|---|---|
| Kafka | Un tapis roulant de messages : on pose des événements dessus et on peut les relire plus tard. |
| Topic | Un couloir du tapis roulant, dédié à un type de message (ex. météo). |
| Producteur / consommateur | Celui qui pose les messages / celui qui les lit. |
| CDC (Change Data Capture) | Une caméra sur une table : chaque ligne ajoutée, modifiée ou supprimée devient un message. |
| Debezium | L'outil qui fait le CDC et envoie les messages dans Kafka. |
| Spark | Un moteur qui répartit un gros calcul sur plusieurs « cuisiniers » en parallèle. |
| Structured Streaming | Spark qui traite les données au fil de l'eau au lieu d'attendre un gros fichier. |
| Parquet | Un format de fichier colonne par colonne, compact et rapide pour l'analyse. |
| Delta Lake | Parquet + un carnet de bord : écritures fiables, retour en arrière possible. |
| Lakehouse | Un lac de données avec la fiabilité d'une base de données. |
| Médaillon | Trois couches : Bronze (brut), Silver (propre), Gold (prêt pour le métier). |
| Lambda | Deux chemins (batch et temps réel) fusionnés à la fin. |
| Kappa | Un seul chemin pour tout ; on rejoue le journal pour recalculer. |
| Rejeu (reprocessing) | Relire Kafka depuis le début avec une nouvelle logique pour tout recalculer. |
| Great Expectations | Des règles de contrôle qualité (ex. « humidité entre 0 et 100 »). |
| Feature | Une variable calculée pour aider le modèle (ex. pluie cumulée sur 7 jours). |
| Classification | Prédire une catégorie (ex. « irriguer » ou « ne pas irriguer »). |
| Train / test | On entraîne sur le passé, on évalue sur une période que le modèle n'a jamais vue. |
| F1 / AUC | Des scores qui mesurent la qualité du modèle. |
| MLflow | Le cahier de laboratoire des essais de modèles. |
| Airflow / DAG | Le planning des tâches ; un DAG est la liste des étapes et leur ordre. |
| Évapotranspiration (ET0) | L'eau que le sol et les plantes perdent par évaporation : plus elle dépasse la pluie, plus la plante manque d'eau. |
| Pseudonymisation | Remplacer une donnée identifiante (nom, téléphone) par un code irréversible sans la clé. |
| RGPD | La réglementation européenne de protection des données personnelles. |
| Catalogue de métadonnées | Le dictionnaire des données : où elles sont, ce qu'elles signifient, qui y accède. |
