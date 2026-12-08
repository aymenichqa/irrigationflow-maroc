# Journal de bord

Un court bloc à remplir à la fin de chaque étape. Il nous servira de base pour le rapport.

## Modèle

### Étape N : titre
- **Ce qu'on a fait** :
- **Pourquoi** :
- **Ce que j'ai compris** (avec mes mots) :
- **Ce qui m'a bloqué / comment on l'a réglé** :
- **Commande ou requête pour le vérifier** :

---

## Jour 1

### Étape 1 : test de l'API Open-Meteo sur une ville, un mois

- **Ce qu'on a fait** : script `src/ingestion/open_meteo_casablanca.py` qui interroge l'API d'archive Open-Meteo pour Casablanca du 2025-11-01 au 2025-11-30, récupère les six variables prévues (température 2 m, humidité relative, précipitations, vent 10 m, ET0, humidité du sol), met la réponse en cache dans `data/cache/` et affiche les 5 premières lignes.
- **Pourquoi** : avant de télécharger 60 points de grille sur 10 ans, on vérifie sur un seul cas que l'API répond, que les noms de variables existent bien et que les valeurs sont cohérentes. Le cache évite aussi de dépendre d'Internet pendant la démonstration.
- **Ce que j'ai compris** (avec mes mots) : l'API renvoie une série horaire par variable ; je la convertis en tableau pour vérifier les colonnes et les valeurs. Le cache me protège d'une coupure réseau le jour de la soutenance.
- **Ce qui m'a bloqué / comment on l'a réglé** : rien pour l'instant. L'API renvoie une liste de valeurs par variable, d'où la conversion en tableau avec pandas.
- **Commande ou requête pour le vérifier** : `py -3 src/ingestion/open_meteo_casablanca.py` (ou `python src/ingestion/open_meteo_casablanca.py`). On doit voir 720 heures x 7 colonnes, 0 valeur manquante, et 5 lignes horaires du 1er novembre 2025. Au deuxième lancement, le script affiche `Lecture du cache` : il ne rappelle pas l'API.
- **Résultat observé** : 720 heures, 0 valeur manquante, températures autour de 18 °C la nuit, pluie à 0 mm, ET0 à 0 mm la nuit, humidité du sol à 0,091. Fichier de cache : `data/cache/casablanca_2025-11-01_2025-11-30.json`.

### Étape 2 : docker-compose minimal, Kafka + PostgreSQL

- **Ce qu'on a fait** : `infra/docker-compose.yml` avec deux services rangés dans le profil `core` : Kafka 3.9.0 en mode KRaft (sans Zookeeper) et PostgreSQL 16. Volumes nommés pour conserver les données, `healthcheck` sur les deux. `.env` créé à partir de `.env.example`. Script `src/ingestion/test_kafka.py` qui crée le topic `meteo.raw`, y envoie une mesure d'exemple, puis la relit depuis le début du topic.
- **Pourquoi** : Kafka est le tuyau par lequel passeront toutes les mesures météo et les changements de parcelles ; PostgreSQL gardera les parcelles puis servira les dashboards. Avant d'y déverser des millions de messages (étape 3), on prouve sur un seul message que l'écriture et la relecture fonctionnent.
- **Ce que j'ai compris** (avec mes mots) : Kafka range les messages dans un journal ordonné par partition et PostgreSQL garde les données relationnelles ; un producteur écrit, un consommateur relit à partir d'un offset.
- **Ce qui m'a bloqué / comment on l'a réglé** : trois points. 1) Kafka refusait de démarrer avec `advertised.listeners cannot use the nonroutable meta-address 0.0.0.0` : le canal `CONTROLLER` était déclaré dans les canaux d'écoute sans être annoncé, il gardait donc `0.0.0.0`. Réglé en annonçant aussi `CONTROLLER://kafka:9093`. 2) Le port 5432 est déjà occupé par un PostgreSQL installé sur le PC : PostgreSQL est exposé sur 5433. 3) Compose ne lit pas le `.env` de la racine quand le fichier compose est dans `infra/` : on ajoute `--env-file .env` à toutes les commandes.
- **Commande ou requête pour la vérifier** :
  `docker compose --env-file .env -f infra/docker-compose.yml up -d` puis `py -3 src/ingestion/test_kafka.py`.
  Les deux conteneurs doivent être `healthy`, et le script doit afficher `Message envoye`, `Message relu` puis `OK`.
- **Résultat observé** : les deux conteneurs sont passés `healthy` en une trentaine de secondes. `SHOW wal_level;` répond `logical` (nécessaire pour Debezium à l'étape 5). Le script a créé le topic `meteo.raw`, envoyé le message en partition 0 offset 1 et l'a relu à l'identique. `kafka-get-offsets` confirme `meteo.raw:0:2` après deux essais.

### Étape 3 : grille historique en cache et backfill vers Kafka

- **Ce qu'on a fait** : `src/ingestion/grille_maroc.py` construit une grille de 60 points (10 latitudes x 6 longitudes), rattache chaque point à la région la plus proche et télécharge 2015-2025 en cache. `src/ingestion/backfill_meteo.py` relit ce cache et publie un message par point et par heure dans `meteo.raw` (3 partitions, clé = point, compression gzip).
- **Pourquoi** : le cache évite de dépendre d'Open-Meteo pendant la démonstration, et le backfill remplit Kafka avec l'historique que Spark rejouera comme un flux.
- **Ce que j'ai compris** (avec mes mots) : un point de grille est une série horaire ; 56 points sur 95 688 heures donnent 5,36 millions de messages. Trois producteurs en parallèle accélèrent l'envoi, et la clé `point_id` garde l'ordre des messages d'un même point.
- **Ce qui m'a bloqué / comment on l'a réglé** : Open-Meteo limite l'usage gratuit à 600 appels pondérés par minute, 5 000 par heure et 10 000 par jour. Un point de 11 ans sur 6 variables coûte environ 171 appels. La grille complète dépasse le quota quotidien : 36 points ont été téléchargés le premier jour, soit 3 444 768 messages, puis les 20 points restants le lendemain, pour un total de 56 points et 5 358 528 messages. Le script reprend les points manquants sans retélécharger les autres.
- **Commande ou requête pour le vérifier** : `py -3 src/ingestion/grille_maroc.py`, puis `py -3 src/ingestion/backfill_meteo.py --reset-topic`. Pour compter : `docker exec irrigationflow-kafka bash -c "cd /opt/kafka/bin && ./kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic meteo.raw"`.
- **Résultat observé** : 95 688 heures par point, 56 points en cache, 5 358 528 messages répartis sur les trois partitions. Les trois producteurs parallèles ont envoyé environ 4 000 messages par seconde chacun.

### Étape 4 : producteur temps réel toutes les 15 minutes

- **Ce qu'on a fait** : `src/ingestion/live_meteo.py` interroge l'API de prévision pour chaque point et publie les valeurs courantes dans le même topic avec `source = live`, puis attend 15 minutes. L'option `--once` fait un seul tour.
- **Pourquoi** : c'est la partie temps réel du Kappa. Le flux live prend la suite du backfill sans changer le code de traitement.
- **Ce que j'ai compris** (avec mes mots) : le live réutilise le même topic et le même schéma ; seule la valeur de `source` change, donc rien n'est à modifier en aval.
- **Ce qui m'a bloqué / comment on l'a réglé** : les six variables ne sont pas toutes disponibles dans `current` selon les modèles ; le script lit les valeurs courantes et tolère l'échec d'un point sans arrêter la boucle.
- **Commande ou requête pour le vérifier** : `py -3 src/ingestion/live_meteo.py --once`, puis compter les messages du topic avant et après.
- **Résultat observé** : un tour publie un message par point disponible avec la source `live` ; le compteur du topic augmente.

### Étape 5 : table parcelles et CDC Debezium

- **Ce qu'on a fait** : `src/ingestion/parcelles.py` crée la table `parcelles` (nom, téléphone, GPS, culture, surface, point de grille) et insère 180 parcelles fictives. `src/ingestion/install_debezium.py` déclare le connecteur PostgreSQL et renomme le topic en `agri.parcelles`.
- **Pourquoi** : les parcelles sont la deuxième source, en CDC. Chaque changement doit devenir un événement Kafka pour que le lakehouse reste à jour.
- **Ce que j'ai compris** (avec mes mots) : Debezium lit le journal de transactions de PostgreSQL au lieu d'interroger la table à intervalles ; chaque insertion, modification ou suppression devient un événement.
- **Ce qui m'a bloqué / comment on l'a réglé** : le port 8083 était déjà occupé sur la machine, Debezium est exposé sur 8084. `REPLICA IDENTITY FULL` est nécessaire pour que les suppressions transmettent l'ancienne ligne. Le topic par défaut `agri.public.parcelles` est renommé par un `RegexRouter`.
- **Commande ou requête pour le vérifier** : `py -3 src/ingestion/parcelles.py --reset`, `py -3 src/ingestion/install_debezium.py`, puis `py -3 src/ingestion/parcelles.py --modifier` et compter le topic.
- **Résultat observé** : connecteur `RUNNING`, 180 messages lors du snapshot, 181 après la modification d'une culture.

### Étape 6 : Spark Streaming vers Bronze

- **Ce qu'on a fait** : `src/lakehouse/bronze_stream.py` lit `meteo.raw` et `agri.parcelles` depuis le début, parse le JSON et écrit deux tables Delta dans `lakehouse/bronze/`, avec checkpoint. Chaque ligne garde le message brut, la source, la partition, l'offset et l'horodatage d'ingestion.
- **Pourquoi** : Bronze est la mémoire du projet : rien n'est perdu, on peut recalculer les couches suivantes sans redemander les données.
- **Ce que j'ai compris** (avec mes mots) : Bronze conserve le message brut et les métadonnées d'ingestion ; même si le format évolue, je peux recalculer les couches suivantes sans revenir à la source.
- **Ce qui m'a bloqué / comment on l'a réglé** : l'image Spark ne contenait pas le connecteur Kafka de Structured Streaming ; il a été ajouté à l'image avec les jars Delta, PostgreSQL et les bibliothèques Python. `maxOffsetsPerTrigger` limite le volume de chaque micro-lot.
- **Commande ou requête pour le vérifier** : `bash infra/spark/run.sh src/lakehouse/bronze_stream.py --reset`.
- **Résultat observé** : 5 358 528 lignes météo et 181 événements parcelles écrits dans Delta.

### Étape 7 : Great Expectations et couche Silver

- **Ce qu'on a fait** : `src/lakehouse/silver.py` supprime les doublons, vérifie les plages physiques, rejette les lignes invalides avec leur motif, pseudonymise les parcelles (SHA-256 salé) et exécute Great Expectations sur un échantillon de 200 000 lignes. Le rapport est écrit dans `reports/quality/silver_meteo.json`.
- **Pourquoi** : Silver est la couche de confiance : si une mesure est fausse, tous les indicateurs et le modèle le seront aussi. Les rejets doivent être comptés, pas cachés.
- **Ce que j'ai compris** (avec mes mots) : Silver sépare les lignes fiables des lignes douteuses ; une ligne rejetée garde son motif, ce qui permet de corriger la règle puis de rejouer.
- **Ce qui m'a bloqué / comment on l'a réglé** : Great Expectations 1.x a une nouvelle API (contexte éphémère, batch défini sur un DataFrame pandas). Les règles GX s'appliquent aux lignes valides ; les rejets sont un résultat normal du nettoyage, pas un échec du contrôle.
- **Commande ou requête pour le vérifier** : `bash infra/spark/run.sh src/lakehouse/silver.py`, puis lire `reports/quality/silver_meteo.json`.
- **Résultat observé** : 5 358 528 lignes lues, 0 doublon, 5 352 929 lignes valides, 5 599 rejets, règles Great Expectations OK, 180 parcelles actives pseudonymisées.

### Étape 8 : Gold, agrégats, features et cube

- **Ce qu'on a fait** : `src/lakehouse/gold.py` calcule les moyennes journalières par point, les cumuls de pluie 7 et 30 jours, l'ET0 sur 7 jours, le déficit hydrique, l'anomalie de température, la cible « irrigation nécessaire », les features ML, le cube région x mois x indicateur et les alertes du dernier jour complet.
- **Pourquoi** : c'est la couche métier : les dashboards et le modèle ne doivent pas recalculer ces indicateurs à chaque requête.
- **Ce que j'ai compris** (avec mes mots) : Gold ne stocke pas des données brutes mais des réponses prêtes aux questions métier : pluie sur 7 et 30 jours, ET0, déficit hydrique, parcelles à irriguer. Le cube évite de recalculer ces sommes à chaque graphique.
- **Ce qui m'a bloqué / comment on l'a réglé** : la jointure parcelles/points faisait apparaître deux colonnes `region` ; la région du point a été retirée avant la jointure. Les 7 derniers jours n'ont pas de futur complet : ils sont exclus des features pour ne pas fabriquer de fausses étiquettes.
- **Commande ou requête pour le vérifier** : `bash infra/spark/run.sh src/lakehouse/gold.py`, puis `bash infra/spark/run.sh src/analytics/run_queries.py`.
- **Résultat observé** : 223 272 lignes journalières, 668 640 lignes de features, 780 lignes de cube, 28 parcelles en alerte au 2025-11-23.

### Étape 9 : modèle MLlib et suivi MLflow
- **Ce qu'on a fait** : `src/ml/train.py` construit les features à partir de `gold.features_ml`, entraîne une régression logistique et une forêt aléatoire avec Spark MLlib, évalue sur les années 2024 et suivantes, puis enregistre paramètres, métriques et modèle dans MLflow.
- **Pourquoi** : la cible est « irrigation nécessaire dans les 7 prochains jours ». Le découpage temporel évite de tester sur des données vues à l'entraînement et les features n'utilisent que le passé.
- **Ce que j'ai compris** (avec mes mots) : le modèle ne remplace pas l'agronome ; il classe les parcelles pour prioriser les tournées. L'AUC mesure la capacité à séparer les parcelles à irriguer des autres, le F1 équilibre précision et rappel.
- **Ce qui m'a bloqué / comment on l'a réglé** : MLflow 3 refuse les requêtes dont l'en-tête `Host` n'est pas déclaré ; le serveur est lancé avec `--allowed-hosts`. Les imports de `common` demandent `sys.path.insert(0, "/projet/src/lakehouse")` car le job tourne dans le conteneur Spark.
- **Commande ou requête pour le vérifier** : `bash infra/spark/run.sh src/ml/train.py`, puis ouvrir `http://localhost:5001`.
- **Résultat observé** : régression logistique AUC 0,9187 et F1 0,8488 ; forêt aléatoire AUC 0,9463 et F1 0,8862 sur 116 424 lignes de test. Deux runs visibles dans MLflow, métriques écrites dans `reports/ml_metrics.json`.

### Étape 10 : export PostgreSQL, Superset, Grafana
- **Ce qu'on a fait** : `src/serving/export_gold.py` recrée les tables `service.*`, exporte les cinq tables Gold par JDBC, crée les vues `kpi_region` et `parcelles_alertees`, puis donne les droits de lecture au rôle `lecteur_bi`. `dashboards/superset/provision.py` crée la connexion, les jeux de données, cinq graphiques et le dashboard. Grafana charge son dashboard par provisioning.
- **Pourquoi** : les outils de BI ne lisent pas Delta directement ; une couche de service en PostgreSQL les isole du lac et permet de restreindre les droits à la lecture.
- **Ce que j'ai compris** (avec mes mots) : l'export est la frontière entre le lakehouse et la restitution. Superset répond aux questions métier, Grafana surveille la fraîcheur et la qualité des données.
- **Ce qui m'a bloqué / comment on l'a réglé** : l'image officielle Superset ne contient pas de pilote PostgreSQL ; un Dockerfile ajoute `psycopg2-binary`. L'API 4.x attend `datasource_id` et `datasource_type` et non une chaîne `datasource`. La vue `parcelles_alertees` référençait une colonne absente (`nb_alertes_region`) ; elle est maintenant calculée depuis `kpi_region`.
- **Commande ou requête pour le vérifier** : `bash infra/spark/run.sh src/serving/export_gold.py`, `py -3 dashboards/superset/provision.py`, puis `http://localhost:8088/superset/dashboard/1/` et `http://localhost:3001`.
- **Résultat observé** : 223 272 lignes météo, 668 640 indicateurs, 28 alertes, 780 lignes de cube et 2 lignes de métriques dans `service`. Dashboard Superset créé avec cinq graphiques, dashboard Grafana visible, source Open-Meteo citée.

### Étape 11 : DAG Airflow de bout en bout
- **Ce qu'on a fait** : `src/orchestration/dags/irrigationflow_dag.py` enchaîne la vérification du conteneur Spark, Bronze météo et parcelles, Silver, Gold, l'entraînement ML et l'export, puis vérifie la présence du rapport de qualité. L'image Airflow est construite dans `infra/airflow/`.
- **Pourquoi** : un run unique et reproductible remplace une suite de commandes manuelles et donne l'historique des exécutions.
- **Ce que j'ai compris** (avec mes mots) : Airflow ne calcule rien ; il déclenche les jobs dans le bon ordre et s'arrête si une étape échoue. Le socket Docker monté lui permet de piloter le conteneur Spark.
- **Ce qui m'a bloqué / comment on l'a réglé** : la clé Fernet du compose n'était pas une clé de 32 octets encodée en base64, le conteneur refusait de démarrer. Une clé de développement valide a été générée et remplacée.
- **Commande ou requête pour le vérifier** : `docker exec irrigationflow-airflow airflow dags test irrigationflow_pipeline 2025-12-01`.
- **Résultat observé** : les tâches du DAG passent au vert dans l'ordre et le run se termine sans échec.

### Étape 12 : gouvernance, pseudonymisation et effacement
- **Ce qu'on a fait** : `governance/catalogue.md` décrit chaque table et son propriétaire, `governance/rgpd.md` la base légale, la minimisation et la durée de conservation. Silver remplace le nom et le téléphone par des empreintes SHA-256 salées. `src/serving/creer_roles.py` crée `lecteur_bi`. `src/serving/effacement_parcelle.py` supprime une parcelle et permet de vérifier la propagation.
- **Pourquoi** : le projet manipule des données d'exploitants ; il faut pouvoir répondre à une demande d'effacement sans réécrire tout le lac.
- **Ce que j'ai compris** (avec mes mots) : la suppression part de PostgreSQL, Debezium la publie, Bronze garde l'événement comme trace, Silver écarte la parcelle et Gold la retire des indicateurs. L'effacement se propage par le même chemin que les données.
- **Ce qui m'a bloqué / comment on l'a réglé** : Bronze doit avoir consommé l'événement de suppression avant de relancer Silver, sinon la parcelle reste visible. L'ordre est : suppression, Bronze, Silver, Gold, export.
- **Commande ou requête pour le vérifier** : `py -3 src/serving/effacement_parcelle.py --id 42`, puis le pipeline, puis `py -3 src/serving/effacement_parcelle.py --verifier --id 42`.
- **Résultat observé** : parcelle 42 supprimée de la source, 179 parcelles actives dans Silver, 664 660 lignes de features, absence confirmée dans `service` et dans les alertes. La parcelle a ensuite été réinsérée pour conserver un jeu de démonstration à 180 parcelles.

### Étape 13 : rejeu Kappa
- **Ce qu'on a fait** : après chaque changement de règle ou correction, Silver et Gold sont relancés depuis Bronze sans aucun appel à Open-Meteo. Le rejeu complet a aussi servi à propager l'effacement.
- **Pourquoi** : c'est la promesse de Kappa : un seul chemin de code, un journal conservé, et la possibilité de recalculer le passé avec les règles d'aujourd'hui.
- **Ce que j'ai compris** (avec mes mots) : le rejeu ne dépend ni de l'API ni du cache ; il lit les messages déjà stockés dans Bronze. Le prix à payer est le temps de recalcul, pas le téléchargement.
- **Ce qui m'a bloqué / comment on l'a réglé** : Bronze en streaming reprend à son point de reprise ; il faut donc relancer Bronze avant Silver pour intégrer les derniers événements, notamment les suppressions.
- **Commande ou requête pour le vérifier** : `bash infra/spark/run.sh src/lakehouse/silver.py` puis `bash infra/spark/run.sh src/lakehouse/gold.py`.
- **Résultat observé** : Silver relit 5 358 528 lignes, Gold reproduit 223 272 lignes journalières et 780 lignes de cube sans aucune requête réseau.

### Étape 14 : rapport, diapositives et contributions
- **Ce qu'on a fait** : `reports/rapport.md` couvre la problématique, l'architecture, les résultats mesurés, la gouvernance et les limites ; `reports/diapositives.md` fournit le support de soutenance ; `docs/contributions.md` répartit le travail.
- **Pourquoi** : les livrables doivent permettre à un lecteur de rejouer le projet et de vérifier chaque chiffre annoncé.
- **Ce que j'ai compris** (avec mes mots) : un rapport utile ne dit pas seulement ce qui marche, il dit aussi ce qui a été mesuré, comment, et ce qui reste fragile.
- **Ce qui m'a bloqué / comment on l'a réglé** : les premiers chiffres du rapport venaient d'un passage sur 36 points ; ils ont été remplacés par les mesures du passage complet sur 56 points.
- **Commande ou requête pour le vérifier** : ouvrir `reports/rapport.md`, `reports/diapositives.md` et `reports/ml_metrics.json`.
- **Résultat observé** : rapport et diapositives à jour avec les volumes finaux, les métriques ML réelles et les limites assumées.
