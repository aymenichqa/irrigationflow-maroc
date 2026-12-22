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

## Test à froid du 17 décembre 2026

Redémarrage complet depuis des conteneurs arrêtés, pour vérifier que le projet
repart de zéro et que tous les chiffres du rapport se retrouvent.

### Étape 1 : inventaire
- **Ce qu'on a fait** : relevé des images, versions, ports, mémoire et espace disque.
- **Ce qui m'a bloqué / comment on l'a réglé** : rien. Docker dispose de 8 cœurs et de 15,4 Gio ; la machine a 31,6 Go de RAM et 357 Go libres. Le projet consomme environ 6 Go au repos et 9 Go en pointe.
- **Résultat observé** : 8 images du projet déjà construites (Spark 3,2 Gio, Airflow 2,16 Gio, Superset 1,35 Gio, etc.), aucun conteneur en cours.

### Étape 2 : arrêt complet
- **Ce qu'on a fait** : vérification que tous les conteneurs du projet sont arrêtés et que les volumes sont intacts.
- **Résultat observé** : les 8 conteneurs en `Exited (255)`, `docker ps` vide. Les volumes `irrigationflow_*` sont conservés. Aucun volume supprimé.

### Étape 3 : redémarrage par groupes (chronométré)
- **Ce qu'on a fait** : démarrage socle, spark, cdc+ml, airflow puis bi, avec chronométrage.
- **Résultat observé** : socle 27 s, spark 3 s, cdc+ml 3 s, airflow 134 s, bi 50 s, total 217 s (3 min 37 s). Les conteneurs `mioevents-*` d'un autre projet tournaient sur 5432/8000/8090 sans conflit de port.

### Étape 4 : santé des services
- **Résultat observé** : Airflow 8080 = 200, Debezium 8084 = 200 (connecteur `parcelles-connector`), MLflow 5001 = 200, Superset 8088 = 200, Grafana 3001 = 200, PostgreSQL `accepting connections`, Kafka 3 partitions sur `meteo.raw`.

### Étape 5 : vérification des données
- **Ce qu'on a fait** : ajout de `src/lakehouse/verification.py` qui compte les lignes de chaque couche Delta et de chaque table de service.
- **Résultat observé** : Kafka `meteo.raw` = 1 435 320 + 1 531 008 + 2 392 200 = 5 358 528 messages. Bronze météo 5 358 528, Silver 5 352 929, rejets 5 599, Silver parcelles 180, Gold journalier 223 272, indicateurs 668 640, features 668 640, cube 780, alertes 28, métriques 2. Service : mêmes volumes, `kpi_region` 9, `parcelles_alertees` 28. Écart relevé : `bronze.parcelles` et le topic `agri.parcelles` sont à 184 événements (180 + modification + effacement/rejeu), le rapport indiquait 181 : corrigé.

### Étape 6 : pipeline Airflow
- **Ce qu'on a fait** : `docker exec irrigationflow-airflow airflow dags test irrigationflow_pipeline 2025-12-01`.
- **Résultat observé** : les 8 tâches passent en `success` : `verifier_spark`, `bronze_meteo`, `bronze_parcelles`, `silver_qualite`, `gold_indicateurs`, `ml_mlflow`, `export_postgres`, `verifier_rapport_qualite`. Durée mesurée : de 19:16:16 à 19:38:10, soit 21 min 54 s.

### Étape 7 et 8 : dashboards et MLflow
- **Ce qu'on a fait** : contrôle par API que Superset contient 6 graphiques (dont le nouveau bloc d'attribution Open-Meteo), que le dashboard 1 est publié, et lecture des runs MLflow.
- **Résultat observé** : Superset 6 graphiques, dashboard publié ; MLflow 10 runs dans l'expérience `irrigationflow` après le re-run du DAG (5 paires : 2 de l'ancien passage à 36 points, 3 du jeu final à 56 points), dont le dernier couple qui correspond à `reports/ml_metrics.json` : régression logistique AUC 0,9187 / F1 0,8488, forêt aléatoire AUC 0,9463 / F1 0,8862. L'inspection visuelle des écrans reste à faire par l'utilisateur.

### Étape 9 : effacement RGPD
- **Ce qu'on a fait** : suppression de la parcelle 42 (`effacement_parcelle.py --id 42`), puis Bronze, Silver, Gold et export ; vérification ; réinsertion de la parcelle et nouveau pipeline.
- **Résultat observé** : après suppression, Silver parcelles 179, `gold.features_ml` 664 660, `service.indicateurs_parcelles` 664 660, alertes 28, et `--verifier` renvoie source=0, service=0, alertes=0. Durée de la suppression et de sa propagation : 19:40:03 à 19:51:22, soit 11 min 19 s. Après réinsertion et pipeline : Bronze parcelles 187 événements, Silver 180, Gold 223 272 / 668 640 / 780 / 28, service 668 640, source 180 ; `--verifier` renvoie source=1, service=3980, alertes=0 et indique que la parcelle est présente (état normal).
- **Ce qui m'a bloqué / comment on l'a réglé** : le runner de commandes a redémarré pendant la restauration, après Silver et avant Gold. Gold, l'export et les vérifications ont été relancés seuls. Le message de `--verifier` disait « effacement pas encore propagé » alors que la parcelle était simplement revenue : message corrigé en « parcelle présente (état normal avant effacement) ».

### Étape 10 : rejeu Kappa
- **Ce qu'on a fait** : changement temporaire du seuil `SEUIL_DEFICIT_MM` dans `src/lakehouse/gold.py` (25 -> 40 mm), relance de Gold et de l'export, relevé des chiffres, remise du seuil à 25 mm, nouvelle relance de Gold et de l'export.
- **Résultat observé** : avec 40 mm, Gold produits 223 272 lignes journalières, 668 640 features, 780 lignes de cube et 0 alerte ; `service.alertes` tombe à 0. Durée : 20:10:07 à 20:15:35, soit 5 min 28 s. Après retour à 25 mm : 28 parcelles en alerte, `service.alertes` à 28 ; durée 20:16:04 à 20:21:14, soit 5 min 10 s. Aucun appel à Open-Meteo : le cache et Bronze suffisent. Le fichier `gold.py` est revenu à 25.0 (diff vide).
- **Ce qui m'a bloqué / comment on l'a réglé** : rien.

### Corrections faites pendant la phase de finalisation
- `README.md` : ports 8084/5001/3001, 56 points, commande de vérification réelle, section « Démarrage rapide », section « Problèmes fréquents ». 
- `reports/rapport.md` : tableau vide supprimé, 56 points précisés, métriques forêt alignées sur `ml_metrics.json` (0,9218 et 0,8867), nombre d'événements parcelles 184, schéma d'architecture ajouté.
- `reports/schema_architecture.png` : schéma graphique généré depuis la description de `docs/architecture.md`.
- `governance/README.md` : brouillon remplacé par un sommaire.
- `dashboards/superset/provision.py` : bloc texte d'attribution Open-Meteo ajouté au dashboard.
- `src/serving/effacement_parcelle.py` : message de vérification clarifié, docstring corrigée.
- `src/lakehouse/verification.py` : nouveau script de contrôle des volumes.

### Corrections du dashboard Superset (21 décembre 2026)
- **Ce qu'on a fait** : vérification visuelle du dashboard Superset dans le navigateur après le démarrage manuel des services.
- **Échec constaté** : le dashboard affichait « There is no chart definition associated with this component », puis des blocs vides, puis « Unexpected error ». Causes : les graphiques n'étaient pas rattachés au dashboard (`dashboard_slices` vide), aucun contexte de requête n'était enregistré pour les graphiques, le type `markdown` n'est pas enregistré dans Superset 4.1, et le type `handlebars` est bloqué par la politique CSP de la page.
- **Ce qui a été corrigé dans `dashboards/superset/provision.py`** : envoi de `json_metadata.positions` pour rattacher les graphiques ; enregistrement de `query_context` et de `viz_type` pour chaque graphique ; graphique « Alertes par region » transformé en tableau des 9 régions (les 6 régions sans alerte restent visibles avec 0) ; attribution Open-Meteo affichée par un tableau issu du dataset virtuel `source_donnees`.
- **Résultat observé** : script relancé sans erreur ; 6 graphiques rattachés ; données vérifiées par l'API (28 alertes, 9 régions, 6 cultures, 2 modèles, ligne source). Contrôle visuel dans le navigateur : plus d'erreur, 28 affiché, tableau des régions complet, ligne Open-Meteo visible.
- **Précision sur les données** : les alertes portent sur le dernier jour complet chargé, le 23 novembre 2025 (archive Open-Meteo 2015-2025). Le flux live n'étant pas lancé, aucune alerte n'est calculée pour décembre 2026.

### Rejeu Kappa depuis Kafka et cube analytique (21 décembre 2026)
- **Ce qu'on a fait** : rejeu complet depuis Kafka après changement de logique, dans un lakehouse séparé `lakehouse/replay` (variable `LAKEHOUSE_PATH`), et ajout d'un tableau du cube dans Superset et d'un panneau de fraîcheur dans Grafana.
- **Échec constaté** : la rétention Kafka de 7 jours avait supprimé l'historique du 7 décembre. `meteo.raw` était vide (début = fin = 5 358 528) et `agri.parcelles` ne gardait que 3 événements sur 187. Le rejeu depuis Kafka était donc impossible sans réinjection. De plus, le connecteur Debezium recréé a réutilisé ses anciens offsets et sauté le snapshot ; il a fallu forcer `snapshot.mode=always` une fois, puis remettre la configuration normale.
- **Ce qu'on a fait pour rejouer** : backfill relancé depuis le cache local Open-Meteo (3 producteurs en parallèle) : 5 358 528 messages en 214 s ; snapshot Debezium : 180 parcelles exportées (topic `agri.parcelles` : offsets 184 à 367) ; puis Bronze (5 358 528 lignes météo, 183 événements parcelles, environ 3 min 25 s), Silver (5 352 929 valides, 5 599 rejets, Great Expectations OK, 180 parcelles), Gold avec `SEUIL_DEFICIT_MM = 40 mm` (223 272 lignes journalières, 668 640 features, 780 lignes de cube, 0 alerte, 5 min 03 s), export vers `service` (0 alerte, 2 min 08 s). La table `metriques_modele` a été copiée du Gold principal car le ML n'a pas été relancé. Ensuite seuil remis à 25 mm et export du lakehouse principal : 28 alertes restaurées (2 min 31 s).
- **Résultat observé** : `service.alertes` = 0 pendant le rejeu, puis 28 après restauration ; `service.meteo_journalier` 223 272, `service.indicateurs_parcelles` 668 640, `service.cube_region_mois` 780, `kpi_region` 9. Aucun appel à Open-Meteo pendant le rejeu.
- **Ce qui a été ajouté aux dashboards** : `dashboards/superset/provision.py` crée le dataset virtuel `cube_region` et le 7e graphique « Cube analytique par region » (10 lignes, dont « Toutes regions ») ; erreur PostgreSQL `round(double precision, integer)` corrigée par un cast `::numeric`. `dashboards/grafana/dashboards/irrigationflow.json` ajoute un 9e panneau « Dernière date météo chargée » (2025-11-30).
- **Vérifications** : Superset contient 7 graphiques et `position_json` référence les 7 `chartId` ; la requête du cube et celle du panneau Grafana répondent avec le rôle `lecteur_bi`. L'affichage visuel du nouveau bloc cube et du panneau Grafana n'a pas été contrôlé dans le navigateur.
- **Limite** : le temps de Silver n'est pas fiable ce jour-là, une coupure de l'outil ayant suspendu le job ; le dossier `lakehouse/replay` est ignoré par Git et peut être supprimé après la démonstration.
