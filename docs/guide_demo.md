# Guide de démonstration — IrrigationFlow Maroc

Ce guide sert à deux choses : redémarrer le projet de zéro, et tenir la
démonstration orale en 5 à 7 minutes. Les temps indiqués viennent d'un test à
froid complet fait sur le PC de l'équipe : Docker Desktop lancé, images déjà
construites, aucun conteneur démarré au départ.

## 1. Démarrer le projet de zéro

### Prérequis

- Docker Desktop lancé, avec au moins 8 Go de mémoire alloués (15 Gio sur le PC
  du test ; la chaîne complète consomme environ 6 Go au repos et 9 Go en pointe).
- Python 3.10 ou plus, avec `pip`.
- Ports libres : 9092, 5433, 8080, 8084, 5001, 8088, 3001.
- Fermer les gros programmes (navigateur avec beaucoup d'onglets, jeux, machines
  virtuelles) pendant les calculs Spark.

### Première installation (une seule fois par machine)

```bash
cp .env.example .env
pip install -r requirements.txt
```

Les images Spark, Airflow et Superset du projet se construisent une fois :

```bash
docker compose --env-file .env -f infra/docker-compose.yml --profile spark build spark
docker compose --env-file .env -f infra/docker-compose.yml --profile airflow build airflow
docker compose --env-file .env -f infra/docker-compose.yml --profile bi build superset
```

Cette construction prend plusieurs minutes et n'a pas été rechronométrée pendant
le test à froid (les images étaient déjà là). Les autres images viennent des
registres publics.

### Démarrer les services, groupe par groupe

À lancer depuis la racine du projet, dans Git Bash :

```bash
# 1. Socle : Kafka + PostgreSQL
docker compose --env-file .env -f infra/docker-compose.yml up -d --wait

# 2. Spark
docker compose --env-file .env -f infra/docker-compose.yml --profile spark up -d --wait spark

# 3. Debezium + MLflow
docker compose --env-file .env -f infra/docker-compose.yml --profile cdc --profile ml up -d debezium mlflow

# 4. Airflow
docker compose --env-file .env -f infra/docker-compose.yml --profile airflow up -d airflow

# 5. Superset + Grafana
docker compose --env-file .env -f infra/docker-compose.yml --profile bi up -d
```

| Groupe | Services | Temps mesuré | Comment savoir que c'est prêt |
|---|---|---|---|
| socle | Kafka, PostgreSQL | 27 s | les deux conteneurs `healthy` |
| spark | Spark | 3 s | conteneur `Up` |
| cdc + ml | Debezium, MLflow | 3 s | `http://localhost:8084/connectors` et `http://localhost:5001/health` répondent |
| airflow | Airflow | 134 s | `http://localhost:8080/health` répond 200 |
| bi | Superset, Grafana | 50 s | `http://localhost:8088/health` et `http://localhost:3001/api/health` répondent 200 |
| **Total** | 8 services | **217 s, soit 3 min 37 s** | |

Airflow est le plus lent : il démarre sa base interne et son serveur web. Le
jour de la soutenance, il faut donc lancer les services avant de commencer.

Vérification rapide :

```bash
docker ps --format 'table {{.Names}}\t{{.Status}}'
```

Les huit conteneurs `irrigationflow-*` doivent apparaître : kafka, postgres,
spark, debezium, mlflow, airflow, superset, grafana.

### Vérifier que les données sont là

```bash
# Nombre de messages météo dans Kafka (3 partitions)
docker exec irrigationflow-kafka bash -c "cd /opt/kafka/bin && ./kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic meteo.raw"

# Nombre de messages parcelles (CDC)
docker exec irrigationflow-kafka bash -c "cd /opt/kafka/bin && ./kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic agri.parcelles"

# Lignes de chaque couche (Delta et PostgreSQL), environ 40 s
bash infra/spark/run.sh src/lakehouse/verification.py
```

### Relancer le pipeline complet

Deux façons, au choix.

Par Airflow (un seul run, huit tâches dans l'ordre) :

```bash
docker exec irrigationflow-airflow airflow dags test irrigationflow_pipeline 2025-12-01
```

Mesuré pendant le test à froid : 21 min 54 s du premier au dernier succès, dont
environ 5 min pour Bronze, 4 min pour Silver, 4 min pour Gold, 4 min pour le ML
et 2 min pour l'export. C'est long : pour la démonstration, on montre le run
déjà terminé dans l'interface, on ne le relance pas devant le jury.

À la main (mêmes jobs, mêmes durées) :

```bash
bash infra/spark/run.sh src/lakehouse/bronze_stream.py
bash infra/spark/run.sh src/lakehouse/silver.py
bash infra/spark/run.sh src/lakehouse/gold.py
bash infra/spark/run.sh src/ml/train.py
bash infra/spark/run.sh src/serving/export_gold.py
```

### Si on repart d'un lac vraiment vide

Les commandes sont dans la section « Chaîne complète, étape par étape » du
README, dans l'ordre : grille météo, backfill Kafka, parcelles, Debezium,
Bronze, Silver, Gold, ML, export, rôles, provisioning Superset. Deux points à
connaître :

- le téléchargement de la grille est limité par le quota gratuit d'Open-Meteo
  (56 points sur 60 lors du projet) et le cache dans `data/cache/grille/` évite
  de recommencer ;
- cette reconstruction complète n'a pas été rejouée pendant le test à froid :
  le cache et les volumes contenaient déjà les données. Seuls les services, le
  DAG, l'effacement RGPD et le rejeu Kappa ont été rejoués.

## 2. La démonstration en 5 à 7 minutes

### Avant de commencer

- Services démarrés (3 min 37 s, à faire avant d'entrer dans la salle).
- Onglets ouverts dans cet ordre : Superset, Grafana, Airflow, MLflow.
- Un terminal avec le résultat de `verification.py` déjà affiché, pour ne pas
  attendre 40 s devant le jury.

### Le déroulé

| Temps | Ce que je dis | Ce que je montre |
|---|---|---|
| 0:00 – 0:40 | Le Maroc manque d'eau ; l'exploitant décide sans vision météo + sol. Notre question : une irrigation sera-t-elle nécessaire dans 7 jours, parcelle par parcelle ? | Diapositive 2, ou l'énoncé à l'oral |
| 0:40 – 1:30 | Architecture Kappa : un seul chemin, l'historique est rejoué dans Kafka puis le live prend le relais ; Bronze, Silver, Gold ; Airflow orchestre. | `reports/schema_architecture.png` |
| 1:30 – 2:20 | Deux sources : Open-Meteo (archive + live) et les parcelles en CDC. 5 358 528 messages météo sur 3 partitions, 367 messages parcelles (snapshot de 180 parcelles + tests). | Terminal : la commande `kafka-get-offsets.sh` |
| 2:20 – 3:10 | Ce que donne chaque couche : 5,36 M lignes Bronze, 5 352 929 valides en Silver, 5 599 rejets tracés, 180 parcelles, 223 272 lignes journalières, 668 640 features, 780 lignes de cube, 28 alertes. | Terminal : la sortie de `verification.py` |
| 3:10 – 3:50 | Airflow enchaîne les 8 tâches ; le run du 1er décembre est passé au vert en 21 min 54 s. Il vérifie d'abord Spark, lance Bronze, Silver, Gold, le ML et l'export. | Airflow, vue du DAG `irrigationflow_pipeline` |
| 3:50 – 4:50 | Superset répond au métier : combien de parcelles en alerte, où, pour quelles cultures, et lesquelles irriguer en priorité. Le rôle `lecteur_bi` lit seulement le schéma `service`. Les 28 alertes datent du dernier jour complet chargé (23 novembre 2025) ; trois régions en ont, six sont à zéro. Le tableau du cube montre la synthèse région x mois x indicateur calculée par Spark SQL. | Dashboard Superset : 28 parcelles, barres par culture, tableau des 9 régions, tableau trié par déficit, tableau du cube |
| 4:50 – 5:35 | Grafana surveille la fraîcheur et la forme des données : température, humidité du sol, pluie, ET0, alertes par région, dernière date météo chargée. | Dashboard Grafana « IrrigationFlow Maroc - monitoring » |
| 5:35 – 6:20 | Deux modèles comparés : régression logistique AUC 0,9187 / F1 0,8488 et forêt aléatoire AUC 0,9463 / F1 0,8862, sur 116 424 lignes de test jamais vues. L'AUC est élevée parce que l'étiquette est définie par nos règles ; le modèle apprend ces règles, il ne remplace pas un agronome. | MLflow : l'expérience `irrigationflow` contient 10 runs (5 paires) ; montrer les plus récents, ceux à 116 424 lignes de test |
| 6:20 – 7:00 | Deux propriétés démontrées : l'effacement d'une parcelle jusqu'aux dashboards, et le rejeu Kappa depuis Kafka sans rappeler l'API. Limites : 56 points sur 60, parcelles fictives, seuils à valider. | Sortie de `effacement_parcelle.py --id 42 --verifier`, ou diapositive 13 |

Astuce : si le jury veut voir un calcul en direct, lancer
`bash infra/spark/run.sh src/lakehouse/verification.py` (40 s). Ne pas relancer
le DAG complet devant le jury, il prend 22 minutes.

## 3. Chaque étape de la chaîne en langage simple

| Étape | Ce qui se passe | Analogie |
|---|---|---|
| Backfill + flux live | On télécharge l'historique une fois en cache, puis un flux interroge l'API toutes les 15 minutes. Tout part dans le même topic `meteo.raw`. | On remplit un entrepôt avec les archives, puis on laisse la porte ouverte aux livraisons du jour. |
| Kafka | Les messages sont rangés par partition, avec un numéro d'ordre (offset). La clé `point_id` garde l'ordre des mesures d'un même point. | Un tapis roulant : on pose des colis, on peut les relire plus tard, et chaque colis a un numéro. |
| Debezium (CDC) | Il lit le journal de PostgreSQL : chaque insertion, modification ou suppression de parcelle devient un message dans `agri.parcelles`. | Une caméra branchée sur une table : chaque mouvement devient une scène enregistrée. |
| Bronze | Spark Structured Streaming écrit le message brut, la source, la partition, l'offset et l'heure d'ingestion. Rien n'est perdu. | Le grenier : on garde tout tel quel, avec l'étiquette de livraison. |
| Great Expectations | Des règles contrôlent les plages (humidité 0-100 %, pluie 0-500 mm, etc.) sur un échantillon de 200 000 lignes et écrivent un rapport JSON. | Le contrôle qualité à l'entrée de l'atelier. |
| Silver | Doublons supprimés, colonnes typées, lignes hors règles mises à part avec leur motif (5 599), nom et téléphone remplacés par des empreintes SHA-256 salées. | L'atelier de nettoyage : on garde le bon, on met le douteux dans un bac étiqueté, on masque les noms. |
| Gold | Calculs métier : moyennes journalières, pluie 7 et 30 jours, ET0 7 jours, déficit hydrique, anomalie de température, cible ML, cube région x mois, alertes. | La cuisine : on prépare des plats prêts à servir au lieu de ressortir les ingrédients bruts. |
| Cube Spark SQL | Agrégats par région et par mois (780 lignes) pour répondre vite aux questions du dashboard. | Une table de multiplication déjà calculée. |
| MLlib | Régression logistique et forêt aléatoire prédisent « irrigation nécessaire dans 7 jours » ; entraînement jusqu'à 2023, test à partir de 2024. | Un élève qui s'entraîne sur les annales anciennes et passe l'examen sur des sujets récents. |
| MLflow | Garde chaque essai : paramètres, métriques, matrice de confusion, modèle. | Le cahier de laboratoire : on retrouve ce qui a été essayé et ce que ça a donné. |
| Export PostgreSQL | Les tables Gold utiles sont copiées dans le schéma `service`, lisible par le seul rôle `lecteur_bi`. | La vitrine du magasin : les dashboards n'entrent jamais dans la réserve. |
| Superset / Grafana | Superset répond aux questions métier ; Grafana surveille les indicateurs dans le temps. | Le tableau de bord de la voiture : compteur pour le métier, voyants pour la surveillance. |
| Airflow | Déclenche les jobs dans l'ordre et s'arrête si une tâche échoue. | Le chef d'orchestre qui fait entrer chaque musicien au bon moment. |
| Effacement RGPD | Suppression de la parcelle dans PostgreSQL, événement Debezium, Bronze, Silver, Gold et service recalculés : elle disparaît partout. | Une gomme qui efface la ligne dans tous les cahiers, pas seulement sur la première page. |
| Rejeu Kappa | On change une règle de Gold, on rejoue Kafka -> Bronze -> Silver -> Gold -> export (ou Gold depuis Bronze pour un recalcul local) : aucun appel à l'API, seul le temps de calcul est dépensé. | On réchauffe le plat à partir des ingrédients bruts gardés au grenier. |

## 4. URLs et identifiants de démonstration

Ces identifiants sont des valeurs de développement, écrites dans
`infra/docker-compose.yml` et `.env.example`. À changer pour tout déploiement
réel.

| Service | URL | Identifiants |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `irrigation` |
| MLflow | http://localhost:5001 | aucun (local) |
| Superset | http://localhost:8088 (dashboard : `/superset/dashboard/1/`) | `admin` / `irrigation` |
| Grafana | http://localhost:3001 | `admin` / `irrigation` |
| Kafka Connect / Debezium | http://localhost:8084 | aucun |
| Kafka | `localhost:9092` | aucun |
| PostgreSQL | `localhost:5433` | `irrigation` / valeur de `.env` (par défaut `change_me`) |
| Rôle des dashboards (base) | `postgres:5432` depuis Superset | `lecteur_bi` / `lecteur_bi` (lecture seule) |

## 5. Problèmes rencontrés et solutions

| Problème | Cause | Solution |
|---|---|---|
| Kafka refusait de démarrer (`advertised.listeners cannot use 0.0.0.0`) | le canal `CONTROLLER` n'était pas annoncé | ajout de `CONTROLLER://kafka:9093` dans les listeners annoncés |
| Port 5432 déjà pris | un PostgreSQL local tourne sur le PC | PostgreSQL exposé sur 5433 |
| Compose ne lisait pas `.env` | fichier compose dans `infra/` | `--env-file .env` sur toutes les commandes |
| Port 8083 déjà pris | autre application | Debezium exposé sur 8084 ; de même MLflow sur 5001 et Grafana sur 3001 |
| Quota Open-Meteo | 600 appels/minute, 5 000/heure, 10 000/jour ; un point de 11 ans coûte environ 171 appels | 56 points sur 60, en deux jours (36 puis 20), reprise sans doublon, cache local |
| Suppressions non transmises par Debezium | sans réplique complète, la suppression ne porte pas l'ancienne ligne | `REPLICA IDENTITY FULL` |
| Great Expectations 1.x | nouvelle API (contexte éphémère, batch pandas) | code adapté, échec de télémétrie ignoré (sans effet) |
| MLflow 3 : `Invalid Host header` | protection contre le DNS rebinding | `--allowed-hosts` dans le compose |
| Airflow refusait de démarrer | clé Fernet invalide | clé de développement de 32 octets en base64 |
| Superset sans pilote PostgreSQL | absent de l'image officielle | `infra/superset/Dockerfile` avec `psycopg2-binary` |
| Provisioning Superset en erreur | l'API 4.x attend `datasource_id` et `datasource_type` | payload corrigé |
| Vue `parcelles_alertees` en erreur | colonne `nb_alertes_region` absente | calculée depuis `kpi_region` |
| Effacement non visible | Bronze n'avait pas encore consommé la suppression | ordre : suppression, Bronze, Silver, Gold, export |
| README avec anciens ports et « 60 points » | documentation pas mise à jour après les changements | corrigé : 8084/5001/3001, 56 points, section problèmes fréquents |
| Ligne parasite dans le rapport | tableau vide laissé en fin de fichier | supprimée |
| Attribution Open-Meteo absente de Superset | présente seulement dans Grafana | ligne ajoutée au dashboard Superset (dataset virtuel `source_donnees`) |
| Dashboard Superset vide ou « Unexpected error » | graphiques non rattachés au dashboard, contexte de requête absent, types `markdown` et `handlebars` non affichables dans Superset 4.1 | `provision.py` corrigé : rattachement des graphiques, contexte de requête par graphique, graphique par région en tableau des 9 régions, source en tableau ; vérifié dans le navigateur |

## 6. Limites assumées

- **Grille de 56 points sur 60** : le quota gratuit d'Open-Meteo n'a pas permis
  les 4 derniers points. La résolution spatiale reste grossière et chaque
  parcelle est rattachée au point le plus proche, sans correction d'altitude.
- **Parcelles fictives** : 180 parcelles générées par script ; aucun exploitant
  réel n'est traité.
- **Étiquette ML définie par des règles** : « irrigation nécessaire » signifie
  ET0 - pluie > 25 mm sur 7 jours et humidité du sol < 0,15. Le modèle apprend
  ces règles, d'où une AUC élevée (0,9463). Ce n'est pas une vérité agronomique
  et les seuils restent à valider avec un professionnel.
- **Spark en local** : un seul conteneur, parallélisme limité aux cœurs du PC ;
  le code est écrit pour un cluster mais n'a pas été testé sur un cluster.
- **Rétention Kafka par défaut (7 jours)** : un rejeu depuis Kafka n'est
  possible que dans cette fenêtre. Elle a expiré entre le 7 et le 21 décembre :
  il a fallu réinjecter les messages depuis le cache local avant de rejouer
  (démontré). Bronze garde l'historique, lui.
- **Volume modeste** : 5,36 millions de messages restent petits pour du Big
  Data ; le choix de Kafka et Spark se justifie par le temps réel et
  l'architecture, pas par la taille brute.
- **Bronze parcelles contient encore les noms et téléphones en clair** (dans le
  JSON d'origine Debezium), pour la traçabilité. La pseudonymisation commence à
  Silver. Une mise en conformité réelle demanderait de purger ces champs dans
  Bronze ou de ne pas les ingérer, et la conservation annoncée est de 30 jours
  avec accès restreint.
- **Pseudonymisation réversible par corrélation** : les empreintes SHA-256
  salées ne se lisent pas, mais restent comparables entre elles ; une vraie
  production utiliserait un sel secret et une rotation.

## 7. Quinze questions probables du jury

1. **Pourquoi Kappa plutôt que Lambda ?** Les données sont des événements
   horaires traités de la même façon quel que soit leur âge. Kappa évite
   d'écrire deux fois la logique (batch et streaming) et donc qu'elles
   divergent. Le prix est le temps de rejeu.
2. **Pourquoi trois couches Bronze, Silver, Gold ?** Pour séparer la
   responsabilité de chacune : conserver le brut sans perte, produire du
   propre et du fiable, puis préparer des tables métier. En cas d'erreur de
   règle, on recalcule sans revenir à la source.
3. **Qu'apporte Delta Lake par rapport à de simples fichiers Parquet ?** Des
   écritures fiables en mode flux, l'historique des versions et la possibilité
   de relire ou revenir en arrière. C'est aussi le format lu par Spark SQL.
4. **Pourquoi Kafka ? On aurait pu déposer des fichiers.** Kafka donne un
   journal ordonné, rejouable et partagé entre producteurs et consommateurs ;
   c'est ce qui rend le rejeu Kappa possible et ce qui mélange naturellement
   l'historique et le temps réel.
5. **Où est le temps réel ?** Deux flux vivent en continu : Open-Meteo
   interrogé toutes les 15 minutes (`live_meteo.py`), et les parcelles captées
   par Debezium à chaque changement. Les dashboards lisent la dernière version
   du schéma `service`.
6. **Pourquoi 56 points et pas 60 ?** Le quota gratuit d'Open-Meteo (10 000
   appels pondérés par jour) ne permet pas de télécharger les 60 points d'un
   coup : un point de 11 ans sur 6 variables coûte environ 171 appels. Le script
   reprend là où il s'est arrêté.
7. **Que se passe-t-il si l'API tombe pendant la soutenance ?** Rien : la
   démonstration lit le cache local et les volumes Delta. Aucun appel réseau
   n'est nécessaire, même pour le rejeu.
8. **Comment la cible ML est-elle construite ? Y a-t-il une fuite ?** La cible
   regarde les 7 jours suivants (ET0 - pluie > 25 mm et humidité du sol
   < 0,15). Les features ne regardent que le passé et le jour courant : pluie
   7 et 30 jours, ET0 7 jours, déficit, anomalie de température, humidité du
   sol, mois, culture, surface.
9. **Pourquoi un découpage temporel et pas aléatoire ?** Un tirage aléatoire
   mélange 2024 et 2016 dans l'entraînement et le test : le modèle verrait le
   futur. Ici l'entraînement s'arrête au 31 décembre 2023 et le test commence
   au 1er janvier 2024 (116 424 lignes).
10. **Pourquoi l'AUC est-elle si élevée (0,9463) ? Est-ce suspect ?** Non, c'est
    attendu : l'étiquette est définie par des règles à partir d'indicateurs qui
    figurent parmi les features. Le modèle apprend surtout ces règles. Le
    résultat dit que le pipeline et les features sont cohérents, pas qu'un
    agronome serait d'accord avec l'étiquette. C'est la limite principale du
    volet ML.
11. **Quelle métrique compte le plus pour l'utilisateur ?** Le rappel : rater
    une parcelle qui a besoin d'eau coûte plus cher qu'un conseil d'irrigation
    de trop. La forêt aléatoire a un rappel de 0,9218 ; le F1 équilibre
    précision et rappel.
12. **À quoi sert MLflow ?** À garder chaque essai : paramètres, métriques,
    matrice de confusion et modèle, avec un identifiant pour les retrouver et
    comparer deux entraînements.
13. **Comment fonctionne l'effacement RGPD ? Et Bronze qui garde les noms ?**
    La suppression part de PostgreSQL, Debezium la publie, Silver retire la
    parcelle et Gold et le service sont recalculés : 180 parcelles deviennent
    179, puis 180 après réinsertion. Bronze conserve l'événement comme trace
    technique, avec les champs d'origine en clair : c'est une limite assumée,
    encadrée par un accès restreint et une durée de 30 jours.
14. **Comment démontrez-vous le rejeu Kappa ?** On passe le seuil
    `SEUIL_DEFICIT_MM` de `gold.py` de 25 à 40 mm, on rejoue la chaîne depuis
    Kafka (ou Gold depuis Bronze pour un recalcul local) : les 28 parcelles en
    alerte deviennent 0, sans aucun appel à Open-Meteo. On remet ensuite 25 mm
    et on relance : retour à 28. Mesures : 5 min 28 s puis 5 min 10 s depuis
    Bronze ; le 21 décembre, rejeu complet depuis Kafka (après réinjection du
    cache) : Bronze 3 min 25 s, Gold 5 min 03 s, export 2 min 08 s.
15. **Pourquoi Spark en local, et comment passer à l'échelle ?** Le PC de
    l'équipe ne permet pas un cluster ; le code utilise Structured Streaming,
    Delta et Spark SQL sans dépendre du mode local. Sur un cluster, on change
    l'URL du maître et les chemins de stockage, pas la logique des jobs.
