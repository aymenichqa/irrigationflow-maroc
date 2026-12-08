# IrrigationFlow Maroc

## Plateforme décisionnelle d'aide à l'irrigation et d'alerte de stress hydrique

**Module** : Processus Décisionnel BigData, EMSI
**Trinôme** : Ichqarrane Aymen, Moutchou Ihssane, Boujrada Youness
**Année universitaire** : 2025-2026

---

## 1. Problématique

Le Maroc subit une sécheresse structurelle : les précipitations sont irrégulières,
les nappes baissent et l'eau agricole devient une ressource rare. Un exploitant
décide aujourd'hui quand irriguer à partir de son expérience, sans vision
agrégée de la météo, du sol et des besoins réels de ses parcelles. Une irrigation
trop précoce gaspille l'eau ; une irrigation trop tardive pénalise le rendement.

La question posée est donc simple à formuler et difficile à traiter à l'échelle
du pays : **peut-on prédire, pour chaque parcelle, si une irrigation sera
nécessaire dans les sept prochains jours, à partir de données météo réelles et
d'un historique de plusieurs millions de mesures ?**

Le projet répond à cette question avec une plateforme Big Data complète :
ingestion en flux et en batch, lakehouse Delta Lake en trois couches, contrôle
qualité, indicateurs métier, modèle de Machine Learning, orchestration,
dashboards et gouvernance.

## 2. Données

### 2.1 Source météo

Les données viennent de l'API Open-Meteo (licence CC BY 4.0, usage non
commercial). Deux interfaces sont utilisées :

- l'**API d'archive** pour l'historique horaire 2015-2025 ;
- l'**API de prévision** pour le flux temps réel, interrogé toutes les
  15 minutes.

Six variables sont collectées, choisies parce qu'elles suffisent à décrire le
bilan hydrique d'une parcelle :

| Variable | Unité | Usage |
|---|---|---|
| température à 2 m | °C | anomalie de température, stress thermique |
| humidité relative | % | évapotranspiration |
| précipitations | mm | apport d'eau |
| vent à 10 m | km/h | évapotranspiration |
| évapotranspiration ET0 | mm | demande en eau des plantes |
| humidité du sol 0-7 cm | m³/m³ | réserve d'eau disponible |

### 2.2 Grille et volume

Les points sont répartis sur une grille de 10 latitudes × 6 longitudes, soit
60 points couvrant le Maroc utile. Chaque point porte un identifiant stable
(P01 à P60) et la région la plus proche.

Le téléchargement complet représente 95 688 heures par point. Les réponses
sont mises en cache dans `data/cache/grille/` : un seul téléchargement suffit,
la démonstration ne dépend jamais d'une API en direct.

**Contrainte rencontrée** : Open-Meteo limite l'usage gratuit à 600 appels
pondérés par minute, 5 000 par heure et 10 000 par jour. Un point de 11 ans sur
six variables coûte environ 171 appels pondérés. La grille complète dépasse donc
le quota quotidien ; le script prévoit une reprise, et le projet a été mené avec
**56 points téléchargés (5 358 528 messages)**, les 36 premiers le premier
jour puis les 20 restants après le quota ; la grille complète de 60 points
reste prévue avec une clé commerciale. Ce point est assumé dans les limites.

### 2.3 Parcelles

La table PostgreSQL `parcelles` contient 180 parcelles fictives : nom
d'exploitant, téléphone, latitude, longitude, culture (olivier, agrumes,
maraîchage, blé, dattier, vigne), surface et point de grille le plus proche.
Les noms et numéros sont générés par script et ne correspondent à aucune
personne réelle.

Cette table est la source du CDC : chaque insertion, modification ou
suppression est captée par Debezium et publiée dans Kafka.

## 3. Architecture

### 3.1 Choix Kappa

Le projet utilise une architecture **Kappa** : un seul chemin de traitement
pour l'historique et le temps réel. L'historique est rejoué dans Kafka
(backfill), puis le flux live prend le relais. Le même code Spark traite les
deux.

Ce choix se justifie par la nature des données : des événements horaires, avec
la même logique de nettoyage et d'agrégation quel que soit leur âge. Une
architecture Lambda aurait imposé deux codes (batch et streaming) et un risque
de divergence entre les deux.

La limite est connue : Kappa suppose que le journal Kafka est conservé assez
longtemps pour rejouer, et un rejeu complet coûte du temps de calcul. Bronze
conserve les messages bruts, ce qui permet de recalculer Silver et Gold sans
redemander les données à l'API.

### 3.2 Composants

| Composant | Rôle | Choix |
|---|---|---|
| Kafka 3.9 | journal des événements | mode KRaft, sans Zookeeper |
| PostgreSQL 16 | parcelles + base de service | une instance, trois bases |
| Debezium 3.7 | CDC de la table parcelles | Kafka Connect |
| Spark 4.0 + Delta 4.0 | traitement et lakehouse | mode local dans un conteneur |
| Great Expectations | contrôle qualité | à l'entrée de Silver |
| MLlib + MLflow | modèles et suivi | régression logistique, forêt aléatoire |
| Airflow 2.10 | orchestration | LocalExecutor |
| Superset 4.1 | dashboard métier | lecture seule sur `service` |
| Grafana 11.3 | monitoring temps réel | provisioning automatique |

Tout tourne en Docker Compose, avec des profils (`spark`, `cdc`, `ml`,
`airflow`, `bi`) pour limiter la mémoire. Kafka et PostgreSQL démarrent
toujours ; les autres services sont optionnels.

### 3.3 Flux

```
Open-Meteo archive --> meteo.raw --------------------+
Open-Meteo live    --> meteo.raw --------------------+--> Bronze
PostgreSQL parcelles -> Debezium -> agri.parcelles --+

Bronze --> Great Expectations + nettoyage --> Silver
Silver --> agrégats, features, cube Spark SQL --> Gold
Gold --> MLlib + MLflow
Gold --> PostgreSQL service --> Superset + Grafana
Airflow orchestre l'ensemble
```

## 4. Ingestion

### 4.1 Producteur de backfill

`src/ingestion/backfill_meteo.py` relit le cache de la grille et publie un
message JSON par point et par heure. Chaque message contient :

- un identifiant stable (`point_id` + horodatage), qui servira à dédupliquer ;
- les coordonnées et la région ;
- les six mesures ;
- la source (`backfill`) et l'horodatage d'ingestion.

Le topic `meteo.raw` a trois partitions. La clé est le `point_id`, ce qui
garantit l'ordre des messages d'un même point. Le producteur utilise la
compression gzip et un envoi par lots.

Résultat mesuré : **5 358 528 messages** pour 56 points, en trois processus
parallèles.

### 4.2 Flux temps réel

`src/ingestion/live_meteo.py` interroge l'API de prévision pour les points de
la grille, publie les valeurs courantes dans le même topic avec
`source = live`, puis attend 15 minutes. L'option `--once` permet un tour de
vérification unique.

Le flux live ne bloque jamais la démonstration : le backfill et le cache
suffisent.

### 4.3 CDC des parcelles

Debezium surveille la table `parcelles` avec le plugin `pgoutput` et
`REPLICA IDENTITY FULL`. Le topic est renommé `agri.parcelles` par un
`RegexRouter`. L'enveloppe d'origine est conservée (`before`, `after`, `op`,
`ts_ms`), ce qui donne la trace complète des changements.

Vérification effectuée : après une modification de culture, le topic est passé
de 180 à 181 messages, et le connecteur est resté `RUNNING`.

## 5. Lakehouse

### 5.1 Bronze

Le job `src/lakehouse/bronze_stream.py` lit Kafka en Structured Streaming
depuis le début du topic, avec `maxOffsetsPerTrigger` pour éviter de saturer la
mémoire, et écrit dans Delta Lake.

Chaque ligne Bronze contient le message brut (`raw_message`), la source, la
partition, l'offset et l'horodatage d'ingestion. Rien n'est perdu : on peut
rejouer les contrôles ou corriger une règle sans revenir à l'API.

Le job traite aussi `agri.parcelles` : l'enveloppe Debezium complète est
conservée dans Bronze.

Résultat mesuré : **5 358 528 lignes météo** et 181 événements parcelles.

### 5.2 Silver et qualité

`src/lakehouse/silver.py` applique plusieurs règles :

| Contrôle | Règle |
|---|---|
| doublons | suppression sur l'identifiant du message |
| coordonnées | latitude 20-37, longitude -18-0 |
| humidité relative | 0-100 % |
| pluie | 0-500 mm |
| vent | 0-250 km/h |
| ET0 | 0-30 mm |
| humidité du sol | 0-1 |
| température | -20 à 60 °C |
| valeurs nulles | rejet des mesures incomplètes |

Les lignes valides vont dans `silver.meteo`, les lignes rejetées dans
`rejected.meteo` avec leur motif. Great Expectations exécute les mêmes règles
sur un échantillon de 200 000 lignes et produit
`reports/quality/silver_meteo.json`.

Les parcelles sont pseudonymisées dès Silver : le nom et le téléphone sont
remplacés par des empreintes SHA-256 salées. Seul le dernier état de chaque
parcelle est conservé ; une suppression dans la source fait disparaître la
parcelle des couches suivantes.

### 5.3 Gold

`src/lakehouse/gold.py` calcule :

- `gold.meteo_journalier` : température, pluie, ET0, vent et humidité du sol
  agrégés par point et par jour ;
- `gold.indicateurs_parcelles` : pluie cumulée 7 et 30 jours, ET0 sur 7 jours,
  déficit hydrique, anomalie de température sur 30 jours ;
- `gold.features_ml` : features et cible, sans fuite d'information ;
- `gold.cube_region_mois` : cube Spark SQL région × mois × indicateur ;
- `gold.alertes` : parcelles à irriguer au dernier jour complet.

La cible est construite uniquement avec le futur, les features uniquement avec
le passé :

> irrigation nécessaire si, sur les 7 jours suivants, le cumul d'ET0 dépasse
> le cumul de pluie de plus de 25 mm **et** si l'humidité du sol du jour est
> inférieure à 0,15.

Ces seuils sont des choix de projet, pas des vérités agronomiques ; ils sont
documentés et faciles à changer, ce qui sert aussi la démonstration du rejeu.

## 6. Machine Learning

Deux modèles sont comparés sur la même cible et le même découpage :

- une **régression logistique**, rapide et interprétable, qui sert de référence ;
- une **forêt aléatoire** de 80 arbres, profondeur 6, qui capte les
  interactions entre variables.

Le découpage est **temporel** : entraînement jusqu'au 31 décembre 2023, test à
partir du 1er janvier 2024. Mélanger les lignes au hasard aurait fait fuiter le
futur dans l'entraînement.

Les features sont : surface, température, humidité, vent, humidité du sol,
pluie 7 et 30 jours, ET0 7 jours, déficit hydrique, anomalie de température,
mois, jour de l'année et culture (indexée).

Les métriques sont l'AUC, le F1, la précision, le rappel et la matrice de
confusion. Chaque essai est enregistré dans MLflow (paramètres, métriques,
seuils).

### Résultats mesurés

| Modèle | AUC | F1 | Précision | Rappel | Exactitude |
|---|---|---|---|---|---|
| Régression logistique | 0,9187 | 0,8488 | 0,8593 | 0,8949 | 0,8496 |
| Forêt aléatoire | 0,9463 | 0,8862 | 0,8923 | 0,9219 | 0,8868 |

Les valeurs exactes sont dans `reports/ml_metrics.json`, régénéré à chaque
entraînement.

## 7. Orchestration

Le DAG `irrigationflow_pipeline` enchaîne :

1. vérification du conteneur Spark ;
2. Bronze météo ;
3. Bronze parcelles ;
4. Silver et rapport de qualité ;
5. Gold ;
6. entraînement ML et suivi MLflow ;
7. export vers PostgreSQL ;
8. vérification de la présence du rapport qualité.

Le DAG n'est pas planifié : il est déclenché à la main, pour éviter de lancer
de gros calculs sans le vouloir. Chaque tâche utilise le client Docker du
conteneur Airflow pour soumettre le job au conteneur Spark.

## 8. Restitution

### 8.1 PostgreSQL de service

Un job d'export copie les tables Gold utiles dans le schéma `service`. Les
dashboards ne lisent jamais Delta directement. Un rôle `lecteur_bi` en lecture
seule est créé ; il ne voit ni Bronze ni Silver.

### 8.2 Superset

Le dashboard métier présente le nombre de parcelles en alerte, la répartition
par région et par culture, et la liste des parcelles à irriguer en priorité,
avec le déficit hydrique. Il est créé par
`dashboards/superset/provision.py` (base, jeux de données, graphiques,
dashboard).

### 8.3 Grafana

Grafana charge automatiquement un dashboard de monitoring : nombre d'alertes,
points suivis, régions couvertes, évolution de la température et de l'humidité
du sol, pluie et ET0, alertes par région, top des parcelles. La source Open-Meteo
et sa licence sont affichées sur le dashboard.

## 9. Gouvernance et RGPD

Le catalogue `governance/catalogue.md` décrit chaque table, son propriétaire,
sa sensibilité et sa conservation. Le registre `governance/rgpd.md` précise les
données personnelles, la base légale, la minimisation et les droits.

Les mesures appliquées :

- pseudonymisation dès Silver (nom et téléphone) ;
- accès dashboards limité au schéma `service`, en lecture seule ;
- conservation limitée de Bronze parcelles (traçabilité) ;
- droit à l'effacement propagé jusqu'à la couche de service.

La procédure d'effacement est automatisée par
`src/serving/effacement_parcelle.py` : suppression dans PostgreSQL, événement
Debezium, recalcul de Bronze, Silver et Gold, puis vérification que la parcelle
n'existe plus dans `service`.

## 10. Rejeu Kappa

Le rejeu est la démonstration que l'architecture tient sa promesse. Après un
changement de règle (par exemple un seuil de déficit hydrique plus strict),
on relance Silver et Gold à partir de Bronze. Aucune donnée n'est redemandée à
l'API : le journal Kafka et Bronze contiennent tout l'historique.

Le coût est le temps de recalcul, pas le téléchargement. C'est la limite
assumée de Kappa.

## 11. Vérifications réalisées

| Étape | Commande | Résultat observé |
|---|---|---|
| API sur une ville | `py -3 src/ingestion/open_meteo_casablanca.py` | 720 heures × 7 colonnes, 0 valeur manquante |
| Kafka | `py -3 src/ingestion/test_kafka.py` | message relu à l'identique |
| Grille | `py -3 src/ingestion/grille_maroc.py` | 56 points en cache (quota API) |
| Backfill | `py -3 src/ingestion/backfill_meteo.py` | 5 358 528 messages |
| CDC | modification d'une parcelle | topic 180 → 181 messages |
| Bronze | `bash infra/spark/run.sh src/lakehouse/bronze_stream.py` | 5 358 528 lignes |
| Silver | rapport Great Expectations | 5 358 528 lignes lues, 5 352 929 valides, 5 599 rejets |
| Gold | 3 requêtes métier | résultats affichés |
| ML | `reports/ml_metrics.json` | deux modèles évalués |
| Export | `SELECT count(*) FROM service.alertes` | table alimentée |
| Airflow | `airflow dags test irrigationflow_pipeline` | run complet au vert |

## 12. Limites

- **Quota Open-Meteo** : la grille complète de 60 points dépasse le quota
  quotidien gratuit. Le projet a été mené avec 56 points sur 60, soit 5,36 millions de
  messages ; le script reprend là où il s'est arrêté.
- **Résolution spatiale** : 60 points pour un pays entier, c'est grossier. Une
  parcelle est rattachée au point le plus proche, sans correction d'altitude.
- **Rétention Kafka** : la valeur par défaut (7 jours) doit être augmentée pour
  un vrai rejeu historique.
- **Spark local** : le parallélisme est limité aux cœurs de la machine, même si
  le code est écrit pour un cluster.
- **Données de parcelles fictives** : les noms, téléphones et surfaces sont
  générés ; le projet ne traite aucune donnée personnelle réelle.
- **Seuils ML** : 25 mm de déficit et 0,15 d'humidité du sol sont des choix de
  projet, à valider avec un agronome.
- **Volume** : 5,36 millions de messages restent modestes pour du Big Data ; le
  choix de Kafka et Spark se justifie par la architecture et le temps réel, pas
  par la taille brute.

## 13. Conclusion

Le projet couvre toute la chaîne : ingestion batch et temps réel, CDC,
lakehouse Bronze/Silver/Gold, qualité, analytics, Machine Learning, MLOps,
dashboards et gouvernance. Il répond à la question métier avec un modèle
évalué sur une période future jamais vue, et il démontre deux propriétés
essentielles d'une plateforme décisionnelle : le **rejeu** après changement de
règle et l'**effacement** d'une donnée personnelle jusqu'aux dashboards.

Les limites sont identifiées et documentées. La prochaine étape serait
d'augmenter la couverture de la grille, d'ajouter des données de sol réelles
et de valider les seuils agronomiques avec des professionnels.

## Annexe : commandes principales

```bash
cp .env.example .env
pip install -r requirements.txt
docker compose --env-file .env -f infra/docker-compose.yml up -d
docker compose --env-file .env -f infra/docker-compose.yml --profile spark up -d spark

py -3 src/ingestion/grille_maroc.py
py -3 src/ingestion/backfill_meteo.py --reset-topic
py -3 src/ingestion/parcelles.py --reset
py -3 src/ingestion/install_debezium.py

bash infra/spark/run.sh src/lakehouse/bronze_stream.py --reset
bash infra/spark/run.sh src/lakehouse/silver.py
bash infra/spark/run.sh src/lakehouse/gold.py
bash infra/spark/run.sh src/ml/train.py
bash infra/spark/run.sh src/serving/export_gold.py

py -3 src/serving/creer_roles.py
py -3 dashboards/superset/provision.py
```
