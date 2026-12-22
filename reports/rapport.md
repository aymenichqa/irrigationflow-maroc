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
60 points qui couvrent le Maroc utile. Chaque point porte un identifiant stable
(P01 à P60) et la région la plus proche. Le quota de l'API a limité le
téléchargement à 56 points (P01 à P56), comme expliqué plus bas.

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

Le schéma d'architecture ci-dessous reprend les composants, les flux et les
trois couches du lakehouse.

![Schéma d'architecture](schema_architecture.png)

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

### 4.4 Parcours d'un message, de Kafka à la ligne Gold

Pour rendre la chaîne concrète, voici ce que devient une mesure météo de P01
un 1er janvier à 14 h.

1. Le producteur publie un message JSON avec l'identifiant du point, les
   coordonnées, la région, les six mesures, la source (`backfill` ou `live`)
   et l'heure d'ingestion. La clé est `point_id`.
2. Bronze garde le message brut (`raw_message`), le topic, la partition,
   l'offset Kafka, la source et `ingestion_ts`, et ajoute les champs extraits.
3. Silver supprime les doublons sur l'identifiant du message, contrôle les
   plages physiques et envoie les lignes douteuses dans `rejected.meteo` avec
   leur motif.
4. Gold regroupe par point et par jour : `temperature_moy`, `humidite_moy`,
   `pluie_mm`, `et0_mm`, `vent_moy`, `humidite_sol_moy`. Des fonctions de
   fenêtre calculent ensuite `pluie_7j`, `pluie_30j`, `et0_7j`, le déficit
   `deficit_hydrique_7j = et0_7j - pluie_7j` et l'écart de température
   `anomalie_temp` par rapport à la moyenne des 30 jours.
5. La cible regarde les 7 jours suivants (`pluie_future_7j`, `et0_future_7j`).
   Les 7 derniers jours du jeu, dont le futur est incomplet, sont exclus des
   features ML.
6. `gold.features_ml` ajoute le mois, le jour de l'année, la culture et la
   surface de la parcelle. Le cube agrège par région et par mois ; les alertes
   retiennent les parcelles à irriguer au dernier jour complet.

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

Résultat mesuré : **5 358 528 lignes météo** et 184 événements parcelles
(180 parcelles au chargement initial, puis une modification, l'effacement
d'une parcelle et sa réinsertion pour la démonstration).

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
seuils). L'expérience `irrigationflow` contient 10 runs (5 paires) : deux paires
issues de l'ancien passage sur 36 points (73 458 lignes de test) et trois paires
sur le jeu final à 56 points (116 424 lignes de test), dont la dernière donne
les chiffres ci-dessous.

### Résultats mesurés

| Modèle | AUC | F1 | Précision | Rappel | Exactitude |
|---|---|---|---|---|---|
| Régression logistique | 0,9187 | 0,8488 | 0,8593 | 0,8949 | 0,8496 |
| Forêt aléatoire | 0,9463 | 0,8862 | 0,8923 | 0,9218 | 0,8867 |

Les valeurs exactes sont dans `reports/ml_metrics.json`, régénéré à chaque
entraînement.

Sur la forêt aléatoire, la matrice de confusion donne 64 141 vrais positifs,
7 743 faux positifs, 39 097 vrais négatifs et 5 443 faux négatifs : le rappel
de 0,9218 signifie que le modèle retrouve environ 92 % des parcelles qui
avaient réellement besoin d'irrigation. La précision de 0,8923 signifie que,
parmi les parcelles annoncées en alerte, environ 89 % l'étaient vraiment. Pour
un usage agricole, le rappel compte plus que la précision : rater une parcelle
as-soiffée coûte plus cher qu'un conseil d'irrigation de trop.

**Pourquoi l'AUC est élevée, et pourquoi c'est une limite.** L'étiquette
« irrigation nécessaire » n'est pas une vérité de terrain : elle est calculée
par nos règles à partir du déficit d'évapotranspiration et de l'humidité du sol,
deux indicateurs qui figurent aussi parmi les features. Le modèle apprend donc
surtout à reproduire ces règles. Une AUC de 0,9463 montre que la chaîne de
calcul est cohérente et que les features séparent bien les deux classes ; elle
ne prouve pas que le modèle prédirait les décisions réelles d'un exploitant. En
production, il faudrait remplacer la cible par des irrigations réellement
observées et valider les seuils avec des agronomes.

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
avec le déficit hydrique. Il expose aussi le cube analytique Spark SQL
(région x mois x indicateur) sous forme d'un tableau de synthèse par région.
Il est créé par `dashboards/superset/provision.py` (base, jeux de données,
graphiques, dashboard).

### 8.3 Grafana

Grafana charge automatiquement un dashboard de monitoring : nombre d'alertes,
points suivis, régions couvertes, évolution de la température et de l'humidité
du sol, pluie et ET0, alertes par région, top des parcelles, et la dernière
date météo chargée (30 novembre 2025 dans `meteo_journalier` ; les alertes
s'arrêtent au 23 novembre, dernier jour avec 7 jours de futur complets). Le
dashboard se rafraîchit toutes les minutes ; les panneaux lisent les tables
`service` issues du dernier export réussi. La source Open-Meteo et sa licence
sont affichées sur le dashboard.

### 8.4 Ce que montre chaque dashboard

Le dashboard Superset contient sept blocs : le nombre de parcelles en alerte
(28), les alertes par culture (barres), le tableau des neuf régions (parcelles,
alertes, déficit moyen, humidité moyenne) trié par nombre d'alertes, le tableau
des parcelles à irriguer en priorité trié par déficit hydrique, le tableau des
scores des deux modèles, le tableau du cube analytique par région (déficit
moyen, part de jours en alerte, pluie et ET0 cumulées, avec la ligne
« Toutes regions »), et une ligne qui cite la source Open-Meteo (CC BY 4.0). Au dernier jour complet (23 novembre 2025), trois régions
concentrent les 28 alertes (Draa-Tafilalet 24, Guelmim-Oued Noun 2,
Souss-Massa 2) ; les six autres régions sont à 0 alerte et restent visibles
dans le tableau.

Le dashboard Grafana contient neuf panneaux : parcelles en alerte, points de
grille suivis, régions couvertes, source des données, courbe de température et
d'humidité du sol (moyenne nationale), courbe de pluie et d'évapotranspiration,
alertes par région, tableau des parcelles à irriguer en priorité, et dernière
date météo chargée.

Les deux outils lisent uniquement les vues et tables du schéma `service`, avec
le rôle `lecteur_bi`.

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

### 9.1 Sécurité et gestion des secrets

- Les identifiants réels sont dans `.env`, ignoré par Git ; seul
  `.env.example` est versionné, avec des valeurs d'exemple (`change_me`).
- Les identifiants présents dans `infra/docker-compose.yml` (Airflow, Superset,
  Grafana, clé Fernet, clé de session Superset) sont des valeurs de
développement, à changer pour tout déploiement réel.
- Le rôle `lecteur_bi` n'a que le droit `SELECT` sur le schéma `service` ; il ne
  voit ni la table source `parcelles`, ni Bronze, ni Silver.
- Les données personnelles sont pseudonymisées dès Silver ; Bronze parcelles,
  qui garde les champs d'origine pour la traçabilité, est limité en accès et en
  durée (30 jours annoncés, voir limites).

## 10. Rejeu Kappa

Le rejeu est la démonstration que l'architecture tient sa promesse : après un
changement de logique, on recalcule le résultat sans redemander les données à
la source. Le CDC demande un rejeu depuis Kafka après changement de logique.
Deux démonstrations ont été faites, complémentaires.

### 10.1 Rejeu local depuis Bronze (17 décembre 2026)

Le seuil `SEUIL_DEFICIT_MM` de `src/lakehouse/gold.py` est passé temporairement
de 25 à 40 mm, puis Gold et l'export ont été relancés : 0 parcelle en alerte au
lieu de 28, et `service.alertes` est passé à 0 ligne. Le seuil a ensuite été
remis à 25 mm et Gold a été relancé : retour à 28 parcelles en alerte et au même
cube de 780 lignes. Le passage avec le seuil à 40 mm a pris 5 min 28 s, celui du
retour à 25 mm 5 min 10 s, sans aucune requête à Open-Meteo : les offsets de
`meteo.raw` n'ont pas bougé.

### 10.2 Rejeu complet depuis Kafka (21 décembre 2026)

Le 21 décembre, la rétention par défaut de Kafka (7 jours) avait supprimé
l'historique : le backfill du 7 décembre n'était plus lisible (début = fin =
5 358 528 pour `meteo.raw` ; il ne restait que 3 événements pour
`agri.parcelles`). C'est le risque de rétention prévu par le CDC pour Kappa.
Pour rejouer depuis Kafka sans réseau :

- backfill relancé depuis le cache local Open-Meteo : 5 358 528 messages en
  214 s (trois producteurs en parallèle) ;
- snapshot Debezium relancé sur les 180 parcelles : 180 événements exportés
  (topic `agri.parcelles` : offsets 184 à 367) ;
- rejeu dans un lakehouse séparé `lakehouse/replay` (variable
  `LAKEHOUSE_PATH`), sans toucher au lakehouse principal :
  - Bronze depuis Kafka : 5 358 528 lignes météo, 183 événements parcelles
    (environ 3 min 25 s) ;
  - Silver : 5 352 929 lignes valides, 5 599 rejets, Great Expectations OK,
    180 parcelles actives ;
  - Gold avec `SEUIL_DEFICIT_MM = 40 mm` : 223 272 lignes journalières,
    668 640 features, 780 lignes de cube, 0 alerte (5 min 03 s) ;
  - export vers `service` : alertes 0, autres volumes identiques (2 min 08 s).
    La table `metriques_modele` est reprise du Gold principal car le ML n'a pas
    été relancé : la logique modifiée est celle de Gold uniquement.

Le seuil a ensuite été remis à 25 mm dans le code et l'export du lakehouse
principal a restauré 28 alertes dans `service` (2 min 31 s). Aucun appel à
Open-Meteo n'a été fait pendant le rejeu : la source était Kafka. Limite : un
rejeu depuis Kafka n'est possible que dans la fenêtre de rétention ; sinon il
faut réinjecter depuis le cache ou augmenter la rétention.

## 11. Vérifications réalisées

| Étape | Commande | Résultat observé |
|---|---|---|
| API sur une ville | `py -3 src/ingestion/open_meteo_casablanca.py` | 720 heures × 7 colonnes, 0 valeur manquante |
| Kafka | `py -3 src/ingestion/test_kafka.py` | message relu à l'identique |
| Grille | `py -3 src/ingestion/grille_maroc.py` | 56 points en cache (quota API) |
| Backfill | `py -3 src/ingestion/backfill_meteo.py` | 5 358 528 messages |
| CDC | modification d'une parcelle, snapshot Debezium | snapshot 180 parcelles ; topic `agri.parcelles` 367 messages après ré-injection |
| Bronze | `bash infra/spark/run.sh src/lakehouse/bronze_stream.py` | 5 358 528 lignes |
| Silver | rapport Great Expectations | 5 358 528 lignes lues, 5 352 929 valides, 5 599 rejets |
| Gold | 3 requêtes métier | résultats affichés |
| ML | `reports/ml_metrics.json` | deux modèles évalués |
| Export | `SELECT count(*) FROM service.alertes` | table alimentée |
| Airflow | `airflow dags test irrigationflow_pipeline` | 8 tâches au vert en 21 min 54 s |
| Volumes | `bash infra/spark/run.sh src/lakehouse/verification.py` | toutes les couches conformes au rapport |
| Effacement | `effacement_parcelle.py --id 42` puis pipeline | source=0, service=0, alertes=0 ; retour à 180 après réinsertion |
| Rejeu Kappa depuis Bronze | seuil 25 mm -> 40 mm puis retour | 28 -> 0 -> 28 alertes, sans appel API |
| Rejeu Kappa depuis Kafka | cache -> Kafka -> Bronze -> Silver -> Gold -> export dans `lakehouse/replay` | 5 358 528 lignes lues depuis Kafka, 0 alerte à 40 mm, retour à 28 |

## 12. Résultats des trois requêtes métier

Les requêtes sont dans `src/analytics/requetes.sql` et s'exécutent sur les
tables Gold avec Spark SQL (`bash infra/spark/run.sh src/analytics/run_queries.py`).
Voici les résultats obtenus au dernier passage, le 17 décembre 2026.

### 12.1 Déficit hydrique moyen par région (30 derniers jours)

| Région | Déficit moyen (mm) | Pluie moyenne 30 j (mm) | Parcelles |
|---|---|---|---|
| Draa-Tafilalet | 36,55 | 1,81 | 36 |
| Oriental | 25,87 | 6,90 | 34 |
| Guelmim-Oued Noun | 21,35 | 3,98 | 16 |
| Souss-Massa | 16,35 | 11,42 | 15 |
| Laayoune-Sakia El Hamra | 15,94 | 12,43 | 18 |

Draa-Tafilalet combine le déficit le plus fort et la pluie la plus faible :
c'est la région à suivre en priorité. Laayoune-Sakia El Hamra, avec 12,43 mm
de pluie, demande beaucoup moins.

### 12.2 Parcelles en alerte par culture (dernier jour)

| Culture | Parcelles en alerte | Déficit moyen (mm) | Surface moyenne (ha) |
|---|---|---|---|
| Olivier | 6 | 30,56 | 18,26 |
| Maraichage | 5 | 29,50 | 9,32 |
| Dattier | 5 | 31,20 | 7,54 |
| Blé tendre | 4 | 28,06 | 14,77 |
| Agrumes | 4 | 29,99 | 19,51 |
| Vigne | 4 | 29,21 | 8,02 |

Total : 28 parcelles en alerte. L'olivier arrive en tête par le nombre, mais le
dattier a le déficit moyen le plus élevé pour la plus petite surface moyenne :
la priorité ne se lit pas seulement dans le nombre de parcelles.

### 12.3 Pluie et ET0 par région et par mois (depuis 2024)

Extrait pour Béni Mellal-Khénifra (10 premiers mois de 2024) :

| Mois | Pluie (mm) | ET0 (mm) | Déficit (mm) |
|---|---|---|---|
| 2024-01 | 39,9 | 140,2 | 100,3 |
| 2024-02 | 101,6 | 154,1 | 52,5 |
| 2024-03 | 151,3 | 188,2 | 36,9 |
| 2024-04 | 86,3 | 260,2 | 173,9 |
| 2024-05 | 42,8 | 325,2 | 282,3 |
| 2024-06 | 65,3 | 342,0 | 276,7 |
| 2024-07 | 10,0 | 411,4 | 401,4 |
| 2024-08 | 36,2 | 360,3 | 324,1 |
| 2024-09 | 83,9 | 265,2 | 181,3 |
| 2024-10 | 134,8 | 181,9 | 47,1 |

La saison sèche ressort nettement : le déficit passe de 36,9 mm en mars à
401,4 mm en juillet. Le cube complet contient 780 lignes (régions x mois).

## 13. Choix techniques et alternatives écartées

| Sujet | Choix retenu | Alternative écartée et raison |
|---|---|---|
| Journal d'événements | Kafka en mode KRaft | Zookeeper : un composant de plus à maintenir, inutile ici |
| Format du lac | Delta Lake | Parquet seul : pas d'écriture fiable en flux, pas d'historique |
| Architecture | Kappa | Lambda : deux logiques à maintenir, risque de divergence |
| Orchestration | Airflow, LocalExecutor | CeleryExecutor : plusieurs machines nécessaires, hors cadre du projet |
| Restitution | PostgreSQL de service | Lecture directe de Delta par Superset et Grafana : moins sûr, moins simple |
| Outils BI | Superset (métier) + Grafana (monitoring) | Un seul outil : chacun est plus à l'aise sur son rôle |
| Stockage | Volume local | MinIO et Hive Metastore : explicitement exclus par les consignes |
| Secrets | `.env` non versionné, `.env.example` fourni | Identifiants en dur dans le compose versionné : risque de fuite dans Git |
| Accès dashboards | Rôle `lecteur_bi` en lecture seule | Compte admin pour tous : trop de droits pour un simple lecteur |
| Suivi ML | MLflow local (SQLite) | Serveur de suivi distant : inutile sur un PC unique |

## 14. Reproductibilité et temps mesurés

| Opération | Temps mesuré | Comment |
|---|---|---|
| Démarrage des 8 services | 217 s | socle 27 s, spark 3 s, cdc+ml 3 s, airflow 134 s, bi 50 s |
| Contrôle des volumes | environ 40 s | `bash infra/spark/run.sh src/lakehouse/verification.py` |
| Pipeline Airflow complet | 21 min 54 s | `airflow dags test irrigationflow_pipeline 2025-12-01` |
| Suppression RGPD et propagation | 11 min 19 s | suppression, Bronze, Silver, Gold, export, vérification |
| Retour à l'état initial | 10 min 57 s | réinsertion, Gold, export, vérifications |
| Rejeu Kappa depuis Bronze (Gold et export) | 5 min 28 s puis 5 min 10 s | seuil 25 -> 40 mm -> 25 mm, sans aucun appel à Open-Meteo |
| Rejeu Kappa depuis Kafka (21 décembre) | backfill 214 s, Bronze 3 min 25 s, Gold 5 min 03 s, export 2 min 08 s | cache -> Kafka -> `lakehouse/replay`, seuil 40 mm |

Le téléchargement de la grille et le backfill des 5,36 millions de messages
n'ont pas été rejoués pendant ce test à froid : le cache local et les volumes
Kafka et Delta contenaient déjà les données. Toute la partie aval a été
rejouée depuis Bronze. Lors du rejeu Kafka du 21 décembre, le backfill a été
relancé depuis le cache et toute la chaîne a été rejouée dans
`lakehouse/replay` (le temps de Silver n'est pas fiable ce jour-là : une coupure
de l'outil a suspendu le job).

## 15. Limites

- **Quota Open-Meteo** : la grille complète de 60 points dépasse le quota
  quotidien gratuit. Le projet a été mené avec 56 points sur 60, soit 5,36 millions de
  messages ; le script reprend là où il s'est arrêté.
- **Résolution spatiale** : 60 points pour un pays entier, c'est grossier. Une
  parcelle est rattachée au point le plus proche, sans correction d'altitude.
- **Rétention Kafka** : la valeur par défaut (7 jours) a supprimé l'historique
  du 7 décembre avant le rejeu du 21 décembre. Un rejeu depuis Kafka exige donc
  une rétention plus longue, ou une réinjection depuis le cache local
  (démontrée le 21 décembre).
- **Spark local** : le parallélisme est limité aux cœurs de la machine, même si
  le code est écrit pour un cluster.
- **Données de parcelles fictives** : les noms, téléphones et surfaces sont
  générés ; le projet ne traite aucune donnée personnelle réelle.
- **Seuils ML** : 25 mm de déficit et 0,15 d'humidité du sol sont des choix de
  projet, à valider avec un agronome.
- **Volume** : 5,36 millions de messages restent modestes pour du Big Data ; le
  choix de Kafka et Spark se justifie par la architecture et le temps réel, pas
  par la taille brute.

## 16. Conclusion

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
