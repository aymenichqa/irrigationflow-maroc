# Infrastructure locale

Tout tourne avec Docker Compose, sur un seul ordinateur. Le fichier `.env` à la racine fournit les identifiants et les ports.

## Démarrage

```bash
cp .env.example .env          # une seule fois, puis ajuster si besoin
docker compose --env-file .env -f infra/docker-compose.yml up -d
docker compose --env-file .env -f infra/docker-compose.yml ps
```

Les deux conteneurs doivent apparaître avec l'état `healthy` (cela peut prendre une trentaine de secondes au premier lancement, le temps que Kafka formate son journal).

Arrêt (les données sont conservées) :

```bash
docker compose --env-file .env -f infra/docker-compose.yml down
```

Arrêt **avec** suppression des volumes (repartir de zéro, tout est perdu) :

```bash
docker compose --env-file .env -f infra/docker-compose.yml down -v
```

## Services

| Service | Image | Port sur le PC | Rôle |
|---|---|---|---|
| `kafka` | `apache/kafka:3.9.0` | 9092 | journal d'événements, mode KRaft (pas de Zookeeper) |
| `postgres` | `postgres:16-alpine` | 5433 | parcelles (source CDC) puis base de service pour les dashboards |

Le port 5433 est volontaire : un PostgreSQL est déjà installé sur cette machine et occupe 5432.

## Kafka : deux adresses pour le même courtier

Kafka ne donne pas une adresse fixe : il renvoie au client l'adresse annoncée dans `KAFKA_ADVERTISED_LISTENERS`. On déclare donc des canaux nommés :

- `EXTERNAL` sur `localhost:9092` : pour nos scripts Python lancés sur le PC ;
- `INTERNAL` sur `kafka:29092` : pour les conteneurs (Spark à l'étape 6, Debezium à l'étape 5), qui ne peuvent pas joindre `localhost` ;
- `CONTROLLER` sur `kafka:9093` : canal interne de coordination, jamais utilisé par nos clients.

Ce troisième canal est annoncé lui aussi parce que Kafka 3.9 refuse de démarrer si un canal déclaré dans `KAFKA_LISTENERS` n'a pas d'adresse annoncée : il garderait alors `0.0.0.0`, une adresse que les clients ne peuvent pas joindre.

Un script lancé sur le PC utilise `localhost:9092` ; un job lancé dans un conteneur utilisera `kafka:29092`. C'est pour cette raison que Spark et Debezium n'auront pas besoin de modifier la configuration plus tard.

## Profils

Les services sont rangés dans des profils pour économiser la mémoire. `.env` contient `COMPOSE_PROFILES=core`, donc la commande simple ne démarre que le socle. Pour un autre profil une fois qu'il existera :

```bash
docker compose --env-file .env -f infra/docker-compose.yml --profile spark up -d
```

## Vérifications utiles

```bash
# Kafka répond et liste les topics
# (la commande passe par bash : sous Git Bash, un chemin absolu comme
#  /opt/kafka/bin/... serait sinon transformé en chemin Windows)
docker exec irrigationflow-kafka bash -c "cd /opt/kafka/bin && ./kafka-topics.sh --bootstrap-server localhost:9092 --list"

# PostgreSQL accepte les connexions
docker exec irrigationflow-postgres pg_isready -U irrigation -d irrigationflow

# Le réglage nécessaire à Debezium est bien pris en compte
docker exec irrigationflow-postgres psql -U irrigation -d irrigationflow -c "SHOW wal_level;"
```

La dernière commande doit répondre `logical`.

Pour compter les messages d'un topic (utile aux étapes 3 et 4) :

```bash
docker exec irrigationflow-kafka bash -c "cd /opt/kafka/bin && ./kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic meteo.raw"
```

La sortie `meteo.raw:0:2` se lit : partition 0, 2 messages au total.

## En cas de problème

- `port is already allocated` : vérifier avec `netstat -ano | grep :PORT` puis changer le port côté PC dans `docker-compose.yml`.
- Kafka reste `starting` longtemps : c'est normal au premier démarrage (formatage du journal). Attendre, puis `docker logs irrigationflow-kafka`.
- Après une modification de `docker-compose.yml`, relancer `docker compose --env-file .env -f infra/docker-compose.yml up -d` : Compose ne recrée que ce qui a changé.
