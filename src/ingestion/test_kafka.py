"""Vérification minimale du circuit Kafka (étape 2).

Le script fait trois choses, dans l'ordre :
  1. il s'assure que le topic meteo.raw existe ;
  2. il y écrit une mesure d'exemple ;
  3. il relit le topic depuis le début et réaffiche ce message.

Si le message relu est bien celui qu'on a envoyé, le circuit producteur ->
Kafka -> consommateur fonctionne. C'est la base sur laquelle s'appuiera le
producteur de l'étape 3.

Lancement :
    py -3 src/ingestion/test_kafka.py
"""

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

RACINE = Path(__file__).resolve().parents[2]


def lire_env():
    """Charge le fichier .env de la racine sans dépendance supplémentaire.

    Les variables déjà présentes dans l'environnement du système gardent la
    priorité : on ne veut pas écraser une configuration choisie au lancement.
    """
    fichier = RACINE / ".env"
    if not fichier.exists():
        return
    for ligne in fichier.read_text(encoding="utf-8").splitlines():
        ligne = ligne.strip()
        if not ligne or ligne.startswith("#") or "=" not in ligne:
            continue
        cle, valeur = ligne.split("=", 1)
        os.environ.setdefault(cle.strip(), valeur.strip())


def creer_topic(bootstrap, topic, partitions=1):
    """Crée le topic s'il n'existe pas encore (un seul courtier, une réplique)."""
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="test-etape-2")
    try:
        admin.create_topics([NewTopic(name=topic, num_partitions=partitions, replication_factor=1)])
        print(f"Topic cree : {topic}")
    except TopicAlreadyExistsError:
        print(f"Topic deja present : {topic}")
    finally:
        admin.close()


def envoyer(bootstrap, topic, message):
    """Écrit un message et renvoie sa partition et son décalage (offset)."""
    producteur = KafkaProducer(bootstrap_servers=bootstrap)
    # Kafka transporte des octets : on convertit le dictionnaire en texte JSON.
    # send() est asynchrone : flush() force l'envoi et remonte les erreurs.
    futur = producteur.send(
        topic,
        key=message["ville"].encode("utf-8"),
        value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
    )
    resultat = futur.get(timeout=15)
    producteur.flush()
    producteur.close()
    return resultat.partition, resultat.offset


def relire(bootstrap, topic, identifiant, timeout_ms=10000):
    """Relit le topic depuis le début et renvoie le message d'identifiant donné."""
    consommateur = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap,
        auto_offset_reset="earliest",  # on veut revoir l'historique du topic
        enable_auto_commit=False,      # un test ne laisse pas de trace de consommation
        consumer_timeout_ms=timeout_ms,
        group_id=f"test-etape-2-{datetime.now().strftime('%Y%m%d%H%M%S')}",
    )
    try:
        for enregistrement in consommateur:
            valeur = json.loads(enregistrement.value.decode("utf-8"))
            if valeur.get("id") == identifiant:
                return valeur, enregistrement.partition, enregistrement.offset
    finally:
        consommateur.close()
    return None, None, None


def main():
    lire_env()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    topic = os.getenv("TOPIC_METEO", "meteo.raw")
    print(f"Courtier Kafka : {bootstrap}")
    print(f"Topic          : {topic}")

    # Un identifiant unique par exécution : on relit ainsi le bon message,
    # même si le topic contient déjà les messages d'un essai précédent.
    identifiant = f"test-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%f')}"
    message = {
        "id": identifiant,
        "ville": "Casablanca",
        "horodatage": datetime.now(timezone.utc).isoformat(),
        "temperature_2m": 21.4,
        "precipitations": 0.0,
        "source": "test-etape-2",
    }

    creer_topic(bootstrap, topic)
    partition, offset = envoyer(bootstrap, topic, message)
    print(f"Message envoye  : partition {partition}, offset {offset}")

    relu, partition_relue, offset_relu = relire(bootstrap, topic, identifiant)
    if relu is None:
        print("ECHEC : le message n'a pas ete relu dans le topic.")
        sys.exit(1)

    print(f"Message relu    : partition {partition_relue}, offset {offset_relu}")
    print(json.dumps(relu, ensure_ascii=False, indent=2))
    print("OK : le message envoye est bien revenu par Kafka.")


if __name__ == "__main__":
    main()
