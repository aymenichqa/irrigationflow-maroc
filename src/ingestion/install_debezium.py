"""Étape 5 : installation du connecteur Debezium sur la table parcelles.

Debezium tourne dans le conteneur Kafka Connect (profil cdc). Ce script
lui déclare la table à surveiller, puis vérifie que le connecteur est bien
en marche. Chaque changement de parcelle devient ensuite un message dans
le topic agri.parcelles.

Lancement (Debezium démarré) :
    py -3 src/ingestion/install_debezium.py
    py -3 src/ingestion/install_debezium.py --etat
    py -3 src/ingestion/install_debezium.py --supprimer
"""

import argparse
import json
import os
import time
from pathlib import Path

import requests

RACINE = Path(__file__).resolve().parents[2]
URL_CONNECT = os.getenv("DEBEZIUM_URL", "http://localhost:8084")
NOM_CONNECTEUR = "parcelles-connector"


def lire_env() -> None:
    fichier = RACINE / ".env"
    if not fichier.exists():
        return
    for ligne in fichier.read_text(encoding="utf-8").splitlines():
        ligne = ligne.strip()
        if not ligne or ligne.startswith("#") or "=" not in ligne:
            continue
        cle, valeur = ligne.split("=", 1)
        os.environ.setdefault(cle.strip(), valeur.strip())


def configuration() -> dict:
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": os.getenv("POSTGRES_USER", "irrigation"),
        "database.password": os.getenv("POSTGRES_PASSWORD", "change_me"),
        "database.dbname": os.getenv("POSTGRES_DB", "irrigationflow"),
        "topic.prefix": "agri",
        "table.include.list": "public.parcelles",
        "plugin.name": "pgoutput",
        "slot.name": "irrigationflow_parcelles",
        "publication.autocreate.mode": "filtered",
        # Debezium nomme le topic agri.public.parcelles : on le renomme
        # en agri.parcelles, le nom prévu dans l'architecture.
        "transforms": "route",
        "transforms.route.type": "org.apache.kafka.connect.transforms.RegexRouter",
        "transforms.route.regex": "agri\\.public\\.parcelles",
        "transforms.route.replacement": "agri.parcelles",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter.schemas.enable": "false",
        "decimal.handling.mode": "double",
        "tombstones.on.delete": "true",
    }


def attendre_connect(essais: int = 30) -> None:
    for essai in range(1, essais + 1):
        try:
            reponse = requests.get(f"{URL_CONNECT}/", timeout=5)
            if reponse.status_code == 200:
                print("Kafka Connect repond.")
                return
        except requests.RequestException:
            pass
        print(f"Kafka Connect pas encore pret ({essai}/{essais})...")
        time.sleep(3)
    raise RuntimeError("Kafka Connect ne repond pas sur " + URL_CONNECT)


def installer() -> None:
    attendre_connect()
    charge = {"name": NOM_CONNECTEUR, "config": configuration()}
    reponse = requests.put(
        f"{URL_CONNECT}/connectors/{NOM_CONNECTEUR}/config",
        json=configuration(),
        timeout=30,
    )
    if reponse.status_code not in (200, 201):
        raise RuntimeError(f"Creation du connecteur refusee : {reponse.status_code} {reponse.text}")
    print(f"Connecteur {NOM_CONNECTEUR} enregistre.")

    # On attend que la tâche passe en RUNNING avant de rendre la main.
    for _ in range(30):
        etat = requests.get(f"{URL_CONNECT}/connectors/{NOM_CONNECTEUR}/status", timeout=10).json()
        if etat.get("connector", {}).get("state") == "RUNNING" and all(
            t.get("state") == "RUNNING" for t in etat.get("tasks", [])
        ):
            print("Etat : RUNNING")
            print(json.dumps(etat, indent=2))
            return
        time.sleep(2)
    print("Le connecteur n'est pas encore RUNNING, voir l'etat ci-dessous.")
    print(json.dumps(requests.get(f"{URL_CONNECT}/connectors/{NOM_CONNECTEUR}/status", timeout=10).json(), indent=2))


def afficher_etat() -> None:
    reponse = requests.get(f"{URL_CONNECT}/connectors/{NOM_CONNECTEUR}/status", timeout=10)
    print(json.dumps(reponse.json(), indent=2))


def supprimer() -> None:
    reponse = requests.delete(f"{URL_CONNECT}/connectors/{NOM_CONNECTEUR}", timeout=30)
    print(f"Suppression : {reponse.status_code}")


def main() -> None:
    parseur = argparse.ArgumentParser(description="Connecteur Debezium des parcelles.")
    parseur.add_argument("--etat", action="store_true")
    parseur.add_argument("--supprimer", action="store_true")
    arguments = parseur.parse_args()

    lire_env()
    if arguments.etat:
        afficher_etat()
    elif arguments.supprimer:
        supprimer()
    else:
        installer()


if __name__ == "__main__":
    main()
