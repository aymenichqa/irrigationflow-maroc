"""Étape 4 : producteur temps réel, toutes les 15 minutes.

Le script interroge l'API de prévision Open-Meteo pour les 60 points de la
grille et publie les valeurs courantes dans le même topic meteo.raw que
l'historique. C'est le principe Kappa : un seul circuit, le flux live prend
simplement la suite du backfill.

Le script tourne en continu ; Ctrl+C pour l'arrêter.

Lancement :
    py -3 src/ingestion/live_meteo.py --once        # un seul tour, pour vérifier
    py -3 src/ingestion/live_meteo.py               # boucle de 15 minutes
"""

import argparse
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
from kafka import KafkaProducer

from grille_maroc import construire_grille

RACINE = Path(__file__).resolve().parents[2]
URL_API = "https://api.open-meteo.com/v1/forecast"

VARIABLES_COURANTES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "et0_fao_evapotranspiration",
    "soil_moisture_0_to_7cm",
]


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


def recuperer_courant(point: dict) -> dict:
    """Renvoie les valeurs courantes du point (repli sur la première heure prévue)."""
    parametres = {
        "latitude": point["latitude"],
        "longitude": point["longitude"],
        "current": ",".join(VARIABLES_COURANTES),
        "timezone": "Africa/Casablanca",
    }
    reponse = requests.get(URL_API, params=parametres, timeout=30)
    reponse.raise_for_status()
    return reponse.json()["current"]


def envoyer_tour(producteur: KafkaProducer, topic: str, grille: list[dict], pause: float) -> int:
    envoyes = 0
    for point in grille:
        try:
            courant = recuperer_courant(point)
        except Exception as erreur:  # noqa: BLE001 - un point en échec ne doit pas arrêter la boucle
            print(f"{point['point_id']} : echec ({erreur})")
            continue
        message = {
            "id": f"{point['point_id']}-live-{courant['time']}",
            "point_id": point["point_id"],
            "region": point["region"],
            "latitude": point["latitude"],
            "longitude": point["longitude"],
            "horodatage": courant["time"],
            "temperature_c": courant["temperature_2m"],
            "humidite_pct": courant["relative_humidity_2m"],
            "pluie_mm": courant["precipitation"],
            "vent_kmh": courant["wind_speed_10m"],
            "et0_mm": courant["et0_fao_evapotranspiration"],
            "humidite_sol": courant["soil_moisture_0_to_7cm"],
            "source": "live",
            "ingestion_ts": datetime.now(timezone.utc).isoformat(),
        }
        producteur.send(
            topic,
            key=point["point_id"].encode("utf-8"),
            value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
        )
        envoyes += 1
        time.sleep(pause)
    producteur.flush()
    return envoyes


def main() -> None:
    parseur = argparse.ArgumentParser(description="Flux meteo temps reel vers Kafka.")
    parseur.add_argument("--once", action="store_true", help="un seul tour puis sortie")
    parseur.add_argument("--intervalle", type=int, default=900, help="secondes entre deux tours")
    parseur.add_argument("--pause", type=float, default=0.3, help="pause entre deux points")
    arguments = parseur.parse_args()

    lire_env()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    topic = os.getenv("TOPIC_METEO", "meteo.raw")
    grille = construire_grille()

    producteur = KafkaProducer(
        bootstrap_servers=bootstrap,
        acks=1,
        linger_ms=50,
        batch_size=131072,
        compression_type="gzip",
        retries=5,
    )

    print(f"Flux live vers {topic} ({bootstrap}), {len(grille)} points")
    while True:
        debut = time.time()
        envoyes = envoyer_tour(producteur, topic, grille, arguments.pause)
        print(f"{datetime.now().strftime('%H:%M:%S')} : {envoyes} messages live envoyes")
        if arguments.once:
            break
        # On retire le temps déjà passé pour rester proche des 15 minutes.
        attente = max(5, arguments.intervalle - (time.time() - debut))
        print(f"Prochain tour dans {attente:.0f} s")
        time.sleep(attente)

    producteur.close()


if __name__ == "__main__":
    main()
