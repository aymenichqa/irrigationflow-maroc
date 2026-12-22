"""Étape 4 : producteur météo live vers Kafka (topic dédié meteo.live).

Chaque exécution interroge l'API de prévision Open-Meteo pour les 60 points
de la grille et publie deux types de messages dans meteo.live :
  - les mesures horaires (source live), du dernier jour déjà publié jusqu'à
    aujourd'hui ;
  - les cumuls journaliers prévus pour les 7 jours suivants
    (source prevision), pour appliquer la règle métier sur la prévision.

Deux modes :
  --amorcer : publie les 31 derniers jours (J-30 -> J) pour amorcer la table
              Bronze live, plus la prévision à 7 jours ;
  --once    : publie les jours manquants, la journée en cours et la prévision.

Rattrapage automatique : le dernier jour publié pour chaque point est gardé
dans lakehouse/etat_live.json. Après une coupure du PC ou une erreur sur un
point, l'exécution suivante republie tout ce qui manque (31 jours au plus).
Sans ce fichier ou sans table Bronze live, tout est réamorcé.

Le DAG Airflow irrigationflow_live appelle ce script toutes les heures.
Lancement manuel depuis le PC :
    py -3 src/ingestion/live_meteo.py --once
    py -3 src/ingestion/live_meteo.py --amorcer
"""

import argparse
import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo, reset_tzpath

import requests
from kafka import KafkaProducer

from grille_maroc import construire_grille

# Le Maroc est passé à l'heure GMT toute l'année en 2026. Les fuseaux du système
# (image Spark) sont plus anciens : on prend ceux du paquet Python tzdata.
reset_tzpath(to=[])

RACINE = Path(__file__).resolve().parents[2]
URL_API = "https://api.open-meteo.com/v1/forecast"

VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "et0_fao_evapotranspiration",
    "soil_moisture_0_to_7cm",
]

PAUSE_API = 0.25
JOURS_AMORCAGE = 30
ESSAIS_API = 5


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


def date_locale() -> str:
    return datetime.now(ZoneInfo("Africa/Casablanca")).strftime("%Y-%m-%d")


def recuperer_point(point: dict, jours_passes: int) -> dict:
    """Interroge Open-Meteo pour un point (heures passées, jour et prévision)."""
    parametres = {
        "latitude": point["latitude"],
        "longitude": point["longitude"],
        "hourly": ",".join(VARIABLES),
        "past_days": jours_passes,
        "forecast_days": 8,
        "timezone": "Africa/Casablanca",
    }
    for essai in range(1, ESSAIS_API + 1):
        try:
            reponse = requests.get(URL_API, params=parametres, timeout=30)
            # Quota atteint ou panne passagère du serveur : on réessaie.
            if reponse.status_code == 429 or reponse.status_code >= 500:
                motif = f"code {reponse.status_code}"
                attente = 30 if reponse.status_code == 429 else 3 * essai
            else:
                reponse.raise_for_status()
                return reponse.json()
        except (requests.ConnectionError, requests.Timeout) as erreur:
            motif = type(erreur).__name__
            attente = 3 * essai
        print(f"{point['point_id']} : {motif}, essai {essai}/{ESSAIS_API}")
        if essai < ESSAIS_API:
            time.sleep(attente)
    raise RuntimeError(f"Impossible d'interroger Open-Meteo pour {point['point_id']}")


def lire_etat(fichier: Path) -> dict:
    """Dernier jour publié pour chaque point (vide si absent ou illisible)."""
    try:
        return json.loads(fichier.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}


def premier_jour_a_publier(dernier: str | None, date_jour: str) -> str:
    """On reprend au dernier jour publié, pour remplacer aussi ses prévisions."""
    plus_ancien = (
        datetime.strptime(date_jour, "%Y-%m-%d").date() - timedelta(days=JOURS_AMORCAGE)
    ).isoformat()
    return min(max(dernier or plus_ancien, plus_ancien), date_jour)


def messages_du_point(point: dict, reponse: dict, date_jour: str, debut: str, ingestion_ts: str):
    """Construit les messages horaires (live) et journaliers (prevision)."""
    horaire = reponse["hourly"]
    temps = horaire["time"]
    base = datetime.strptime(date_jour, "%Y-%m-%d").date()
    fin = date_jour
    jours_futurs = {(base + timedelta(days=k)).isoformat() for k in range(1, 8)}
    blocs: dict[str, dict[str, list[float]]] = {}

    for index, horodatage in enumerate(temps):
        jour = horodatage[:10]
        valeurs = {variable: horaire[variable][index] for variable in VARIABLES}

        if debut <= jour <= fin:
            if any(valeurs[variable] is None for variable in VARIABLES):
                continue
            yield {
                "id": f"{point['point_id']}-live-{horodatage}",
                "point_id": point["point_id"],
                "region": point["region"],
                "latitude": point["latitude"],
                "longitude": point["longitude"],
                "horodatage": horodatage,
                "temperature_c": valeurs["temperature_2m"],
                "humidite_pct": valeurs["relative_humidity_2m"],
                "pluie_mm": valeurs["precipitation"],
                "vent_kmh": valeurs["wind_speed_10m"],
                "et0_mm": valeurs["et0_fao_evapotranspiration"],
                "humidite_sol": valeurs["soil_moisture_0_to_7cm"],
                "source": "live",
                "ingestion_ts": ingestion_ts,
            }

        if jour in jours_futurs:
            entree = blocs.setdefault(jour, {variable: [] for variable in VARIABLES})
            for variable in VARIABLES:
                if valeurs[variable] is not None:
                    entree[variable].append(valeurs[variable])

    for jour in sorted(blocs):
        valeurs = blocs[jour]
        if not valeurs["temperature_2m"]:
            continue
        yield {
            "id": f"{point['point_id']}-prevision-{jour}",
            "point_id": point["point_id"],
            "region": point["region"],
            "latitude": point["latitude"],
            "longitude": point["longitude"],
            "horodatage": f"{jour}T00:00",
            "temperature_c": round(sum(valeurs["temperature_2m"]) / len(valeurs["temperature_2m"]), 2),
            "humidite_pct": round(sum(valeurs["relative_humidity_2m"]) / len(valeurs["relative_humidity_2m"]), 2),
            "pluie_mm": round(sum(valeurs["precipitation"]), 2),
            "vent_kmh": round(sum(valeurs["wind_speed_10m"]) / len(valeurs["wind_speed_10m"]), 2),
            "et0_mm": round(sum(valeurs["et0_fao_evapotranspiration"]), 2),
            "humidite_sol": round(sum(valeurs["soil_moisture_0_to_7cm"]) / len(valeurs["soil_moisture_0_to_7cm"]), 4),
            "source": "prevision",
            "ingestion_ts": ingestion_ts,
        }


def main() -> int:
    parseur = argparse.ArgumentParser(description="Flux meteo live vers Kafka.")
    parseur.add_argument("--once", action="store_true", help="une seule passe (comportement par defaut)")
    parseur.add_argument("--amorcer", action="store_true", help="republier les 31 derniers jours")
    arguments = parseur.parse_args()

    lire_env()
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    topic = os.getenv("TOPIC_METEO_LIVE", "meteo.live")
    lakehouse = Path(os.getenv("LAKEHOUSE_PATH", str(RACINE / "lakehouse")))
    bronze_live = lakehouse / "bronze" / "live_meteo"

    fichier_etat = lakehouse / "etat_live.json"
    etat = {} if arguments.amorcer or not bronze_live.exists() else lire_etat(fichier_etat)
    if not etat:
        print("Amorcage : publication des 31 derniers jours.")

    grille = construire_grille()
    producteur = KafkaProducer(
        bootstrap_servers=bootstrap,
        acks=1,
        linger_ms=50,
        batch_size=131072,
        compression_type="gzip",
        retries=5,
    )

    date_jour = date_locale()
    ingestion_ts = datetime.now(timezone.utc).isoformat()
    print(f"Flux live vers {topic} ({bootstrap}), {len(grille)} points, date {date_jour}")

    horaires = 0
    previsions = 0
    points_ok = 0
    echecs = []
    nouvel_etat = dict(etat)
    for point in grille:
        try:
            debut = premier_jour_a_publier(etat.get(point["point_id"]), date_jour)
            ecart = (datetime.fromisoformat(date_jour) - datetime.fromisoformat(debut)).days
            reponse = recuperer_point(point, ecart + 1)
            for message in messages_du_point(point, reponse, date_jour, debut, ingestion_ts):
                producteur.send(
                    topic,
                    key=point["point_id"].encode("utf-8"),
                    value=json.dumps(message, ensure_ascii=False).encode("utf-8"),
                )
                if message["source"] == "live":
                    horaires += 1
                else:
                    previsions += 1
            points_ok += 1
            nouvel_etat[point["point_id"]] = date_jour
        except Exception as erreur:  # noqa: BLE001 - un point en echec ne bloque pas le reste
            print(f"{point['point_id']} : echec ({erreur})")
            echecs.append(point["point_id"])
        time.sleep(PAUSE_API)

    producteur.flush()
    producteur.close()
    # L'état n'avance qu'une fois les messages acceptés par Kafka.
    fichier_etat.write_text(json.dumps(nouvel_etat, indent=2), encoding="utf-8")

    print(f"Points reussis : {points_ok} / {len(grille)} (echecs : {len(echecs)})")
    print(f"Messages horaires live publies : {horaires}")
    print(f"Messages journaliers prevision publies : {previsions}")
    if echecs:
        print(f"Points en echec : {', '.join(echecs)}")
    return 0 if points_ok else 1


if __name__ == "__main__":
    sys.exit(main())
