"""
Étape 1 : test de l'API d'archive Open-Meteo sur UNE ville (Casablanca) sur un mois.

But : vérifier qu'on récupère bien les variables météo prévues par le projet,
sous une forme propre, avant de passer à la grille complète du Maroc.

Le résultat est mis en cache dans data/cache/ : si le fichier existe déjà,
le script le relit sans appeler Internet. La démonstration ne dépend donc
jamais d'une API externe en direct.
"""

import json
from pathlib import Path

import pandas as pd
import requests

# Casablanca
LATITUDE = 33.5731
LONGITUDE = -7.5898
VILLE = "casablanca"

# Un mois complet
DATE_DEBUT = "2025-11-01"
DATE_FIN = "2025-11-30"

# Les six variables du projet (une par grandeur utile au calcul du stress hydrique)
VARIABLES = [
    "temperature_2m",               # température à 2 m, en °C
    "relative_humidity_2m",         # humidité relative, en %
    "precipitation",                # précipitations, en mm
    "wind_speed_10m",               # vent à 10 m, en km/h
    "et0_fao_evapotranspiration",   # évapotranspiration de référence, en mm
    "soil_moisture_0_to_7cm",       # humidité du sol en surface, en m3/m3
]

URL_API = "https://archive-api.open-meteo.com/v1/archive"

# Racine du projet (le script est dans src/ingestion/)
RACINE = Path(__file__).resolve().parents[2]
FICHIER_CACHE = RACINE / "data" / "cache" / f"{VILLE}_{DATE_DEBUT}_{DATE_FIN}.json"


def telecharger() -> dict:
    """Interroge l'API d'archive et renvoie la réponse brute."""
    parametres = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": DATE_DEBUT,
        "end_date": DATE_FIN,
        "hourly": ",".join(VARIABLES),
        "timezone": "Africa/Casablanca",
    }
    reponse = requests.get(URL_API, params=parametres, timeout=30)
    reponse.raise_for_status()  # lève une erreur si l'API répond par un code d'échec
    return reponse.json()


def charger_ou_telecharger() -> dict:
    """Utilise le cache local s'il existe, sinon télécharge puis met en cache."""
    if FICHIER_CACHE.exists():
        print(f"Lecture du cache : {FICHIER_CACHE}")
        return json.loads(FICHIER_CACHE.read_text(encoding="utf-8"))

    print(f"Téléchargement depuis Open-Meteo : {VILLE}, {DATE_DEBUT} au {DATE_FIN}")
    donnees = telecharger()

    FICHIER_CACHE.parent.mkdir(parents=True, exist_ok=True)
    FICHIER_CACHE.write_text(json.dumps(donnees), encoding="utf-8")
    print(f"Cache écrit : {FICHIER_CACHE}")
    return donnees


def en_tableau(donnees: dict) -> pd.DataFrame:
    """Transforme la réponse JSON (une liste par variable) en tableau lisible."""
    tableau = pd.DataFrame(donnees["hourly"])
    # La colonne "time" devient un vrai type date plutôt qu'une chaîne de caractères
    tableau["time"] = pd.to_datetime(tableau["time"])

    # Noms de colonnes en français, plus simples à lire à l'oral
    tableau = tableau.rename(columns={
        "time": "horodatage",
        "temperature_2m": "temperature_c",
        "relative_humidity_2m": "humidite_pct",
        "precipitation": "pluie_mm",
        "wind_speed_10m": "vent_kmh",
        "et0_fao_evapotranspiration": "et0_mm",
        "soil_moisture_0_to_7cm": "humidite_sol",
    })
    return tableau


def main() -> None:
    donnees = charger_ou_telecharger()
    tableau = en_tableau(donnees)

    print()
    print(f"Ville : {VILLE} ({donnees['latitude']}, {donnees['longitude']})")
    print(f"Dimensions : {tableau.shape[0]} heures x {tableau.shape[1]} colonnes")
    print(f"Valeurs manquantes : {int(tableau.isna().sum().sum())}")
    print()
    print("5 premières lignes :")
    print(tableau.head(5).to_string(index=False))


if __name__ == "__main__":
    main()
