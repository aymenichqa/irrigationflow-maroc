"""Étape 3 : téléchargement de la grille météo historique du Maroc.

La grille compte 60 points terrestres : 18 viennent d'un premier rectangle
(10 latitudes x 6 longitudes), 42 ont été ajoutés sur un pas plus fin pour
remplacer ceux qui tombaient en mer ou en Algérie. Pour chaque point on télécharge une seule fois
les 11 années horaires de l'API d'archive Open-Meteo, puis on garde la
réponse en cache dans data/cache/grille/.

Le cache est indispensable : la démonstration ne doit jamais dépendre
d'une API externe en direct, et un nouveau téléchargement de 60 points
prendrait plusieurs minutes.

Lancement :
    py -3 src/ingestion/grille_maroc.py              # toute la grille
    py -3 src/ingestion/grille_maroc.py --limit 2    # test sur 2 points
"""

import argparse
import json
import time
from pathlib import Path

import requests

# Bornes du rectangle qui contient la grille.
LATITUDE_MIN = 27.6
LATITUDE_MAX = 35.8
LONGITUDE_MIN = -13.0
LONGITUDE_MAX = -1.0
NOMBRE_LATITUDES = 10
NOMBRE_LONGITUDES = 6

DATE_DEBUT = "2015-01-01"
DATE_FIN = "2025-11-30"

VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "et0_fao_evapotranspiration",
    "soil_moisture_0_to_7cm",
]

# Centres approximatifs des régions, pour rattacher chaque point à une région.
# C'est une approximation utile pour les agrégats : le point de grille le plus
# proche d'un centre porte le nom de la région.
REGIONS = [
    ("Tanger-Tetouan-Al Hoceima", 35.2, -5.4),
    ("Oriental", 34.0, -2.5),
    ("Fes-Meknes", 34.0, -5.0),
    ("Rabat-Sale-Kenitra", 34.0, -6.6),
    ("Beni Mellal-Khenifra", 32.4, -6.4),
    ("Casablanca-Settat", 33.2, -7.5),
    ("Marrakech-Safi", 31.6, -8.0),
    ("Draa-Tafilalet", 31.0, -5.0),
    ("Souss-Massa", 30.4, -9.0),
    ("Guelmim-Oued Noun", 29.0, -10.0),
    ("Laayoune-Sakia El Hamra", 27.9, -12.5),
    ("Dakhla-Oued Ed Dahab", 23.7, -15.9),
]

# Le rectangle déborde du pays : sur les 60 points, 23 tombent en mer (altitude
# 0, humidité du sol toujours nulle) et 19 en Algérie. On ne garde que les 18
# points placés dans une région marocaine, avec leur région réelle (contrôle
# fait le 22/12/2026 : altitude Open-Meteo et géocodage OpenStreetMap).
REGIONS_DES_POINTS = {
    "P01": "Laayoune-Sakia El Hamra",
    "P02": "Laayoune-Sakia El Hamra",
    "P08": "Guelmim-Oued Noun",
    "P15": "Souss-Massa",
    "P21": "Souss-Massa",
    "P22": "Draa-Tafilalet",
    "P27": "Marrakech-Safi",
    "P28": "Draa-Tafilalet",
    "P33": "Marrakech-Safi",
    "P34": "Beni Mellal-Khenifra",
    "P35": "Oriental",
    "P39": "Casablanca-Settat",
    "P40": "Beni Mellal-Khenifra",
    "P41": "Oriental",
    "P46": "Rabat-Sale-Kenitra",
    "P47": "Oriental",
    "P52": "Rabat-Sale-Kenitra",
    "P53": "Oriental",
}

# Points ajoutés sur un maillage deux fois plus fin (0,46° x 1,2°), pour couvrir
# les régions avec 60 points terrestres. Même contrôle que ci-dessus.
POINTS_AJOUTES = [
    ("P61", 27.6, -9.4, "Guelmim-Oued Noun"),
    ("P62", 28.0556, -11.8, "Laayoune-Sakia El Hamra"),
    ("P63", 28.0556, -9.4, "Guelmim-Oued Noun"),
    ("P64", 28.9667, -10.6, "Guelmim-Oued Noun"),
    ("P65", 28.9667, -9.4, "Guelmim-Oued Noun"),
    ("P66", 29.4222, -9.4, "Guelmim-Oued Noun"),
    ("P67", 29.8778, -9.4, "Souss-Massa"),
    ("P68", 30.3333, -9.4, "Souss-Massa"),
    ("P69", 30.7889, -9.4, "Souss-Massa"),
    ("P70", 30.7889, -8.2, "Souss-Massa"),
    ("P71", 30.7889, -5.8, "Draa-Tafilalet"),
    ("P72", 31.2444, -9.4, "Marrakech-Safi"),
    ("P73", 31.2444, -7.0, "Draa-Tafilalet"),
    ("P74", 31.7, -9.4, "Marrakech-Safi"),
    ("P75", 31.7, -8.2, "Marrakech-Safi"),
    ("P76", 31.7, -7.0, "Beni Mellal-Khenifra"),
    ("P77", 31.7, -5.8, "Draa-Tafilalet"),
    ("P78", 31.7, -4.6, "Draa-Tafilalet"),
    ("P79", 32.1556, -7.0, "Beni Mellal-Khenifra"),
    ("P80", 32.1556, -2.2, "Oriental"),
    ("P81", 32.6111, -8.2, "Casablanca-Settat"),
    ("P82", 32.6111, -7.0, "Casablanca-Settat"),
    ("P83", 32.6111, -5.8, "Beni Mellal-Khenifra"),
    ("P84", 32.6111, -4.6, "Draa-Tafilalet"),
    ("P85", 32.6111, -3.4, "Oriental"),
    ("P86", 33.0667, -7.0, "Casablanca-Settat"),
    ("P87", 33.0667, -4.6, "Fes-Meknes"),
    ("P88", 33.0667, -2.2, "Oriental"),
    ("P89", 33.5222, -7.0, "Casablanca-Settat"),
    ("P90", 33.5222, -5.8, "Rabat-Sale-Kenitra"),
    ("P91", 33.5222, -4.6, "Fes-Meknes"),
    ("P92", 33.5222, -3.4, "Fes-Meknes"),
    ("P93", 33.5222, -2.2, "Oriental"),
    ("P94", 33.9778, -4.6, "Fes-Meknes"),
    ("P95", 33.9778, -2.2, "Oriental"),
    ("P96", 34.4333, -5.8, "Rabat-Sale-Kenitra"),
    ("P97", 34.4333, -4.6, "Fes-Meknes"),
    ("P98", 34.4333, -3.4, "Oriental"),
    ("P99", 34.4333, -2.2, "Oriental"),
    ("P100", 34.8889, -4.6, "Tanger-Tetouan-Al Hoceima"),
    ("P101", 34.8889, -2.2, "Oriental"),
    ("P102", 35.3444, -5.8, "Tanger-Tetouan-Al Hoceima"),
]
REGIONS_DES_POINTS.update({point[0]: point[3] for point in POINTS_AJOUTES})

URL_API = "https://archive-api.open-meteo.com/v1/archive"

RACINE = Path(__file__).resolve().parents[2]
DOSSIER_CACHE = RACINE / "data" / "cache" / "grille"


def region_la_plus_proche(latitude: float, longitude: float) -> str:
    """Renvoie le nom de la région dont le centre est le plus proche du point."""
    return min(
        REGIONS,
        key=lambda region: (region[1] - latitude) ** 2 + (region[2] - longitude) ** 2,
    )[0]


def construire_grille(complete: bool = False) -> list[dict]:
    """Construit les 60 points terrestres de la grille.

    Les 18 points gardés du rectangle viennent en premier, puis les 42 ajoutés.
    Avec complete=True, on obtient le rectangle d'origine (P01..P60), qui ne
    sert plus qu'à la génération reproductible des parcelles.
    """
    points = []
    numero = 1
    for i in range(NOMBRE_LATITUDES):
        latitude = LATITUDE_MIN + (LATITUDE_MAX - LATITUDE_MIN) * i / (NOMBRE_LATITUDES - 1)
        for j in range(NOMBRE_LONGITUDES):
            longitude = LONGITUDE_MIN + (LONGITUDE_MAX - LONGITUDE_MIN) * j / (NOMBRE_LONGITUDES - 1)
            points.append({
                "point_id": f"P{numero:02d}",
                "latitude": round(latitude, 4),
                "longitude": round(longitude, 4),
                "region": REGIONS_DES_POINTS.get(
                    f"P{numero:02d}", region_la_plus_proche(latitude, longitude)
                ),
            })
            numero += 1
    if complete:
        return points
    gardes = [point for point in points if point["point_id"] in REGIONS_DES_POINTS]
    ajoutes = [
        {"point_id": identifiant, "latitude": latitude, "longitude": longitude, "region": region}
        for identifiant, latitude, longitude, region in POINTS_AJOUTES
    ]
    return gardes + ajoutes


def chemin_cache(point: dict) -> Path:
    return DOSSIER_CACHE / f"{point['point_id']}.json"


def telecharger_point(point: dict) -> dict:
    """Interroge l'API d'archive pour un point et renvoie la réponse brute."""
    parametres = {
        "latitude": point["latitude"],
        "longitude": point["longitude"],
        "start_date": DATE_DEBUT,
        "end_date": DATE_FIN,
        "hourly": ",".join(VARIABLES),
        "timezone": "Africa/Casablanca",
    }
    reponse = requests.get(URL_API, params=parametres, timeout=120)
    reponse.raise_for_status()
    return reponse.json()


def charger_ou_telecharger(point: dict, force: bool = False) -> dict:
    """Lit le cache du point, ou le télécharge avec quelques tentatives."""
    fichier = chemin_cache(point)
    if fichier.exists() and not force:
        print(f"{point['point_id']} : cache deja present")
        return json.loads(fichier.read_text(encoding="utf-8"))

    # L'API limite le volume de calcul par minute (600 unités). Un point de
    # 11 ans sur 6 variables consomme une bonne part de ce quota : en cas de
    # réponse 429, on attend la fin de la fenêtre indiquée par l'API.
    for essai in range(1, 9):
        try:
            print(f"{point['point_id']} : telechargement (essai {essai})")
            reponse = requests.get(
                URL_API,
                params={
                    "latitude": point["latitude"],
                    "longitude": point["longitude"],
                    "start_date": DATE_DEBUT,
                    "end_date": DATE_FIN,
                    "hourly": ",".join(VARIABLES),
                    "timezone": "Africa/Casablanca",
                },
                timeout=180,
            )
            if reponse.status_code == 429:
                reset = reponse.headers.get("X-RateLimit-Reset")
                if reset and reset.isdigit():
                    attente = max(10, int(reset) - int(time.time()) + 2)
                else:
                    attente = 60
                attente = min(attente, 130)
                print(f"{point['point_id']} : quota atteint, attente de {attente} s")
                time.sleep(attente)
                continue
            reponse.raise_for_status()
            donnees = reponse.json()
            fichier.parent.mkdir(parents=True, exist_ok=True)
            fichier.write_text(json.dumps(donnees), encoding="utf-8")
            print(f"{point['point_id']} : cache ecrit ({fichier.stat().st_size // 1024} Ko)")
            return donnees
        except Exception as erreur:  # noqa: BLE001 - on veut afficher l'erreur et réessayer
            print(f"{point['point_id']} : echec ({erreur})")
            if essai == 8:
                raise
            time.sleep(15 * essai)

    raise RuntimeError(f"Impossible de telecharger {point['point_id']}")


def main() -> None:
    parseur = argparse.ArgumentParser(description="Telechargement de la grille meteo du Maroc.")
    parseur.add_argument("--limit", type=int, default=0, help="ne traiter que les N premiers points")
    parseur.add_argument("--force", action="store_true", help="retélécharger même si le cache existe")
    # 20 s entre deux points : 60 points tiennent en une vingtaine de minutes
    # tout en restant sous la limite de 600 unités par minute de l'API.
    # 130 s entre deux points : la limite horaire (5 000 appels pondérés)
    # est plus contraignante que la limite minute. Un point coûte ~170 unités.
    parseur.add_argument("--pause", type=float, default=130.0, help="pauses entre appels API (secondes)")
    arguments = parseur.parse_args()

    # On ne redessine pas la grille : elle est déterministe.
    grille = construire_grille()
    if arguments.limit:
        grille = grille[: arguments.limit]

    print(f"Grille : {len(grille)} point(s), du {DATE_DEBUT} au {DATE_FIN}", flush=True)
    heures = 0
    for point in grille:
        deja_en_cache = chemin_cache(point).exists() and not arguments.force
        donnees = charger_ou_telecharger(point, force=arguments.force)
        heures += len(donnees["hourly"]["time"])
        # La pause ne s'applique qu'aux vrais appels API, pas aux points déjà
        # en cache : une reprise ne doit pas attendre pour rien.
        if not deja_en_cache:
            time.sleep(arguments.pause)

    print()
    print(f"Points traites      : {len(grille)}")
    print(f"Heures par point    : {heures // len(grille)}")
    print(f"Lignes au total     : {heures}")
    print(f"Dossier de cache    : {DOSSIER_CACHE}")


if __name__ == "__main__":
    main()
