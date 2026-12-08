"""Crée un petit échantillon versionné à partir du cache de la grille.

But : garder dans Git quelques heures de données réelles pour que le dépôt
reste utilisable même sans retélécharger les 60 points (le cache complet,
lui, n'est pas versionné).

Lancement :
    py -3 src/ingestion/creer_echantillon.py
"""

import json
from pathlib import Path

RACINE = Path(__file__).resolve().parents[2]
CACHE = RACINE / "data" / "cache" / "grille"
SORTIE = RACINE / "data" / "sample" / "meteo_echantillon.json"
POINTS = ["P01", "P30", "P60"]
HEURES = 48


def main() -> None:
    echantillon = {}
    for point_id in POINTS:
        fichier = CACHE / f"{point_id}.json"
        if not fichier.exists():
            print(f"{point_id} absent du cache, ignore.")
            continue
        donnees = json.loads(fichier.read_text(encoding="utf-8"))
        donnees["hourly"] = {
            cle: valeurs[:HEURES] for cle, valeurs in donnees["hourly"].items()
        }
        echantillon[point_id] = donnees

    SORTIE.parent.mkdir(parents=True, exist_ok=True)
    SORTIE.write_text(json.dumps(echantillon, ensure_ascii=False, indent=1), encoding="utf-8")
    print(f"Echantillon ecrit : {SORTIE} ({SORTIE.stat().st_size // 1024} Ko)")


if __name__ == "__main__":
    main()
