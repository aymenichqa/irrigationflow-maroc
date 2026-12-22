"""Étape 5 : table PostgreSQL des parcelles et exploitants (données fictives).

Chaque parcelle est rattachée au point de grille météo le plus proche.
La table est la source du CDC : Debezium transforme chaque insertion,
modification ou suppression en message Kafka dans agri.parcelles.

Les noms et téléphones sont inventés : ils servent uniquement à montrer
la pseudonymisation et le droit à l'effacement.

Lancement :
    py -3 src/ingestion/parcelles.py --reset
    py -3 src/ingestion/parcelles.py --modifier
    py -3 src/ingestion/parcelles.py --recaler
"""

import argparse
import os
import random
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values

from grille_maroc import construire_grille

RACINE = Path(__file__).resolve().parents[2]

PRENOMS = [
    "Mohamed", "Ahmed", "Rachid", "Fatima", "Khadija", "Hassan", "Youssef",
    "Amina", "Omar", "Said", "Naima", "Abdellah", "Salma", "Brahim", "Imane",
    "Mustapha", "Latifa", "Hamid", "Zineb", "Driss",
]
NOMS = [
    "El Amrani", "Benali", "Ouazzani", "Bouchra", "Tazi", "Alaoui", "Idrissi",
    "Chraibi", "Berrada", "Fassi", "El Mansouri", "Sbai", "Lahlou", "Bennani",
    "El Idrissi", "Rahmani", "Kabbaj", "Moutaoukil", "Naciri", "Zeroual",
]
CULTURES = ["Olivier", "Agrumes", "Maraichage", "Ble tendre", "Dattier", "Vigne"]

SQL_TABLE = """
CREATE TABLE IF NOT EXISTS parcelles (
    id           SERIAL PRIMARY KEY,
    nom_exploitant TEXT NOT NULL,
    telephone    TEXT NOT NULL,
    latitude     DOUBLE PRECISION NOT NULL,
    longitude    DOUBLE PRECISION NOT NULL,
    culture      TEXT NOT NULL,
    surface_ha   DOUBLE PRECISION NOT NULL,
    point_id     TEXT NOT NULL,
    region       TEXT NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- REPLICA IDENTITY FULL : Debezium reçoit aussi les anciennes valeurs,
-- nécessaire pour propager correctement une suppression (RGPD).
ALTER TABLE parcelles REPLICA IDENTITY FULL;
"""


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


def connexion():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        user=os.getenv("POSTGRES_USER", "irrigation"),
        password=os.getenv("POSTGRES_PASSWORD", "change_me"),
        dbname=os.getenv("POSTGRES_DB", "irrigationflow"),
    )


def point_le_plus_proche(latitude: float, longitude: float, grille: list[dict]) -> dict:
    return min(
        grille,
        key=lambda p: (p["latitude"] - latitude) ** 2 + (p["longitude"] - longitude) ** 2,
    )


def generer_parcelles(nombre: int, graine: int = 42) -> list[tuple]:
    """Génère des parcelles fictives réparties autour des points de grille."""
    hasard = random.Random(graine)
    # Second tirage, réservé aux parcelles à replacer : le premier garde ainsi
    # les mêmes noms, cultures et surfaces.
    hasard_position = random.Random(graine + 1)
    rectangle = construire_grille(complete=True)
    grille = construire_grille()
    points_valides = {point["point_id"] for point in grille}
    lignes = []
    for _ in range(nombre):
        point = hasard.choice(rectangle)
        # Autour du point de grille, dans un rayon d'environ 15 km.
        latitude = round(point["latitude"] + hasard.uniform(-0.15, 0.15), 4)
        longitude = round(point["longitude"] + hasard.uniform(-0.15, 0.15), 4)
        if point["point_id"] not in points_valides:
            # Point en mer ou hors du pays : on replace la parcelle au Maroc.
            point = hasard_position.choice(grille)
            latitude = round(point["latitude"] + hasard_position.uniform(-0.15, 0.15), 4)
            longitude = round(point["longitude"] + hasard_position.uniform(-0.15, 0.15), 4)
        proche = point_le_plus_proche(latitude, longitude, grille)
        nom = f"{hasard.choice(PRENOMS)} {hasard.choice(NOMS)}"
        # Numéro fictif : préfixe 06 puis 8 chiffres tirés au hasard.
        telephone = "06" + "".join(str(hasard.randint(0, 9)) for _ in range(8))
        lignes.append((
            nom,
            telephone,
            latitude,
            longitude,
            hasard.choice(CULTURES),
            round(hasard.uniform(0.5, 25.0), 2),
            proche["point_id"],
            proche["region"],
        ))
    return lignes


def creer_et_remplir(nombre: int, reinitialiser: bool) -> None:
    with connexion() as connexion_bd:
        with connexion_bd.cursor() as curseur:
            if reinitialiser:
                curseur.execute("DROP TABLE IF EXISTS parcelles;")
            curseur.execute(SQL_TABLE)
            curseur.execute("SELECT COUNT(*) FROM parcelles;")
            deja = curseur.fetchone()[0]
            if deja:
                print(f"Table deja remplie : {deja} parcelles (aucune insertion).")
                return
            lignes = generer_parcelles(nombre)
            execute_values(
                curseur,
                """INSERT INTO parcelles
                   (nom_exploitant, telephone, latitude, longitude, culture, surface_ha, point_id, region)
                   VALUES %s""",
                lignes,
            )
            print(f"{len(lignes)} parcelles inserees.")
        connexion_bd.commit()


def modifier_une_parcelle() -> None:
    """Change la culture d'une parcelle : sert à vérifier le CDC de l'étape 5."""
    with connexion() as connexion_bd:
        with connexion_bd.cursor() as curseur:
            curseur.execute("SELECT id, culture FROM parcelles ORDER BY id LIMIT 1;")
            identifiant, ancienne = curseur.fetchone()
            nouvelle = "Olivier" if ancienne != "Olivier" else "Agrumes"
            curseur.execute(
                "UPDATE parcelles SET culture = %s, updated_at = now() WHERE id = %s;",
                (nouvelle, identifiant),
            )
        connexion_bd.commit()
    print(f"Parcelle {identifiant} : culture {ancienne} -> {nouvelle}")


def recaler_parcelles(nombre: int) -> None:
    """Replace au Maroc les parcelles tombées en mer ou hors du pays.

    Seules la position, le point météo et la région changent. Chaque UPDATE
    est capté par Debezium, donc la correction suit le chemin normal du CDC.
    """
    attendues = generer_parcelles(nombre)
    modifiees = 0
    with connexion() as connexion_bd:
        with connexion_bd.cursor() as curseur:
            for identifiant, ligne in enumerate(attendues, start=1):
                curseur.execute(
                    """UPDATE parcelles
                       SET latitude = %s, longitude = %s, point_id = %s, region = %s, updated_at = now()
                       WHERE id = %s AND nom_exploitant = %s
                         AND (latitude, longitude, point_id, region) IS DISTINCT FROM (%s, %s, %s, %s);""",
                    (ligne[2], ligne[3], ligne[6], ligne[7], identifiant, ligne[0],
                     ligne[2], ligne[3], ligne[6], ligne[7]),
                )
                modifiees += curseur.rowcount
        connexion_bd.commit()
    print(f"{modifiees} parcelles replacees sur un point du Maroc.")


def main() -> None:
    parseur = argparse.ArgumentParser(description="Table PostgreSQL des parcelles.")
    parseur.add_argument("--reset", action="store_true", help="recrée la table")
    parseur.add_argument("--nombre", type=int, default=180)
    parseur.add_argument("--modifier", action="store_true", help="modifie une parcelle (test CDC)")
    parseur.add_argument("--recaler", action="store_true",
                         help="replace au Maroc les parcelles en mer ou hors du pays")
    arguments = parseur.parse_args()

    lire_env()
    if arguments.modifier:
        modifier_une_parcelle()
    elif arguments.recaler:
        recaler_parcelles(arguments.nombre)
    else:
        creer_et_remplir(arguments.nombre, arguments.reset)


if __name__ == "__main__":
    main()
