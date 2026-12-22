"""Étape 12 : droit à l'effacement d'une parcelle, propagé jusqu'à Gold.

Le script supprime la parcelle dans PostgreSQL (source). Debezium publie
la suppression dans Kafka. En relançant le pipeline, la parcelle disparaît
de Bronze (l'événement de suppression est conservé pour la traçabilité),
de Silver, de Gold, des alertes et de la base de service.

Lancement :
    py -3 src/serving/effacement_parcelle.py --id 42
    py -3 src/serving/effacement_parcelle.py --id 42 --verifier
"""

import argparse
import os
from pathlib import Path

import psycopg2

RACINE = Path(__file__).resolve().parents[2]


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


def effacer(identifiant: int) -> None:
    with connexion() as base:
        with base.cursor() as curseur:
            curseur.execute("SELECT nom_exploitant FROM parcelles WHERE id = %s;", (identifiant,))
            ligne = curseur.fetchone()
            if not ligne:
                print(f"Parcelle {identifiant} introuvable.")
                return
            curseur.execute("DELETE FROM parcelles WHERE id = %s;", (identifiant,))
        base.commit()
    print(f"Parcelle {identifiant} supprimee de PostgreSQL (source).")
    print("Relancez maintenant le pipeline : les etapes 6 a 10 la feront disparaitre de Silver et Gold.")


def verifier(identifiant: int) -> None:
    with connexion() as base:
        with base.cursor() as curseur:
            curseur.execute("SELECT COUNT(*) FROM parcelles WHERE id = %s;", (identifiant,))
            source = curseur.fetchone()[0]
            curseur.execute("SELECT COUNT(*) FROM service.indicateurs_parcelles WHERE parcelle_id = %s;", (identifiant,))
            service = curseur.fetchone()[0]
            curseur.execute("SELECT COUNT(*) FROM service.alertes WHERE parcelle_id = %s;", (identifiant,))
            alertes = curseur.fetchone()[0]
            curseur.execute("SELECT COUNT(*) FROM service.alertes_live WHERE parcelle_id = %s;", (identifiant,))
            live = curseur.fetchone()[0]
    print(f"Parcelle {identifiant} : PostgreSQL source={source}, service={service}, alertes={alertes}, live={live}")
    if source == 0 and service == 0 and alertes == 0 and live == 0:
        print("Parcelle absente partout : effacement propage jusqu'a la couche de service.")
    elif source == 1:
        print("Parcelle presente dans la source et dans le service (etat normal avant effacement).")
    else:
        print("Effacement pas encore propage : relancer Bronze, Silver, Gold puis l'export.")


def main() -> None:
    parseur = argparse.ArgumentParser(description="Effacement RGPD d'une parcelle.")
    parseur.add_argument("--id", type=int, required=True)
    parseur.add_argument("--verifier", action="store_true")
    arguments = parseur.parse_args()

    lire_env()
    if arguments.verifier:
        verifier(arguments.id)
    else:
        effacer(arguments.id)


if __name__ == "__main__":
    main()
