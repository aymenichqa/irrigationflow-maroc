"""Vérification rapide des volumes de chaque couche.

Lit les tables Delta du lakehouse et les tables de service dans PostgreSQL,
puis affiche le nombre de lignes de chacune. Aucune écriture.

Lancement :
    bash infra/spark/run.sh src/lakehouse/verification.py
"""

import os
import sys

sys.path.insert(0, "/projet/src/lakehouse")

from common import chemin, session  # noqa: E402

TABLES_DELTA = [
    ("bronze", "meteo"),
    ("bronze", "parcelles"),
    ("silver", "meteo"),
    ("rejected", "meteo"),
    ("silver", "parcelles"),
    ("gold", "meteo_journalier"),
    ("gold", "indicateurs_parcelles"),
    ("gold", "features_ml"),
    ("gold", "cube_region_mois"),
    ("gold", "alertes"),
    ("gold", "metriques_modele"),
    ("bronze", "live_meteo"),
    ("silver", "live_meteo"),
    ("gold", "live_meteo_journalier"),
    ("gold", "live_indicateurs"),
]

TABLES_SERVICE = [
    "meteo_journalier",
    "indicateurs_parcelles",
    "alertes",
    "cube_region_mois",
    "metriques_modele",
    "kpi_region",
    "parcelles_alertees",
    "alertes_live",
    "suivi_live",
    "meteo_live_journalier",
    "kpi_live_region",
]


def main() -> None:
    spark = session("irrigationflow-verification")

    print("=== Lakehouse (Delta) ===")
    for couche, table in TABLES_DELTA:
        try:
            nombre = spark.read.format("delta").load(chemin(couche, table)).count()
            print(f"{couche}.{table:<22} {nombre:>10}")
        except Exception as erreur:  # table absente ou illisible
            print(f"{couche}.{table:<22} {'ERREUR':>10}  {str(erreur)[:80]}")

    print()
    print("=== Service (PostgreSQL) ===")
    try:
        import psycopg2

        connexion = psycopg2.connect(
            host=os.getenv("POSTGRES_HOST", "postgres"),
            port=os.getenv("POSTGRES_PORT", "5432"),
            user=os.getenv("POSTGRES_USER", "irrigation"),
            password=os.getenv("POSTGRES_PASSWORD", "change_me"),
            dbname=os.getenv("POSTGRES_DB", "irrigationflow"),
        )
        curseur = connexion.cursor()
        for table in TABLES_SERVICE:
            curseur.execute(f"SELECT count(*) FROM service.{table}")
            print(f"service.{table:<22} {curseur.fetchone()[0]:>10}")
        curseur.execute("SELECT count(*) FROM public.parcelles")
        print(f"public.parcelles (source) {curseur.fetchone()[0]:>10}")
        connexion.close()
    except Exception as erreur:
        print(f"PostgreSQL indisponible : {str(erreur)[:120]}")

    spark.stop()


if __name__ == "__main__":
    main()
