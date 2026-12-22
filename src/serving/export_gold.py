"""Étape 10 : copie des tables Gold utiles vers PostgreSQL (couche de service).

Les dashboards ne lisent jamais Delta directement : ils interrogent la base
PostgreSQL de service, avec un utilisateur en lecture seule (lecteur_bi).

Tables exportées : meteo_journalier, indicateurs_parcelles, alertes,
cube_region_mois et metriques_modele, plus deux vues d'aide pour Superset.

Lancement :
    bash infra/spark/run.sh src/serving/export_gold.py
"""

import sys

import psycopg2

sys.path.insert(0, "/projet/src/lakehouse")
sys.path.insert(0, "/projet/src/serving")

from common import (  # noqa: E402
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
    chemin,
    proprietes_postgres,
    session,
    url_postgres,
)
from indicateurs_qualite import publier_qualite  # noqa: E402

TABLES = {
    "meteo_journalier": """
        point_id TEXT, region TEXT, date DATE,
        temperature_moy DOUBLE PRECISION, humidite_moy DOUBLE PRECISION,
        pluie_mm DOUBLE PRECISION, et0_mm DOUBLE PRECISION,
        vent_moy DOUBLE PRECISION, humidite_sol_moy DOUBLE PRECISION,
        pluie_7j DOUBLE PRECISION, pluie_30j DOUBLE PRECISION,
        et0_7j DOUBLE PRECISION, deficit_hydrique_7j DOUBLE PRECISION,
        anomalie_temp DOUBLE PRECISION
    """,
    "indicateurs_parcelles": """
        parcelle_id INTEGER, code_parcelle TEXT, exploitant_pseudo TEXT,
        point_id TEXT, region TEXT, latitude DOUBLE PRECISION, longitude DOUBLE PRECISION,
        culture TEXT, surface_ha DOUBLE PRECISION, date DATE, mois INTEGER,
        jour_annee INTEGER, temperature_moy DOUBLE PRECISION, humidite_moy DOUBLE PRECISION,
        vent_moy DOUBLE PRECISION, humidite_sol_moy DOUBLE PRECISION,
        pluie_7j DOUBLE PRECISION, pluie_30j DOUBLE PRECISION, et0_7j DOUBLE PRECISION,
        deficit_hydrique_7j DOUBLE PRECISION, anomalie_temp DOUBLE PRECISION,
        irrigation_necessaire INTEGER
    """,
    "alertes": """
        date DATE, parcelle_id INTEGER, code_parcelle TEXT, exploitant_pseudo TEXT,
        region TEXT, culture TEXT, surface_ha DOUBLE PRECISION,
        deficit_hydrique_7j DOUBLE PRECISION, pluie_7j DOUBLE PRECISION,
        humidite_sol_moy DOUBLE PRECISION, temperature_moy DOUBLE PRECISION
    """,
    "cube_region_mois": """
        region TEXT, mois INTEGER, indicateur TEXT,
        valeur DOUBLE PRECISION, nb_parcelles BIGINT
    """,
    "metriques_modele": """
        modele TEXT, auc DOUBLE PRECISION, f1 DOUBLE PRECISION,
        precision DOUBLE PRECISION, rappel DOUBLE PRECISION, exactitude DOUBLE PRECISION
    """,
}

COLONNES = {
    "meteo_journalier": [
        "point_id", "region", "date", "temperature_moy", "humidite_moy", "pluie_mm",
        "et0_mm", "vent_moy", "humidite_sol_moy", "pluie_7j", "pluie_30j",
        "et0_7j", "deficit_hydrique_7j", "anomalie_temp",
    ],
    "indicateurs_parcelles": [
        "parcelle_id", "code_parcelle", "exploitant_pseudo", "point_id", "region",
        "latitude", "longitude", "culture", "surface_ha", "date", "mois", "jour_annee",
        "temperature_moy", "humidite_moy", "vent_moy", "humidite_sol_moy", "pluie_7j",
        "pluie_30j", "et0_7j", "deficit_hydrique_7j", "anomalie_temp", "irrigation_necessaire",
    ],
    "alertes": [
        "date", "parcelle_id", "code_parcelle", "exploitant_pseudo", "region",
        "culture", "surface_ha", "deficit_hydrique_7j", "pluie_7j",
        "humidite_sol_moy", "temperature_moy",
    ],
    "cube_region_mois": ["region", "mois", "indicateur", "valeur", "nb_parcelles"],
    "metriques_modele": ["modele", "auc", "f1", "precision", "rappel", "exactitude"],
}

SQL_ROLE = """
DO $$
BEGIN
   IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'lecteur_bi') THEN
      CREATE ROLE lecteur_bi LOGIN PASSWORD 'lecteur_bi';
   END IF;
END
$$;
GRANT CONNECT ON DATABASE irrigationflow TO lecteur_bi;
GRANT USAGE ON SCHEMA service TO lecteur_bi;
"""

SQL_VUES = """
CREATE OR REPLACE VIEW service.kpi_region AS
SELECT region,
       COUNT(DISTINCT parcelle_id) AS nb_parcelles,
       SUM(irrigation_necessaire) AS nb_alertes,
       ROUND(AVG(deficit_hydrique_7j)::numeric, 2) AS deficit_moyen,
       ROUND(AVG(humidite_sol_moy)::numeric, 4) AS humidite_sol_moyenne
FROM service.indicateurs_parcelles
WHERE date = (SELECT MAX(date) FROM service.indicateurs_parcelles)
GROUP BY region;

CREATE OR REPLACE VIEW service.parcelles_alertees AS
SELECT a.*, p.nb_alertes AS nb_alertes_region
FROM service.alertes a
LEFT JOIN service.kpi_region p ON p.region = a.region;
"""


def preparer_base():
    connexion = psycopg2.connect(
        host=POSTGRES_HOST, port=int(POSTGRES_PORT), user=POSTGRES_USER,
        password=POSTGRES_PASSWORD, dbname=POSTGRES_DB,
    )
    try:
        with connexion.cursor() as curseur:
            curseur.execute("CREATE SCHEMA IF NOT EXISTS service;")
            for nom, colonnes in TABLES.items():
                curseur.execute(f"CREATE TABLE IF NOT EXISTS service.{nom} ({colonnes});")
                curseur.execute(f"TRUNCATE TABLE service.{nom};")
            curseur.execute(SQL_ROLE)
            connexion.commit()
    finally:
        connexion.close()


def exporter(spark):
    proprietes = proprietes_postgres()
    for nom, colonnes in COLONNES.items():
        tableau = spark.read.format("delta").load(chemin("gold", nom)).select(*colonnes)
        (
            tableau.write.format("jdbc")
            .option("url", url_postgres())
            .option("dbtable", f"service.{nom}")
            .options(**proprietes)
            .mode("append")
            .save()
        )
        print(f"service.{nom} : {tableau.count()} lignes exportees")


def creer_vues_et_droits():
    connexion = psycopg2.connect(
        host=POSTGRES_HOST, port=int(POSTGRES_PORT), user=POSTGRES_USER,
        password=POSTGRES_PASSWORD, dbname=POSTGRES_DB,
    )
    try:
        with connexion.cursor() as curseur:
            curseur.execute(SQL_VUES)
            curseur.execute("GRANT SELECT ON ALL TABLES IN SCHEMA service TO lecteur_bi;")
            curseur.execute(
                "ALTER DEFAULT PRIVILEGES IN SCHEMA service GRANT SELECT ON TABLES TO lecteur_bi;"
            )
        connexion.commit()
    finally:
        connexion.close()
    print("Vues kpi_region et parcelles_alertees creees, droits de lecteur_bi accordes.")


def main() -> None:
    preparer_base()
    spark = session("irrigationflow-export")
    exporter(spark)
    spark.stop()
    creer_vues_et_droits()
    publier_qualite()


if __name__ == "__main__":
    main()
