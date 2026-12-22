"""Qualité des données et scores mensuels, pour les dashboards.

Le script copie dans PostgreSQL trois résultats déjà calculés, qui n'existaient
que dans des fichiers JSON :
  - service.qualite_flux        : lignes valides et rejetées par flux ;
  - service.qualite_regles      : résultat de chaque contrôle Great Expectations ;
  - service.metriques_modele_mois : rappel et précision de chaque modèle, par mois.

Il est appelé à la fin de export_gold.py (historique) et de predire_live.py
(direct). Les trois tables sont remplacées en une seule transaction.

Lancement seul :
    bash infra/spark/run.sh src/serving/indicateurs_qualite.py
"""

import json
import sys
from pathlib import Path

import psycopg2
from psycopg2.extras import execute_values

sys.path.insert(0, "/projet/src/lakehouse")

from common import (  # noqa: E402
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
)

RAPPORTS = Path("/projet/reports")
FLUX = {"Historique": "silver_meteo.json", "Direct": "silver_live_meteo.json"}

SQL_TABLES = """
CREATE TABLE IF NOT EXISTS service.qualite_flux (
    flux TEXT, controle_le TIMESTAMP, lignes_valides BIGINT, lignes_rejetees BIGINT,
    lignes_hors_maroc BIGINT, part_exigee DOUBLE PRECISION, succes BOOLEAN
);
CREATE TABLE IF NOT EXISTS service.qualite_regles (
    flux TEXT, colonne TEXT, controle TEXT, part_conforme_pct DOUBLE PRECISION, succes BOOLEAN
);
CREATE TABLE IF NOT EXISTS service.metriques_modele_mois (
    modele TEXT, mois INTEGER, part_besoin DOUBLE PRECISION,
    rappel DOUBLE PRECISION, precision DOUBLE PRECISION, lignes_test BIGINT
);
GRANT SELECT ON service.qualite_flux, service.qualite_regles,
    service.metriques_modele_mois TO lecteur_bi;
"""


def lire_json(chemin: Path):
    return json.loads(chemin.read_text(encoding="utf-8")) if chemin.exists() else None


def publier_qualite() -> None:
    flux, regles, mois = [], [], []
    for nom, fichier in FLUX.items():
        rapport = lire_json(RAPPORTS / "quality" / fichier)
        if rapport is None:
            continue
        bilan = rapport["regles_spark_sur_toute_la_table"]
        flux.append((
            nom, rapport["genere_le"], bilan["lignes_valides"], bilan["lignes_rejetees"],
            bilan["lignes_hors_maroc"], rapport["part_conforme_exigee"], rapport["succes_global"],
        ))
        for regle in rapport["regles_gx"]:
            controle = "valeur présente" if "NotBeNull" in regle["regle"] else "valeur possible"
            regles.append((
                nom, regle["colonne"], controle,
                round(100 - regle["part_non_conforme_pct"], 4), regle["succes"],
            ))
    scores = lire_json(RAPPORTS / "ml_metrics.json") or {"modeles": []}
    for modele in scores["modeles"]:
        for ligne in modele.get("par_mois", []):
            mois.append((
                modele["modele"], ligne["mois"], ligne["part_besoin"],
                ligne["rappel"], ligne["precision"], ligne["lignes_test"],
            ))

    connexion = psycopg2.connect(
        host=POSTGRES_HOST, port=int(POSTGRES_PORT), user=POSTGRES_USER,
        password=POSTGRES_PASSWORD, dbname=POSTGRES_DB,
    )
    try:
        with connexion, connexion.cursor() as curseur:
            curseur.execute(SQL_TABLES)
        with connexion, connexion.cursor() as curseur:
            for table, lignes in (
                ("qualite_flux", flux), ("qualite_regles", regles), ("metriques_modele_mois", mois),
            ):
                if lignes:
                    curseur.execute(f"DELETE FROM service.{table};")
                    execute_values(curseur, f"INSERT INTO service.{table} VALUES %s", lignes)
    finally:
        connexion.close()
    print(f"Qualite publiee : {len(flux)} flux, {len(regles)} controles, {len(mois)} scores mensuels.")


if __name__ == "__main__":
    publier_qualite()
