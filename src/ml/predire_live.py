"""Décision live : Gold live -> modèle -> PostgreSQL -> dashboards.

Le job lit gold.live_indicateurs, calculé par gold.py --live avec les mêmes
fonctions que l'historique, puis ajoute la probabilité de la forêt aléatoire
entraînée sur 2015-2023. Deux signaux restent côte à côte :
  - alerte_prevision : la règle du projet appliquée à la prévision des
    7 jours suivants (ET0 - pluie > 25 mm et humidité du sol < 0,15) ;
  - alerte_modele    : probabilité du modèle >= 0,5, sans regarder la prévision.

Une parcelle aux données incomplètes n'a ni alerte ni probabilité (NULL) : elle
est comptée à part dans service.suivi_live.

Les tables service.*_live sont remplacées dans UNE transaction, une fois tous
les calculs terminés. En cas d'échec, l'ancien résultat reste affiché avec sa
date : le dashboard ne montre jamais un faux « 0 alerte ».

Lancement :
    bash infra/spark/run.sh src/ml/predire_live.py
"""

import sys

import psycopg2
from psycopg2.extras import execute_values
from pyspark.ml.classification import RandomForestClassificationModel
from pyspark.ml.feature import StringIndexerModel, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql.functions import col, round as round_spark, when

sys.path.insert(0, "/projet/src/lakehouse")
sys.path.insert(0, "/projet/src/ml")
sys.path.insert(0, "/projet/src/serving")

from common import (  # noqa: E402
    POSTGRES_DB,
    POSTGRES_HOST,
    POSTGRES_PASSWORD,
    POSTGRES_PORT,
    POSTGRES_USER,
    chemin,
    session,
)
from indicateurs_qualite import publier_qualite  # noqa: E402
from train import FEATURES_NUMERIQUES  # noqa: E402

COLONNES_ALERTES = [
    "date_donnees", "parcelle_id", "code_parcelle", "region", "culture", "surface_ha",
    "point_id", "humidite_sol_moy", "pluie_7j", "et0_7j", "deficit_hydrique_7j",
    "temperature_moy", "pluie_futur_7j", "et0_futur_7j", "deficit_futur_7j",
    "probabilite_modele", "alerte_modele", "alerte_prevision", "donnees_completes",
]
COLONNES_METEO = [
    "point_id", "region", "date", "temperature_moy", "humidite_moy", "pluie_mm", "et0_mm",
    "vent_moy", "humidite_sol_moy", "pluie_7j", "et0_7j", "deficit_hydrique_7j",
]

SQL_TABLES = """
CREATE SCHEMA IF NOT EXISTS service;
CREATE TABLE IF NOT EXISTS service.alertes_live (
    calcule_le TIMESTAMP,
    date_donnees DATE,
    parcelle_id INTEGER,
    code_parcelle TEXT,
    region TEXT,
    culture TEXT,
    surface_ha DOUBLE PRECISION,
    point_id TEXT,
    humidite_sol_moy DOUBLE PRECISION,
    pluie_7j DOUBLE PRECISION,
    et0_7j DOUBLE PRECISION,
    deficit_hydrique_7j DOUBLE PRECISION,
    temperature_moy DOUBLE PRECISION,
    pluie_futur_7j DOUBLE PRECISION,
    et0_futur_7j DOUBLE PRECISION,
    deficit_futur_7j DOUBLE PRECISION,
    probabilite_modele DOUBLE PRECISION,
    alerte_modele INTEGER,
    alerte_prevision INTEGER
);
ALTER TABLE service.alertes_live ADD COLUMN IF NOT EXISTS donnees_completes BOOLEAN;
CREATE TABLE IF NOT EXISTS service.suivi_live (
    calcule_le TIMESTAMP,
    date_donnees DATE,
    jours_historique INTEGER,
    points_suivis INTEGER,
    parcelles_suivies INTEGER,
    alertes_prevision INTEGER,
    alertes_modele INTEGER,
    probabilite_max DOUBLE PRECISION,
    probabilite_moyenne DOUBLE PRECISION
);
ALTER TABLE service.suivi_live ADD COLUMN IF NOT EXISTS parcelles_incompletes INTEGER;
CREATE TABLE IF NOT EXISTS service.meteo_live_journalier (
    point_id TEXT,
    region TEXT,
    date DATE,
    temperature_moy DOUBLE PRECISION,
    humidite_moy DOUBLE PRECISION,
    pluie_mm DOUBLE PRECISION,
    et0_mm DOUBLE PRECISION,
    vent_moy DOUBLE PRECISION,
    humidite_sol_moy DOUBLE PRECISION,
    pluie_7j DOUBLE PRECISION,
    et0_7j DOUBLE PRECISION,
    deficit_hydrique_7j DOUBLE PRECISION
);
"""

SQL_SUIVI = """
INSERT INTO service.suivi_live
    (calcule_le, date_donnees, jours_historique, points_suivis, parcelles_suivies,
     alertes_prevision, alertes_modele, probabilite_max, probabilite_moyenne,
     parcelles_incompletes)
SELECT MAX(calcule_le), MAX(date_donnees), %s,
       COUNT(DISTINCT point_id), COUNT(*),
       COALESCE(SUM(alerte_prevision), 0), COALESCE(SUM(alerte_modele), 0),
       MAX(probabilite_modele), ROUND(AVG(probabilite_modele)::numeric, 4),
       COUNT(*) FILTER (WHERE NOT donnees_completes)
FROM service.alertes_live
RETURNING date_donnees, points_suivis, parcelles_suivies, parcelles_incompletes,
          alertes_prevision, alertes_modele, probabilite_max, probabilite_moyenne;
"""

SQL_VUE_ET_DROITS = """
CREATE OR REPLACE VIEW service.kpi_live_region AS
SELECT region,
       COUNT(*) AS nb_parcelles,
       SUM(alerte_prevision) AS alertes_prevision,
       SUM(alerte_modele) AS alertes_modele,
       ROUND(AVG(probabilite_modele)::numeric, 4) AS probabilite_moyenne,
       ROUND(MAX(probabilite_modele)::numeric, 4) AS probabilite_max,
       ROUND(AVG(humidite_sol_moy)::numeric, 4) AS humidite_sol_moyenne,
       ROUND(AVG(deficit_futur_7j)::numeric, 2) AS deficit_prevu_moyen
FROM service.alertes_live
GROUP BY region;

DO $$
BEGIN
   IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'lecteur_bi') THEN
      CREATE ROLE lecteur_bi LOGIN PASSWORD 'lecteur_bi';
   END IF;
END
$$;
GRANT CONNECT ON DATABASE irrigationflow TO lecteur_bi;
GRANT USAGE ON SCHEMA service TO lecteur_bi;
GRANT SELECT ON service.alertes_live, service.suivi_live,
    service.meteo_live_journalier, service.kpi_live_region TO lecteur_bi;
"""


def predire(spark, indicateurs):
    """Ajoute la probabilité du modèle aux parcelles dont les données sont complètes."""
    index_culture = StringIndexerModel.load(chemin("gold", "model_index_culture"))
    foret = RandomForestClassificationModel.load(chemin("gold", "model_foret_aleatoire"))
    assembleur = VectorAssembler(
        inputCols=FEATURES_NUMERIQUES + ["culture_index"], outputCol="features"
    )
    completes = indicateurs.filter(col("donnees_completes"))
    predictions = (
        foret.transform(assembleur.transform(index_culture.transform(completes)))
        .withColumn("probabilite_modele", round_spark(vector_to_array("probability")[1], 4))
        .withColumn("alerte_modele", when(col("prediction") == 1.0, 1).otherwise(0))
        .select("parcelle_id", "probabilite_modele", "alerte_modele")
    )
    return indicateurs.join(predictions, on="parcelle_id", how="left")


def publier(alertes, meteo, jours_historique: int):
    """Remplace les tables live en une seule transaction."""
    connexion = psycopg2.connect(
        host=POSTGRES_HOST, port=int(POSTGRES_PORT), user=POSTGRES_USER,
        password=POSTGRES_PASSWORD, dbname=POSTGRES_DB,
    )
    try:
        # Structure (tables, vue, droits) dans une première transaction.
        with connexion, connexion.cursor() as curseur:
            curseur.execute(SQL_TABLES)
            curseur.execute(SQL_VUE_ET_DROITS)
        # « with connexion » : les données sont validées ensemble, ou rien ne change.
        with connexion, connexion.cursor() as curseur:
            # Heure du Maroc donnée par PostgreSQL : c'est aussi l'horloge que
            # Grafana utilise pour calculer l'âge du dernier calcul.
            curseur.execute("SELECT date_trunc('second', now() AT TIME ZONE 'Africa/Casablanca');")
            maintenant = curseur.fetchone()[0]
            # DELETE et non TRUNCATE : les dashboards lisent l'ancienne version
            # jusqu'à la validation, sans être bloqués.
            curseur.execute(
                "DELETE FROM service.alertes_live; DELETE FROM service.suivi_live; "
                "DELETE FROM service.meteo_live_journalier;"
            )
            execute_values(
                curseur,
                f"INSERT INTO service.alertes_live (calcule_le, {', '.join(COLONNES_ALERTES)}) VALUES %s",
                [(maintenant, *ligne) for ligne in alertes],
            )
            execute_values(
                curseur,
                f"INSERT INTO service.meteo_live_journalier ({', '.join(COLONNES_METEO)}) VALUES %s",
                [tuple(ligne) for ligne in meteo],
            )
            curseur.execute(SQL_SUIVI, (jours_historique,))
            bilan = curseur.fetchone()
        return bilan
    finally:
        connexion.close()


def main() -> None:
    spark = session("irrigationflow-live")
    indicateurs = spark.read.format("delta").load(chemin("gold", "live_indicateurs"))
    decision = predire(spark, indicateurs).withColumnRenamed("date", "date_donnees")

    # Tous les calculs Spark se font ici, avant de toucher à PostgreSQL.
    alertes = decision.select(*COLONNES_ALERTES).collect()
    meteo = (
        spark.read.format("delta").load(chemin("gold", "live_meteo_journalier"))
        .select(*COLONNES_METEO).collect()
    )
    jours_historique = indicateurs.agg({"jours_complets": "min"}).collect()[0][0]
    spark.stop()
    if not alertes:
        raise SystemExit("Aucune parcelle en Gold live : tables de service inchangees.")

    date_donnees, points, parcelles, incompletes, prevision, modele, maxi, moyenne = publier(
        alertes, meteo, int(jours_historique)
    )
    print(f"Date des donnees live : {date_donnees} (historique : {jours_historique} jours)")
    print(f"Points suivis : {points} | parcelles : {parcelles} | incompletes : {incompletes}")
    print(f"Alertes prevision (ET0 - pluie > 25 mm et sol < 0,15) : {prevision}")
    print(f"Alertes modele (probabilite >= 0,5) : {modele} | max : {maxi} | moyenne : {moyenne}")
    print("Tables service.*_live remplacees en une transaction.")
    publier_qualite()


if __name__ == "__main__":
    main()
