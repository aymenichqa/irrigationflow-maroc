"""Étape 7 : Silver, nettoyage, contrôle qualité et pseudonymisation.

Tables produites :
  - silver.meteo      : doublons retirés, types corrigés, valeurs hors plage
                        écartées (et comptées dans rejected.meteo) ;
  - silver.live_meteo : même traitement pour le flux live (option --live) ;
  - silver.parcelles  : dernier état de chaque parcelle, opérateur pseudonymisé.

Les points de grille situés hors du Maroc (mer, Algérie) restent en Bronze,
mais n'entrent pas en Silver.

Great Expectations contrôle les données à l'ENTRÉE de Silver, avant le
nettoyage : chaque règle doit être respectée par au moins 99 % des lignes.
Au-dessous, la source est jugée défaillante et le job s'arrête. Les lignes
isolées hors plage sont ensuite écartées par Spark. Rapports écrits dans
reports/quality/ (silver_meteo.json et silver_live_meteo.json).

Lancement :
    bash infra/spark/run.sh src/lakehouse/silver.py
    bash infra/spark/run.sh src/lakehouse/silver.py --live
"""

import argparse
import json
import os
import sys
from datetime import datetime, timezone

from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    create_map,
    get_json_object,
    lit,
    lpad,
    row_number,
    sha2,
    to_date,
    when,
    year,
)
from pyspark.sql.window import Window

sys.path.insert(0, "/projet/src/ingestion")

from common import chemin, session  # noqa: E402
from grille_maroc import REGIONS_DES_POINTS  # noqa: E402

SEUIL_ECHANTILLON = 200_000
# Part minimale de lignes conformes exigée par Great Expectations.
PART_CONFORME = 0.99
FICHIER_ENV = "/projet/.env"


def lire_sel() -> str:
    """Lit le sel secret de la pseudonymisation : environnement, puis .env."""
    nom = "SEL_PSEUDONYMISATION"
    sel = os.getenv(nom, "")
    if not sel and os.path.exists(FICHIER_ENV):
        with open(FICHIER_ENV, encoding="utf-8") as fichier:
            for ligne in fichier:
                if ligne.startswith(f"{nom}="):
                    sel = ligne.split("=", 1)[1].strip()
    if not sel:
        raise SystemExit(f"{nom} absent : ajouter cette ligne dans .env (voir .env.example).")
    return sel


def charger_meteo(spark):
    return spark.read.format("delta").load(chemin("bronze", "meteo"))


def garder_points_maroc(df):
    """Écarte les points hors du Maroc et pose la région réelle du point."""
    paires = [lit(valeur) for couple in REGIONS_DES_POINTS.items() for valeur in couple]
    return df.withColumn("region", create_map(*paires)[col("point_id")]).filter(
        col("region").isNotNull()
    )


def verifier_et_nettoyer(df):
    """Sépare les lignes valides des lignes rejetées, avec le motif du rejet."""

    def hors_plage(colonne, minimum, maximum):
        return (
            col(colonne).isNull()
            | (col(colonne) < minimum)
            | (col(colonne) > maximum)
        )

    # Chaque règle est un couple (condition d'échec, texte du motif).
    motifs = [
        (col("point_id").isNull(), "point manquant"),
        (col("horodatage").isNull(), "horodatage manquant"),
        (hors_plage("latitude", 20, 37), "latitude hors Maroc"),
        (hors_plage("longitude", -18, 0), "longitude hors Maroc"),
        (hors_plage("humidite_pct", 0, 100), "humidite hors 0-100"),
        (hors_plage("pluie_mm", 0, 500), "pluie hors plage"),
        (hors_plage("vent_kmh", 0, 250), "vent hors plage"),
        (hors_plage("et0_mm", 0, 30), "ET0 hors plage"),
        (hors_plage("humidite_sol", 0, 1), "humidite du sol hors 0-1"),
        (hors_plage("temperature_c", -20, 60), "temperature hors plage"),
    ]

    motif = when(motifs[0][0], motifs[0][1])
    for condition, libelle in motifs[1:]:
        motif = motif.when(condition, libelle)

    tableau = df.withColumn("motif_rejet", motif)
    valide = tableau.filter(col("motif_rejet").isNull()).drop("motif_rejet")
    rejete = tableau.filter(col("motif_rejet").isNotNull())
    return valide, rejete


def rapport_great_expectations(entree, total: int, rapport_spark: dict) -> dict:
    """Contrôle un échantillon des lignes d'entrée, avant tout nettoyage."""
    import great_expectations as gx

    # Échantillon réparti sur toute la table (tout est pris si elle est petite).
    part = min(1.0, SEUIL_ECHANTILLON / max(total, 1))
    choix = entree if part >= 1.0 else entree.sample(fraction=part, seed=42)
    echantillon = choix.select(
        "temperature_c", "humidite_pct", "pluie_mm", "vent_kmh", "et0_mm", "humidite_sol"
    ).toPandas()

    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_pandas("pandas")
    asset = source.add_dataframe_asset("meteo")
    definition = asset.add_batch_definition_whole_dataframe("echantillon")
    batch = definition.get_batch(batch_parameters={"dataframe": echantillon})

    expectations = [
        gx.expectations.ExpectColumnValuesToBeBetween(column="temperature_c", min_value=-20, max_value=60, mostly=PART_CONFORME),
        gx.expectations.ExpectColumnValuesToBeBetween(column="humidite_pct", min_value=0, max_value=100, mostly=PART_CONFORME),
        gx.expectations.ExpectColumnValuesToBeBetween(column="pluie_mm", min_value=0, max_value=500, mostly=PART_CONFORME),
        gx.expectations.ExpectColumnValuesToBeBetween(column="vent_kmh", min_value=0, max_value=250, mostly=PART_CONFORME),
        gx.expectations.ExpectColumnValuesToBeBetween(column="et0_mm", min_value=0, max_value=30, mostly=PART_CONFORME),
        gx.expectations.ExpectColumnValuesToBeBetween(column="humidite_sol", min_value=0, max_value=1, mostly=PART_CONFORME),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="temperature_c", mostly=PART_CONFORME),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="humidite_sol", mostly=PART_CONFORME),
    ]

    details = []
    for expectation in expectations:
        resultat = batch.validate(expectation)
        details.append({
            "regle": type(expectation).__name__,
            "colonne": getattr(expectation, "column", None),
            "succes": bool(resultat.success),
            "part_non_conforme_pct": round(float(resultat.result.get("unexpected_percent") or 0), 4),
        })

    rapport = {
        "genere_le": datetime.now(timezone.utc).isoformat(),
        "controle": "entree de Silver, avant nettoyage",
        "part_conforme_exigee": PART_CONFORME,
        "lignes_echantillon": int(len(echantillon)),
        "regles_gx": details,
        "regles_spark_sur_toute_la_table": rapport_spark,
        "succes_gx": all(d["succes"] for d in details),
        "succes_global": all(d["succes"] for d in details),
    }
    return rapport


def ecrire_rapport(rapport: dict, nom: str) -> None:
    """Écrit le rapport qualité, puis arrête le job si la source est défaillante."""
    dossier = "/projet/reports/quality"
    os.makedirs(dossier, exist_ok=True)
    with open(f"{dossier}/{nom}.json", "w", encoding="utf-8") as fichier:
        json.dump(rapport, fichier, ensure_ascii=False, indent=2)
    print(json.dumps(rapport["regles_spark_sur_toute_la_table"], indent=2))
    print(f"Great Expectations : {'OK' if rapport['succes_global'] else 'anomalies detectees'}")
    if not rapport["succes_global"]:
        raise SystemExit("Controle qualite en echec : Silver n'est pas mis a jour.")


def traiter_meteo(spark) -> None:
    brut = charger_meteo(spark)
    total_lu = brut.count()
    maroc = garder_points_maroc(brut)
    total_maroc = maroc.count()
    df = maroc.dropDuplicates(["id"]).withColumn("date", to_date("horodatage"))
    total = df.count()
    valide, rejete = verifier_et_nettoyer(df)
    nombre_rejete = rejete.count()
    nombre_valide = valide.count()

    rapport_spark = {
        "lignes_lues": total_lu,
        "lignes_hors_maroc": total_lu - total_maroc,
        "doublons_retires": total_maroc - total,
        "lignes_valides": nombre_valide,
        "lignes_rejetees": nombre_rejete,
    }

    ecrire_rapport(rapport_great_expectations(df, total, rapport_spark), "silver_meteo")

    # Toujours réécrite, même vide : aucun rejet d'un calcul précédent ne reste.
    (
        rejete.write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true")
        .save(chemin("rejected", "meteo"))
    )

    (
        valide.withColumn("annee", year("date"))
        .write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("annee")
        .save(chemin("silver", "meteo"))
    )
    print(f"Silver meteo : {nombre_valide} lignes valides, {nombre_rejete} rejetees")


def traiter_meteo_live(spark) -> None:
    """Flux live : bronze.live_meteo -> silver.live_meteo, mêmes règles."""
    brut = spark.read.format("delta").load(chemin("bronze", "live_meteo"))
    total_lu = brut.count()
    maroc = garder_points_maroc(brut)
    total_maroc = maroc.count()

    # Une heure est republiée à chaque cycle : la dernière version gagne.
    fenetre = Window.partitionBy("id").orderBy(col("ingestion_ts").desc(), col("kafka_offset").desc())
    df = (
        maroc.withColumn("rang", row_number().over(fenetre))
        .filter(col("rang") == 1)
        .drop("rang")
        .withColumn("date", to_date("horodatage"))
        .cache()
    )
    total = df.count()
    valide, rejete = verifier_et_nettoyer(df)
    nombre_rejete = rejete.count()
    rapport_spark = {
        "lignes_lues": total_lu,
        "lignes_hors_maroc": total_lu - total_maroc,
        "anciennes_versions_retirees": total_maroc - total,
        "lignes_valides": total - nombre_rejete,
        "lignes_rejetees": nombre_rejete,
    }
    ecrire_rapport(rapport_great_expectations(df, total, rapport_spark), "silver_live_meteo")

    for tableau, couche in ((rejete, "rejected"), (valide, "silver")):
        (
            tableau.write.format("delta").mode("overwrite")
            .option("overwriteSchema", "true")
            .save(chemin(couche, "live_meteo"))
        )
    print(f"Silver live_meteo : {total - nombre_rejete} lignes valides, {nombre_rejete} rejetees")


def traiter_parcelles(spark) -> None:
    # Le bronze des parcelles n'existe pas encore si Debezium n'a jamais publié.
    if not os.path.exists(chemin("bronze", "parcelles")):
        print("Bronze parcelles absent : etape 5 a executer d'abord.")
        return

    brut = spark.read.format("delta").load(chemin("bronze", "parcelles"))
    if brut.count() == 0:
        print("Aucun evenement parcelle.")
        return

    evenements = (
        brut.withColumn("parcelle_id", coalesce(
            get_json_object("after_json", "$.id"),
            get_json_object("before_json", "$.id"),
        ).cast("int"))
        .withColumn("après", coalesce(col("after_json"), col("before_json")))
        .withColumn("ts", coalesce(col("ts_ms"), col("kafka_timestamp").cast("long")))
    )

    # Dernier événement de chaque parcelle : une suppression gagne sur une modification.
    fenetre = Window.partitionBy("parcelle_id").orderBy(col("ts").desc(), col("kafka_offset").desc())
    dernier = (
        evenements.withColumn("rang", row_number().over(fenetre))
        .filter(col("rang") == 1)
        .filter(col("op") != "d")
    )

    parcelles = dernier.select(
        col("parcelle_id").alias("id"),
        get_json_object("après", "$.nom_exploitant").alias("nom_exploitant"),
        get_json_object("après", "$.telephone").alias("telephone"),
        get_json_object("après", "$.latitude").cast("double").alias("latitude"),
        get_json_object("après", "$.longitude").cast("double").alias("longitude"),
        get_json_object("après", "$.culture").alias("culture"),
        get_json_object("après", "$.surface_ha").cast("double").alias("surface_ha"),
        get_json_object("après", "$.point_id").alias("point_id"),
        get_json_object("après", "$.region").alias("region"),
    )

    # Pseudonymisation : on ne garde pas le nom ni le numéro en clair.
    sel = lit(lire_sel())
    parcelles = (
        parcelles
        .withColumn("exploitant_pseudo", sha2(concat_ws("|", col("nom_exploitant"), col("telephone"), sel), 256))
        .withColumn("telephone_pseudo", sha2(concat_ws("|", col("telephone"), sel), 256))
        .withColumn("code_parcelle", lpad(col("id").cast("string"), 4, "0"))
        .select(
            "id", "code_parcelle", "exploitant_pseudo", "telephone_pseudo",
            "latitude", "longitude", "culture", "surface_ha", "point_id", "region",
        )
    )

    parcelles.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
        chemin("silver", "parcelles")
    )
    print(f"Silver parcelles : {parcelles.count()} parcelles actives")


def main() -> None:
    parseur = argparse.ArgumentParser(description="Bronze vers Silver.")
    parseur.add_argument("--live", action="store_true", help="traiter le flux live et les parcelles")
    arguments = parseur.parse_args()

    spark = session("irrigationflow-silver")
    if arguments.live:
        traiter_meteo_live(spark)
    else:
        traiter_meteo(spark)
    traiter_parcelles(spark)
    spark.stop()


if __name__ == "__main__":
    main()
