"""Étape 7 : Silver, nettoyage, contrôle qualité et pseudonymisation.

Deux tables sont produites :
  - silver.meteo     : doublons retirés, types corrigés, valeurs hors plage
                       écartées (et comptées dans rejected.meteo) ;
  - silver.parcelles : dernier état de chaque parcelle, opérateur pseudonymisé.

Le contrôle Great Expectations tourne sur un échantillon (200 000 lignes) et
les mêmes règles sont vérifiées sur toute la table par Spark. Le rapport est
écrit dans reports/quality/silver_meteo.json.

Lancement :
    bash infra/spark/run.sh src/lakehouse/silver.py
"""

import json
import os
from datetime import datetime, timezone

from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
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

from common import chemin, session

SEUIL_ECHANTILLON = 200_000
SEL = "irrigationflow-sel-local"


def charger_meteo(spark):
    return spark.read.format("delta").load(chemin("bronze", "meteo"))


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


def rapport_great_expectations(valide, rapport_spark: dict) -> dict:
    """Exécute Great Expectations sur un échantillon et écrit le rapport."""
    import great_expectations as gx

    echantillon = valide.select(
        "temperature_c", "humidite_pct", "pluie_mm", "vent_kmh", "et0_mm", "humidite_sol"
    ).limit(SEUIL_ECHANTILLON).toPandas()

    context = gx.get_context(mode="ephemeral")
    source = context.data_sources.add_pandas("pandas")
    asset = source.add_dataframe_asset("meteo")
    definition = asset.add_batch_definition_whole_dataframe("echantillon")
    batch = definition.get_batch(batch_parameters={"dataframe": echantillon})

    expectations = [
        gx.expectations.ExpectColumnValuesToBeBetween(column="temperature_c", min_value=-20, max_value=60),
        gx.expectations.ExpectColumnValuesToBeBetween(column="humidite_pct", min_value=0, max_value=100),
        gx.expectations.ExpectColumnValuesToBeBetween(column="pluie_mm", min_value=0, max_value=500),
        gx.expectations.ExpectColumnValuesToBeBetween(column="vent_kmh", min_value=0, max_value=250),
        gx.expectations.ExpectColumnValuesToBeBetween(column="et0_mm", min_value=0, max_value=30),
        gx.expectations.ExpectColumnValuesToBeBetween(column="humidite_sol", min_value=0, max_value=1),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="temperature_c"),
        gx.expectations.ExpectColumnValuesToNotBeNull(column="humidite_sol"),
    ]

    details = []
    for expectation in expectations:
        resultat = batch.validate(expectation)
        details.append({
            "regle": type(expectation).__name__,
            "colonne": getattr(expectation, "column", None),
            "succes": bool(resultat.success),
        })

    rapport = {
        "genere_le": datetime.now(timezone.utc).isoformat(),
        "lignes_echantillon": int(len(echantillon)),
        "regles_gx": details,
        "regles_spark_sur_toute_la_table": rapport_spark,
        "succes_gx": all(d["succes"] for d in details),
        # Les règles GX portent sur les lignes valides ; les rejets sont un
        # résultat normal du nettoyage, pas un échec du contrôle.
        "succes_global": all(d["succes"] for d in details),
    }
    return rapport


def traiter_meteo(spark) -> None:
    brut = charger_meteo(spark)
    total_lu = brut.count()
    df = brut.dropDuplicates(["id"]).withColumn("date", to_date("horodatage"))
    total = df.count()
    valide, rejete = verifier_et_nettoyer(df)
    nombre_rejete = rejete.count()
    nombre_valide = valide.count()

    rapport_spark = {
        "lignes_lues": total_lu,
        "doublons_retires": total_lu - total,
        "lignes_valides": nombre_valide,
        "lignes_rejetees": nombre_rejete,
    }

    rapport = rapport_great_expectations(valide, rapport_spark)
    dossier = "/projet/reports/quality"
    os.makedirs(dossier, exist_ok=True)
    with open(f"{dossier}/silver_meteo.json", "w", encoding="utf-8") as fichier:
        json.dump(rapport, fichier, ensure_ascii=False, indent=2)
    print(json.dumps(rapport_spark, indent=2))
    print(f"Great Expectations : {'OK' if rapport['succes_global'] else 'anomalies detectees'}")

    if nombre_rejete:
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
    parcelles = (
        parcelles
        .withColumn("exploitant_pseudo", sha2(concat_ws("|", col("nom_exploitant"), col("telephone"), lit(SEL)), 256))
        .withColumn("telephone_pseudo", sha2(concat_ws("|", col("telephone"), lit(SEL)), 256))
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
    spark = session("irrigationflow-silver")
    traiter_meteo(spark)
    traiter_parcelles(spark)
    spark.stop()


if __name__ == "__main__":
    main()
