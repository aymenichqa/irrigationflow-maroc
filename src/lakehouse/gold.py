"""Étape 8 : couche Gold, agrégats métier et features pour le Machine Learning.

Tables produites :
  - gold.meteo_journalier     : moyenne journalière par point de grille ;
  - gold.indicateurs_parcelles: déficit hydrique, pluie 7/30 jours, anomalie
                                de température et cible « irrigation nécessaire » ;
  - gold.features_ml          : mêmes lignes, prêtes pour MLlib ;
  - gold.cube_region_mois     : cube Spark SQL région x mois x indicateur ;
  - gold.alertes              : parcelles à irriguer à la dernière date connue.

Règle de la cible, sans fuite d'information :
  une irrigation est nécessaire si, sur les 7 jours SUIVANTS, le cumul
  d'évapotranspiration dépasse le cumul de pluie de plus de 25 mm ET si
  l'humidité du sol du jour est inférieure à 0,15.
Les features, elles, ne regardent que le passé et le jour courant.

Lancement :
    bash infra/spark/run.sh src/lakehouse/gold.py
"""

from pyspark.sql.functions import (
    avg,
    col,
    count,
    countDistinct,
    dayofyear,
    lit,
    max as max_spark,
    month,
    round as round_spark,
    sum as sum_spark,
    to_date,
    when,
)
from pyspark.sql.window import Window

from common import chemin, session

SEUIL_DEFICIT_MM = 25.0
SEUIL_HUMIDITE_SOL = 0.15


def construire_quotidien(spark):
    meteo = spark.read.format("delta").load(chemin("silver", "meteo"))
    return (
        meteo.groupBy("point_id", "region", to_date("horodatage").alias("date"))
        .agg(
            round_spark(avg("temperature_c"), 2).alias("temperature_moy"),
            round_spark(avg("humidite_pct"), 2).alias("humidite_moy"),
            round_spark(sum_spark("pluie_mm"), 2).alias("pluie_mm"),
            round_spark(sum_spark("et0_mm"), 2).alias("et0_mm"),
            round_spark(avg("vent_kmh"), 2).alias("vent_moy"),
            round_spark(avg("humidite_sol"), 4).alias("humidite_sol_moy"),
        )
    )


def ajouter_indicateurs(quotidien):
    """Fenêtres temporelles : passé pour les features, futur pour la cible."""
    par_point = Window.partitionBy("point_id").orderBy("date")
    passe_7 = par_point.rowsBetween(-6, 0)
    passe_30 = par_point.rowsBetween(-29, 0)
    futur_7 = par_point.rowsBetween(1, 7)

    enrichi = (
        quotidien
        .withColumn("pluie_7j", round_spark(sum_spark("pluie_mm").over(passe_7), 2))
        .withColumn("pluie_30j", round_spark(sum_spark("pluie_mm").over(passe_30), 2))
        .withColumn("et0_7j", round_spark(sum_spark("et0_mm").over(passe_7), 2))
        .withColumn(
            "deficit_hydrique_7j",
            round_spark(col("et0_7j") - col("pluie_7j"), 2),
        )
        .withColumn(
            "anomalie_temp",
            round_spark(col("temperature_moy") - avg("temperature_moy").over(passe_30), 2),
        )
        .withColumn(
            "pluie_future_7j",
            round_spark(sum_spark("pluie_mm").over(futur_7), 2),
        )
        .withColumn(
            "et0_future_7j",
            round_spark(sum_spark("et0_mm").over(futur_7), 2),
        )
        .withColumn("jours_futurs", count("date").over(futur_7))
        .withColumn(
            "irrigation_necessaire",
            when(
                ((col("et0_future_7j") - col("pluie_future_7j")) > lit(SEUIL_DEFICIT_MM))
                & (col("humidite_sol_moy") < lit(SEUIL_HUMIDITE_SOL)),
                1,
            ).otherwise(0),
        )
        # Les 7 derniers jours n'ont pas de futur complet : on les garde pour
        # la météo journalière, mais pas pour les features ML.
        .withColumn(
            "irrigation_necessaire",
            when(col("jours_futurs") == 7, col("irrigation_necessaire")).otherwise(None),
        )
    )
    return enrichi


def traiter(spark) -> None:
    quotidien = construire_quotidien(spark)
    enrichi = ajouter_indicateurs(quotidien)

    # Gold : moyenne journalière par point de grille.
    (
        enrichi.select(
            "point_id", "region", "date", "temperature_moy", "humidite_moy",
            "pluie_mm", "et0_mm", "vent_moy", "humidite_sol_moy",
            "pluie_7j", "pluie_30j", "et0_7j", "deficit_hydrique_7j", "anomalie_temp",
        )
        .write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .save(chemin("gold", "meteo_journalier"))
    )
    print(f"Gold meteo_journalier : {spark.read.format('delta').load(chemin('gold', 'meteo_journalier')).count()} lignes")

    parcelles = spark.read.format("delta").load(chemin("silver", "parcelles"))
    if parcelles.count() == 0:
        print("Aucune parcelle en Silver : etape 5 a executer.")
        return

    # On garde la région de la parcelle : celle du point de grille est la même.
    features = (
        parcelles.join(enrichi.drop("region"), on="point_id", how="inner")
        .filter(col("jours_futurs") == 7)
        .withColumn("mois", month("date"))
        .withColumn("jour_annee", dayofyear("date"))
        .withColumnRenamed("id", "parcelle_id")
        .select(
            "parcelle_id", "code_parcelle", "exploitant_pseudo",
            "point_id", "region", "latitude", "longitude", "culture", "surface_ha",
            "date", "mois", "jour_annee",
            "temperature_moy", "humidite_moy", "vent_moy", "humidite_sol_moy",
            "pluie_7j", "pluie_30j", "et0_7j", "deficit_hydrique_7j", "anomalie_temp",
            "irrigation_necessaire",
        )
    )

    (
        features.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .save(chemin("gold", "features_ml"))
    )
    (
        features.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .save(chemin("gold", "indicateurs_parcelles"))
    )
    print(f"Gold features_ml : {features.count()} lignes")

    # Cube Spark SQL : région x mois x indicateur.
    cube = (
        features.cube("region", "mois")
        .agg(
            round_spark(avg("temperature_moy"), 2).alias("temperature_moyenne"),
            round_spark(sum_spark("pluie_7j"), 2).alias("pluie_cumulee"),
            round_spark(sum_spark("et0_7j"), 2).alias("et0_cumulee"),
            round_spark(avg("deficit_hydrique_7j"), 2).alias("deficit_moyen"),
            round_spark(avg("humidite_sol_moy"), 4).alias("humidite_sol_moyenne"),
            round_spark(avg("irrigation_necessaire"), 3).alias("part_alertes"),
            countDistinct("parcelle_id").alias("nb_parcelles"),
        )
        .na.fill({"region": "Toutes regions", "mois": 0})
        .selectExpr(
            "region", "mois",
            "stack(6,"
            " 'temperature_moyenne', temperature_moyenne,"
            " 'pluie_cumulee', pluie_cumulee,"
            " 'et0_cumulee', et0_cumulee,"
            " 'deficit_moyen', deficit_moyen,"
            " 'humidite_sol_moyenne', humidite_sol_moyenne,"
            " 'part_alertes', part_alertes"
            ") as (indicateur, valeur)",
            "nb_parcelles",
        )
    )
    (
        cube.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .save(chemin("gold", "cube_region_mois"))
    )
    print(f"Gold cube_region_mois : {cube.count()} lignes")

    # Alertes du dernier jour disponible.
    derniere_date = features.agg(max_spark("date")).collect()[0][0]
    alertes = (
        features.filter((col("date") == lit(derniere_date)) & (col("irrigation_necessaire") == 1))
        .select(
            "date", "parcelle_id", "code_parcelle", "exploitant_pseudo", "region",
            "culture", "surface_ha", "deficit_hydrique_7j", "pluie_7j",
            "humidite_sol_moy", "temperature_moy",
        )
    )
    (
        alertes.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .save(chemin("gold", "alertes"))
    )
    print(f"Gold alertes ({derniere_date}) : {alertes.count()} parcelles")


def main() -> None:
    spark = session("irrigationflow-gold")
    traiter(spark)
    spark.stop()


if __name__ == "__main__":
    main()
