"""Étape 6 : Spark Structured Streaming, Kafka -> couche Bronze (Delta Lake).

Bronze garde le message tel que reçu, sans perte, avec sa source et son
horodatage d'ingestion. Deux flux sont traités :
  - meteo.raw      : mesures météo (backfill historique puis live) ;
  - agri.parcelles : changements de la table parcelles captés par Debezium.

Le job lit depuis le début du topic (startingOffsets=earliest) et s'arrête
quand tout le stock disponible est traité (trigger availableNow). C'est ce
qui permet de le relancer facilement, y compris pour un rejeu.

Lancement :
    bash infra/spark/run.sh src/lakehouse/bronze_stream.py
    bash infra/spark/run.sh src/lakehouse/bronze_stream.py --reset
"""

import argparse
import shutil
import sys

import os

from pyspark.sql.functions import (
    col,
    from_json,
    get_json_object,
    to_timestamp,
)
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

from common import (
    KAFKA_BOOTSTRAP,
    TOPIC_METEO,
    TOPIC_PARCELLES,
    chemin,
    session,
)

SCHEMA_METEO = StructType([
    StructField("id", StringType()),
    StructField("point_id", StringType()),
    StructField("region", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
    StructField("horodatage", StringType()),
    StructField("temperature_c", DoubleType()),
    StructField("humidite_pct", DoubleType()),
    StructField("pluie_mm", DoubleType()),
    StructField("vent_kmh", DoubleType()),
    StructField("et0_mm", DoubleType()),
    StructField("humidite_sol", DoubleType()),
    StructField("source", StringType()),
    StructField("ingestion_ts", StringType()),
])

TOPIC_METEO_LIVE = os.getenv("TOPIC_METEO_LIVE", "meteo.live")


def lire_kafka(spark, topic: str):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", "400000")
        .load()
    )


def tableau_meteo(brut):
    """Transforme les messages Kafka météo en colonnes Bronze."""
    return (
        brut.select(
            col("value").cast("string").alias("raw_message"),
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("mesure", from_json("raw_message", SCHEMA_METEO))
        .select(
            "raw_message",
            "kafka_topic",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            col("mesure.id").alias("id"),
            col("mesure.point_id").alias("point_id"),
            col("mesure.region").alias("region"),
            col("mesure.latitude").alias("latitude"),
            col("mesure.longitude").alias("longitude"),
            to_timestamp(col("mesure.horodatage")).alias("horodatage"),
            col("mesure.temperature_c").alias("temperature_c"),
            col("mesure.humidite_pct").alias("humidite_pct"),
            col("mesure.pluie_mm").alias("pluie_mm"),
            col("mesure.vent_kmh").alias("vent_kmh"),
            col("mesure.et0_mm").alias("et0_mm"),
            col("mesure.humidite_sol").alias("humidite_sol"),
            col("mesure.source").alias("source"),
            to_timestamp(col("mesure.ingestion_ts")).alias("ingestion_ts"),
        )
    )


def traiter_meteo(spark) -> None:
    brut = lire_kafka(spark, TOPIC_METEO)
    tableau = tableau_meteo(brut)
    requete = (
        tableau.writeStream.format("delta")
        .option("checkpointLocation", chemin("checkpoints", "bronze_meteo"))
        .outputMode("append")
        .trigger(availableNow=True)
        .start(chemin("bronze", "meteo"))
    )
    requete.awaitTermination()
    print(f"Bronze meteo : {spark.read.format('delta').load(chemin('bronze', 'meteo')).count()} lignes")


def traiter_meteo_live(spark) -> None:
    """Flux live uniquement : topic meteo.live -> bronze/live_meteo."""
    brut = lire_kafka(spark, TOPIC_METEO_LIVE)
    tableau = tableau_meteo(brut)
    requete = (
        tableau.writeStream.format("delta")
        .option("checkpointLocation", chemin("checkpoints", "bronze_live_meteo"))
        .outputMode("append")
        .trigger(availableNow=True)
        .start(chemin("bronze", "live_meteo"))
    )
    requete.awaitTermination()
    print(f"Bronze live meteo : {spark.read.format('delta').load(chemin('bronze', 'live_meteo')).count()} lignes")


def traiter_parcelles(spark) -> None:
    try:
        brut = lire_kafka(spark, TOPIC_PARCELLES)
    except Exception as erreur:  # noqa: BLE001 - topic absent tant que Debezium n'a rien publié
        print(f"Topic {TOPIC_PARCELLES} indisponible : {erreur}")
        return

    # L'enveloppe Debezium est conservée telle quelle : before, after, op, ts_ms.
    tableau = (
        brut.select(
            col("value").cast("string").alias("raw_message"),
            col("topic").alias("kafka_topic"),
            col("partition").alias("kafka_partition"),
            col("offset").alias("kafka_offset"),
            col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("op", get_json_object("raw_message", "$.op"))
        .withColumn("ts_ms", get_json_object("raw_message", "$.ts_ms").cast("long"))
        .withColumn("before_json", get_json_object("raw_message", "$.before"))
        .withColumn("after_json", get_json_object("raw_message", "$.after"))
    )

    requete = (
        tableau.writeStream.format("delta")
        .option("checkpointLocation", chemin("checkpoints", "bronze_parcelles"))
        .outputMode("append")
        .trigger(availableNow=True)
        .start(chemin("bronze", "parcelles"))
    )
    requete.awaitTermination()
    print(f"Bronze parcelles : {spark.read.format('delta').load(chemin('bronze', 'parcelles')).count()} evenements")


def main() -> None:
    parseur = argparse.ArgumentParser(description="Kafka vers Bronze (Delta).")
    parseur.add_argument("--reset", action="store_true", help="efface Bronze et les checkpoints")
    parseur.add_argument("--live", action="store_true", help="traiter meteo.live et les changements de parcelles")
    arguments = parseur.parse_args()

    if arguments.reset:
        for dossier in (chemin("bronze"), chemin("checkpoints")):
            shutil.rmtree(dossier, ignore_errors=True)
        print("Bronze et checkpoints effaces.")

    spark = session("irrigationflow-bronze")
    if arguments.live:
        traiter_meteo_live(spark)
    else:
        traiter_meteo(spark)
    traiter_parcelles(spark)
    spark.stop()


if __name__ == "__main__":
    sys.exit(main())
