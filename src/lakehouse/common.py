"""Fonctions partagées par les jobs Spark du lakehouse."""

import os

from pyspark.sql import SparkSession

# Dans le conteneur Spark, le projet est monté sur /projet.
LAKEHOUSE = os.getenv("LAKEHOUSE_PATH", "/projet/lakehouse")
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC_METEO = os.getenv("TOPIC_METEO", "meteo.raw")
TOPIC_PARCELLES = os.getenv("TOPIC_PARCELLES", "agri.parcelles")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_USER = os.getenv("POSTGRES_USER", "irrigation")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "change_me")
POSTGRES_DB = os.getenv("POSTGRES_DB", "irrigationflow")


def session(nom: str) -> SparkSession:
    """Crée la session Spark (les options Delta viennent du script de soumission)."""
    spark = SparkSession.builder.appName(nom).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def chemin(*morceaux: str) -> str:
    """Construit un chemin du lakehouse, ex. chemin('bronze', 'meteo')."""
    return "/".join([LAKEHOUSE, *morceaux])


def url_postgres() -> str:
    return f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"


def proprietes_postgres() -> dict:
    return {
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
        "driver": "org.postgresql.Driver",
    }
