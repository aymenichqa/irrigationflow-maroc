#!/usr/bin/env bash
# Soumission d'un job Spark dans le conteneur irrigationflow-spark.
#
# Ce script tourne DANS le conteneur (monté depuis le projet) :
#   docker exec irrigationflow-spark bash /projet/infra/spark/submit.sh src/lakehouse/bronze_stream.py
#
# Les jars Delta et PostgreSQL sont déjà présents dans /opt/ivy (voir Dockerfile).

set -euo pipefail

if [ "$#" -lt 1 ]; then
  echo "Usage : submit.sh <script Python> [arguments...]"
  exit 1
fi

SCRIPT="/projet/$1"
shift

exec /opt/spark/bin/spark-submit \
  --master "local[4]" \
  --packages io.delta:delta-spark_2.13:4.0.0,org.postgresql:postgresql:42.7.4,org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 \
  --conf spark.jars.ivy=/opt/ivy \
  --conf spark.ui.enabled=false \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.driver.memory=3g \
  --conf spark.databricks.delta.schema.autoMerge.enabled=true \
  "$SCRIPT" "$@"
