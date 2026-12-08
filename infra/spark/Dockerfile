# Image Spark du projet : Spark 4.0 + Delta Lake + bibliothèques Python utiles.
#
# On ajoute à l'image officielle :
#   - les jars Delta Lake et le pilote PostgreSQL, téléchargés une fois ;
#   - great_expectations (contrôle qualité), mlflow (suivi ML),
#     psycopg2 (accès PostgreSQL) et kafka-python.
#
# Construction :
#   docker compose --env-file .env -f infra/docker-compose.yml --profile spark build spark

FROM apache/spark:4.0.0

USER root

# Téléchargement des jars dans le cache Ivy de l'image : les jobs n'ont plus
# besoin d'Internet ensuite.
RUN mkdir -p /opt/ivy && \
    HOME=/tmp /opt/spark/bin/spark-submit \
      --packages io.delta:delta-spark_2.13:4.0.0,org.postgresql:postgresql:42.7.4 \
      --master 'local[1]' \
      --conf spark.ui.enabled=false \
      --conf spark.jars.ivy=/opt/ivy \
      /opt/spark/examples/src/main/python/pi.py 1

# Connecteur Kafka de Structured Streaming (jars supplémentaires).
RUN HOME=/tmp /opt/spark/bin/spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0 \
      --master 'local[1]' \
      --conf spark.ui.enabled=false \
      --conf spark.jars.ivy=/opt/ivy \
      /opt/spark/examples/src/main/python/pi.py 1

# Bibliothèques Python des jobs (qualité, ML, export).
RUN pip install --no-cache-dir \
      "great_expectations==1.3.11" \
      "mlflow==2.18.0" \
      "psycopg2-binary==2.9.10" \
      "kafka-python==2.2.15"

ENV HOME=/tmp
ENV PYSPARK_PYTHON=python3
