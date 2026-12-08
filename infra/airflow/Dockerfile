# Airflow 2.10 + client Docker.
#
# Le client Docker permet au DAG de lancer les jobs Spark dans le conteneur
# irrigationflow-spark (le socket Docker est monté par le compose).

FROM apache/airflow:2.10.4-python3.12

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl ca-certificates \
    && curl -fsSL https://download.docker.com/linux/static/stable/x86_64/docker-27.5.1.tgz -o /tmp/docker.tgz \
    && tar -xzf /tmp/docker.tgz -C /tmp \
    && mv /tmp/docker/docker /usr/local/bin/docker \
    && chmod +x /usr/local/bin/docker \
    && rm -rf /tmp/docker /tmp/docker.tgz /var/lib/apt/lists/*

USER airflow
