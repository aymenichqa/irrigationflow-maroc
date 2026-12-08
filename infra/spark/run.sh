#!/usr/bin/env bash
# Lancement d'un job Spark depuis Git Bash (sur le PC).
#
#   bash infra/spark/run.sh src/lakehouse/bronze_stream.py
#
# Le script délègue au conteneur Spark déjà démarré (profil spark du compose).
# MSYS2_ARG_CONV_EXCL évite que Git Bash transforme les chemins Linux
# (/projet/...) en chemins Windows.

set -euo pipefail

if ! docker ps --format '{{.Names}}' | grep -q '^irrigationflow-spark$'; then
  echo "Le conteneur irrigationflow-spark n'est pas démarré."
  echo "Lancez : docker compose --env-file .env -f infra/docker-compose.yml --profile spark up -d spark"
  exit 1
fi

MSYS2_ARG_CONV_EXCL='*' docker exec irrigationflow-spark bash /projet/infra/spark/submit.sh "$@"
