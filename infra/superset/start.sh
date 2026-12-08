#!/usr/bin/env bash
# Démarrage de Superset : préparation de la base, compte administrateur,
# puis serveur web.
set -e

superset db upgrade

# Le compte est créé une seule fois ; les démarrages suivants échouent
# simplement parce qu'il existe déjà, ce n'est pas une erreur.
superset fab create-admin \
  --username "${ADMIN_USERNAME:-admin}" \
  --firstname Admin \
  --lastname IrrigationFlow \
  --email "${ADMIN_EMAIL:-admin@irrigationflow.local}" \
  --password "${ADMIN_PASSWORD:-irrigation}" || true

superset init

exec superset run -h 0.0.0.0 -p 8088 --with-threads
