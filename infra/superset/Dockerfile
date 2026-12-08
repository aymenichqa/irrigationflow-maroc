# Superset + pilote PostgreSQL.
#
# L'image officielle ne contient pas de pilote PostgreSQL : sans lui, Superset
# ne peut ni utiliser sa base de métadonnées dans PostgreSQL, ni interroger la
# base de service. On l'ajoute ici.

FROM apache/superset:4.1.2

USER root
RUN pip install --no-cache-dir "psycopg2-binary==2.9.10"
USER superset
