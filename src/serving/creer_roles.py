"""Création des rôles PostgreSQL du projet (gouvernance).

- irrigation : propriétaire, utilisé par les jobs ;
- lecteur_bi : lecture seule sur le schéma service, utilisé par Superset
  et Grafana.

Lancement :
    py -3 src/serving/creer_roles.py
"""

import os
from pathlib import Path

import psycopg2

RACINE = Path(__file__).resolve().parents[2]


def lire_env() -> None:
    fichier = RACINE / ".env"
    if not fichier.exists():
        return
    for ligne in fichier.read_text(encoding="utf-8").splitlines():
        ligne = ligne.strip()
        if not ligne or ligne.startswith("#") or "=" not in ligne:
            continue
        cle, valeur = ligne.split("=", 1)
        os.environ.setdefault(cle.strip(), valeur.strip())


def main() -> None:
    lire_env()
    base = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5433")),
        user=os.getenv("POSTGRES_USER", "irrigation"),
        password=os.getenv("POSTGRES_PASSWORD", "change_me"),
        dbname=os.getenv("POSTGRES_DB", "irrigationflow"),
    )
    try:
        with base.cursor() as curseur:
            curseur.execute("""
                DO $$
                BEGIN
                   IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'lecteur_bi') THEN
                      CREATE ROLE lecteur_bi LOGIN PASSWORD 'lecteur_bi';
                   END IF;
                END
                $$;
            """)
            curseur.execute("CREATE SCHEMA IF NOT EXISTS service;")
            curseur.execute("GRANT CONNECT ON DATABASE irrigationflow TO lecteur_bi;")
            curseur.execute("GRANT USAGE ON SCHEMA service TO lecteur_bi;")
            curseur.execute("GRANT SELECT ON ALL TABLES IN SCHEMA service TO lecteur_bi;")
            curseur.execute(
                "ALTER DEFAULT PRIVILEGES IN SCHEMA service GRANT SELECT ON TABLES TO lecteur_bi;"
            )
        base.commit()
        print("Role lecteur_bi pret (lecture seule sur le schema service).")
    finally:
        base.close()


if __name__ == "__main__":
    main()
