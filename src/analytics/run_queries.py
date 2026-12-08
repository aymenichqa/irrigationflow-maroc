"""Exécution des trois requêtes métier sur les tables Gold.

Lancement :
    bash infra/spark/run.sh src/analytics/run_queries.py
"""

import sys

sys.path.insert(0, "/projet/src/lakehouse")

from common import chemin, session  # noqa: E402


def main() -> None:
    spark = session("irrigationflow-analyse")
    spark.read.format("delta").load(chemin("gold", "features_ml")).createOrReplaceTempView("gold_features")
    spark.read.format("delta").load(chemin("gold", "meteo_journalier")).createOrReplaceTempView("gold_meteo")

    with open("/projet/src/analytics/requetes.sql", encoding="utf-8") as fichier:
        contenu = fichier.read()

    # Chaque requête se termine par un point-virgule. Les commentaires qui
    # précèdent une requête sont retirés, mais la requête elle-même est gardée.
    def sans_commentaires(bloc: str) -> str:
        lignes = [ligne for ligne in bloc.splitlines() if not ligne.strip().startswith("--")]
        return "\n".join(lignes).strip()

    requetes = [sans_commentaires(bloc) for bloc in contenu.split(";")]
    requetes = [requete for requete in requetes if requete]

    titres = [
        "1. Deficit hydrique moyen par region (30 derniers jours)",
        "2. Parcelles en alerte par culture (dernier jour)",
        "3. Pluie et ET0 par region et par mois (depuis 2024)",
    ]
    assert len(requetes) == len(titres), f"{len(requetes)} requetes trouvees, {len(titres)} attendues"
    for titre, requete in zip(titres, requetes):
        print()
        print("=" * len(titre))
        print(titre)
        print("=" * len(titre))
        resultat = spark.sql(requete)
        resultat.show(10, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
