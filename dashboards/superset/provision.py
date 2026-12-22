"""Étape 10 : création automatique du dashboard métier dans Superset.

Le script se connecte à Superset (compte admin créé au démarrage), déclare
la base PostgreSQL de service en lecture seule, crée les jeux de données,
sept graphiques et un tableau de bord.

Lancement (Superset démarré) :
    py -3 dashboards/superset/provision.py
"""

import json

import requests

URL = "http://localhost:8088"
UTILISATEUR = "admin"
MOT_DE_PASSE = "irrigation"
NOM_BASE = "IrrigationFlow service"


class ClientSuperset:
    def __init__(self):
        self.session = requests.Session()
        self.jeton = None
        self.csrf = None

    def connecter(self):
        reponse = self.session.post(
            f"{URL}/api/v1/security/login",
            json={"username": UTILISATEUR, "password": MOT_DE_PASSE, "provider": "db", "refresh": True},
            timeout=30,
        )
        reponse.raise_for_status()
        self.jeton = reponse.json()["access_token"]
        self.session.headers.update({
            "Authorization": f"Bearer {self.jeton}",
            "Referer": URL,
        })
        csrf = self.session.get(f"{URL}/api/v1/security/csrf_token/", timeout=30)
        csrf.raise_for_status()
        self.csrf = csrf.json()["result"]
        self.session.headers.update({"X-CSRFToken": self.csrf})

    def get(self, chemin):
        reponse = self.session.get(f"{URL}{chemin}", timeout=30)
        reponse.raise_for_status()
        return reponse.json()

    def post(self, chemin, charge):
        reponse = self.session.post(f"{URL}{chemin}", json=charge, timeout=60)
        if reponse.status_code >= 400:
            print(f"POST {chemin} -> {reponse.status_code} : {reponse.text[:400]}")
            reponse.raise_for_status()
        return reponse.json()

    def put(self, chemin, charge):
        reponse = self.session.put(f"{URL}{chemin}", json=charge, timeout=60)
        if reponse.status_code >= 400:
            print(f"PUT {chemin} -> {reponse.status_code} : {reponse.text[:400]}")
            reponse.raise_for_status()
        return reponse.json()


def trouver_base(client):
    for base in client.get("/api/v1/database/")["result"]:
        if base["database_name"] == NOM_BASE:
            return base["id"]
    base = client.post("/api/v1/database/", {
        "database_name": NOM_BASE,
        "sqlalchemy_uri": "postgresql://lecteur_bi:lecteur_bi@postgres:5432/irrigationflow",
        "expose_in_sqllab": True,
        "allow_ctas": False,
        "allow_cvas": False,
        "allow_dml": False,
    })
    return base["id"]


def trouver_dataset(client, nom):
    for dataset in client.get("/api/v1/dataset/")["result"]:
        if dataset["table_name"] == nom and dataset.get("schema") == "service":
            return dataset["id"]
    dataset = client.post("/api/v1/dataset/", {
        "database": BASE_ID,
        "schema": "service",
        "table_name": nom,
    })
    return dataset["id"]


def trouver_dataset_source(client):
    # Dataset virtuel : un seul texte, affiché comme une ligne de tableau.
    # (Les types markdown et handlebars ne s'affichent pas dans Superset 4.1.)
    sql = (
        "SELECT 'Données météo : Open-Meteo (licence CC BY 4.0, usage non commercial). "
        "Pipeline Kappa : Kafka, Bronze, Silver, Gold, PostgreSQL de service.' AS source"
    )
    for dataset in client.get("/api/v1/dataset/")["result"]:
        if dataset["table_name"] == "source_donnees" and dataset.get("schema") == "service":
            return dataset["id"]
    dataset = client.post("/api/v1/dataset/", {
        "database": BASE_ID,
        "schema": "service",
        "table_name": "source_donnees",
        "sql": sql,
    })
    return dataset["id"]


def trouver_dataset_cube(client):
    # Vue lisible du cube Spark SQL : une ligne par région, mois agrégé (mois = 0).
    sql = (
        "SELECT region, "
        "round(max(CASE WHEN indicateur = 'deficit_moyen' THEN valeur END)::numeric, 2) AS deficit_moyen_mm, "
        "round(max(CASE WHEN indicateur = 'part_alertes' THEN valeur END)::numeric, 3) AS part_jours_alerte, "
        "round(max(CASE WHEN indicateur = 'pluie_cumulee' THEN valeur END)::numeric, 1) AS pluie_cumulee_mm, "
        "round(max(CASE WHEN indicateur = 'et0_cumulee' THEN valeur END)::numeric, 1) AS et0_cumulee_mm "
        "FROM service.cube_region_mois WHERE mois = 0 GROUP BY region "
        "ORDER BY part_jours_alerte DESC"
    )
    for dataset in client.get("/api/v1/dataset/")["result"]:
        if dataset["table_name"] == "cube_region" and dataset.get("schema") == "service":
            return dataset["id"]
    dataset = client.post("/api/v1/dataset/", {
        "database": BASE_ID,
        "schema": "service",
        "table_name": "cube_region",
        "sql": sql,
    })
    return dataset["id"]


def trouver_chart(client, nom):
    for chart in client.get("/api/v1/chart/")["result"]:
        if chart["slice_name"] == nom:
            return chart["id"]
    return None


def requete_base(**options):
    requete = {
        "columns": [], "metrics": [], "filters": [], "orderby": [],
        "row_limit": 1000, "time_range": "No filter", "granularity": None,
        "annotation_layers": [], "extras": {"having": "", "where": ""},
        "applied_time_extras": {}, "post_processing": [], "time_offsets": [],
    }
    requete.update(options)
    return requete


def contexte_requete(dataset_id, params, requete):
    # Sans ce contexte enregistre, le dashboard affiche des blocs vides.
    return json.dumps({
        "datasource": {"id": dataset_id, "type": "table"},
        "force": False,
        "queries": [requete],
        "form_data": params,
        "result_type": "full",
        "result_format": "json",
    })


def creer_chart(client, nom, viz_type, dataset_id, params, requete):
    params = dict(params)
    params["datasource"] = f"{dataset_id}__table"
    params["viz_type"] = viz_type
    existant = trouver_chart(client, nom)
    if existant:
        identifiant = existant
        print(f"Graphique deja present : {nom} ({existant})")
    else:
        chart = client.post("/api/v1/chart/", {
            "slice_name": nom,
            "viz_type": viz_type,
            # API Superset 4 : identifiant et type de la source, pas une chaîne.
            "datasource_id": dataset_id,
            "datasource_type": "table",
            "params": json.dumps(params),
        })
        identifiant = chart["id"]
        print(f"Graphique cree : {nom} ({identifiant})")
    client.put(f"/api/v1/chart/{identifiant}", {
        "viz_type": viz_type,
        "datasource_id": dataset_id,
        "datasource_type": "table",
        "params": json.dumps(params),
        "query_context": contexte_requete(dataset_id, params, requete),
    })
    return identifiant


def construire_position(graphiques):
    lignes = [
        ("ROW-1", ["alertes", "cultures"]),
        ("ROW-2", ["regions"]),
        ("ROW-3", ["table"]),
        ("ROW-4", ["modeles"]),
        ("ROW-5", ["cube"]),
        ("ROW-6", ["source"]),
    ]
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [r[0] for r in lignes], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": "IrrigationFlow Maroc"}},
    }
    for identifiant_ligne, cles in lignes:
        position[identifiant_ligne] = {
            "type": "ROW", "id": identifiant_ligne,
            "children": [f"CHART-{cle}" for cle in cles],
            "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
    for cle, identifiant, largeur, hauteur, ligne in [
        ("alertes", graphiques["alertes"], 4, 40, "ROW-1"),
        ("cultures", graphiques["cultures"], 8, 40, "ROW-1"),
        ("regions", graphiques["regions"], 12, 35, "ROW-2"),
        ("table", graphiques["table"], 12, 50, "ROW-3"),
        ("modeles", graphiques["modeles"], 12, 25, "ROW-4"),
        ("cube", graphiques["cube"], 12, 35, "ROW-5"),
        ("source", graphiques["source"], 12, 15, "ROW-6"),
    ]:
        position[f"CHART-{cle}"] = {
            "type": "CHART",
            "id": f"CHART-{cle}",
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID", ligne],
            "meta": {"chartId": identifiant, "width": largeur, "height": hauteur},
        }
    return position


def main() -> None:
    client = ClientSuperset()
    client.connecter()
    print("Connexion Superset OK.")

    global BASE_ID
    BASE_ID = trouver_base(client)
    print(f"Base de service : {BASE_ID}")

    dataset_alertes = trouver_dataset(client, "alertes")
    dataset_region = trouver_dataset(client, "kpi_region")
    dataset_meteo = trouver_dataset(client, "meteo_journalier")
    dataset_modeles = trouver_dataset(client, "metriques_modele")
    dataset_cube = trouver_dataset_cube(client)
    dataset_source = trouver_dataset_source(client)
    print("Jeux de donnees prets.")

    graphiques = {
        "alertes": creer_chart(
            client, "Parcelles en alerte", "big_number_total", dataset_alertes,
            {"metric": "count", "adhoc_filters": [], "subheader": "parcelles"},
            requete_base(metrics=["count"]),
        ),
        "regions": creer_chart(
            client, "Alertes par region", "table", dataset_region,
            {"query_mode": "raw",
             "all_columns": ["region", "nb_parcelles", "nb_alertes", "deficit_moyen", "humidite_sol_moyenne"],
             "adhoc_filters": [], "row_limit": 20,
             "order_by_cols": ["[\"nb_alertes\", false]"]},
            requete_base(
                columns=["region", "nb_parcelles", "nb_alertes", "deficit_moyen", "humidite_sol_moyenne"],
                row_limit=20, orderby=[["nb_alertes", False]],
            ),
        ),
        "cultures": creer_chart(
            client, "Alertes par culture", "echarts_timeseries_bar", dataset_alertes,
            {"x_axis": "culture", "metrics": ["count"], "groupby": [], "adhoc_filters": []},
            requete_base(columns=["culture"], metrics=["count"]),
        ),
        "table": creer_chart(
            client, "Parcelles a irriguer en priorite", "table", dataset_alertes,
            {"query_mode": "raw",
             "all_columns": ["code_parcelle", "region", "culture", "deficit_hydrique_7j", "pluie_7j", "humidite_sol_moy"],
             "adhoc_filters": [], "row_limit": 25,
             "order_by_cols": ["[\"deficit_hydrique_7j\", false]"]},
            requete_base(
                columns=["code_parcelle", "region", "culture", "deficit_hydrique_7j", "pluie_7j", "humidite_sol_moy"],
                row_limit=25, orderby=[["deficit_hydrique_7j", False]],
            ),
        ),
    }

    # Un graphique sur les scores des modèles, pour la partie MLOps.
    graphiques["modeles"] = creer_chart(
        client, "Scores des modeles", "table", dataset_modeles,
        {"query_mode": "raw", "all_columns": ["modele", "auc", "f1", "precision", "rappel"],
         "adhoc_filters": [], "row_limit": 10},
        requete_base(
            columns=["modele", "auc", "f1", "precision", "rappel"], row_limit=10,
        ),
    )

    # Cube analytique Spark SQL (région x mois x indicateur), synthèse par région.
    graphiques["cube"] = creer_chart(
        client, "Cube analytique par region", "table", dataset_cube,
        {"query_mode": "raw",
         "all_columns": ["region", "deficit_moyen_mm", "part_jours_alerte", "pluie_cumulee_mm", "et0_cumulee_mm"],
         "adhoc_filters": [], "row_limit": 20,
         "order_by_cols": ["[\"part_jours_alerte\", false]"]},
        requete_base(
            columns=["region", "deficit_moyen_mm", "part_jours_alerte", "pluie_cumulee_mm", "et0_cumulee_mm"],
            row_limit=20, orderby=[["part_jours_alerte", False]],
        ),
    )

    # Bloc texte d'attribution de la source (obligatoire, licence CC BY 4.0).
    graphiques["source"] = creer_chart(
        client, "Source des donnees", "table", dataset_source,
        {"query_mode": "raw", "all_columns": ["source"],
         "adhoc_filters": [], "row_limit": 1},
        requete_base(columns=["source"], row_limit=1),
    )

    dashboards = client.get("/api/v1/dashboard/")["result"]
    existant = next((d for d in dashboards if d["dashboard_title"] == "IrrigationFlow Maroc"), None)
    if existant:
        identifiant = existant["id"]
        print(f"Dashboard existant : {identifiant}")
    else:
        dashboard = client.post("/api/v1/dashboard/", {
            "dashboard_title": "IrrigationFlow Maroc",
            "published": True,
        })
        identifiant = dashboard["id"]
        print(f"Dashboard cree : {identifiant}")

    position = construire_position(graphiques)
    client.put(f"/api/v1/dashboard/{identifiant}", {
        "position_json": json.dumps(position),
        # Superset rattache les graphiques au dashboard a partir de
        # json_metadata.positions (champ meta.chartId de chaque bloc).
        "json_metadata": json.dumps({"positions": position, "default_filters": "{}"}),
        "published": True,
    })
    print(f"Dashboard pret : {URL}/superset/dashboard/{identifiant}/")


if __name__ == "__main__":
    main()
