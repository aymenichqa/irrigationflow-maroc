"""Étape 10 : création automatique du dashboard métier dans Superset.

Le script se connecte à Superset (compte admin créé au démarrage), déclare
la base PostgreSQL de service en lecture seule, crée les jeux de données,
quatre graphiques et un tableau de bord.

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


def trouver_chart(client, nom):
    for chart in client.get("/api/v1/chart/")["result"]:
        if chart["slice_name"] == nom:
            return chart["id"]
    return None


def creer_chart(client, nom, viz_type, dataset_id, params):
    existant = trouver_chart(client, nom)
    if existant:
        print(f"Graphique deja present : {nom} ({existant})")
        return existant
    params = dict(params)
    params["datasource"] = f"{dataset_id}__table"
    params["viz_type"] = viz_type
    chart = client.post("/api/v1/chart/", {
        "slice_name": nom,
        "viz_type": viz_type,
        # API Superset 4 : identifiant et type de la source, pas une chaîne.
        "datasource_id": dataset_id,
        "datasource_type": "table",
        "params": json.dumps(params),
    })
    print(f"Graphique cree : {nom} ({chart['id']})")
    return chart["id"]


def construire_position(graphiques):
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": ["ROW-1", "ROW-2"], "parents": ["ROOT_ID"]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": "IrrigationFlow Maroc"}},
        "ROW-1": {
            "type": "ROW", "id": "ROW-1", "children": ["CHART-alertes", "CHART-pie", "CHART-cultures"],
            "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
        "ROW-2": {
            "type": "ROW", "id": "ROW-2", "children": ["CHART-table"],
            "parents": ["ROOT_ID", "GRID_ID"], "meta": {"background": "BACKGROUND_TRANSPARENT"},
        },
    }
    position["ROW-2"]["children"].append("CHART-source")
    position["CHART-source"] = {
        "type": "CHART",
        "id": "CHART-source",
        "children": [],
        "parents": ["ROOT_ID", "GRID_ID", "ROW-2"],
        "meta": {"chartId": graphiques["source"], "width": 12, "height": 20},
    }
    for cle, identifiant, largeur, hauteur in [
        ("alertes", graphiques["alertes"], 4, 40),
        ("pie", graphiques["pie"], 4, 40),
        ("cultures", graphiques["cultures"], 4, 40),
        ("table", graphiques["table"], 12, 50),
    ]:
        position[f"CHART-{cle}"] = {
            "type": "CHART",
            "id": f"CHART-{cle}",
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID", f"ROW-{1 if cle != 'table' else 2}"],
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
    print("Jeux de donnees prets.")

    graphiques = {
        "alertes": creer_chart(
            client, "Parcelles en alerte", "big_number_total", dataset_alertes,
            {"metric": "count", "adhoc_filters": [], "subheader": "parcelles"},
        ),
        "pie": creer_chart(
            client, "Alertes par region", "pie", dataset_region,
            {"groupby": ["region"], "metric": "count", "adhoc_filters": [],
             "row_limit": 12, "label_type": "key", "show_legend": True},
        ),
        "cultures": creer_chart(
            client, "Alertes par culture", "echarts_timeseries_bar", dataset_alertes,
            {"x_axis": "culture", "metrics": ["count"], "groupby": [], "adhoc_filters": []},
        ),
        "table": creer_chart(
            client, "Parcelles a irriguer en priorite", "table", dataset_alertes,
            {"query_mode": "raw",
             "all_columns": ["code_parcelle", "region", "culture", "deficit_hydrique_7j", "pluie_7j", "humidite_sol_moy"],
             "adhoc_filters": [], "row_limit": 25,
             "order_by_cols": ["[\"deficit_hydrique_7j\", false]"]},
        ),
    }

    # Un graphique sur les scores des modèles, pour la partie MLOps.
    creer_chart(
        client, "Scores des modeles", "table", dataset_modeles,
        {"query_mode": "raw", "all_columns": ["modele", "auc", "f1", "precision", "rappel"],
         "adhoc_filters": [], "row_limit": 10},
    )

    # Bloc texte d'attribution de la source (obligatoire, licence CC BY 4.0).
    graphiques["source"] = creer_chart(
        client, "Source des donnees", "markdown", dataset_alertes,
        {
            "markdown": (
                "Données météo : [Open-Meteo](https://open-meteo.com/), "
                "licence CC BY 4.0, usage non commercial. "
                "Pipeline Kappa : Kafka, Bronze, Silver, Gold, PostgreSQL de service."
            ),
            "adhoc_filters": [],
        },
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

    client.put(f"/api/v1/dashboard/{identifiant}", {
        "position_json": json.dumps(construire_position(graphiques)),
        "published": True,
    })
    print(f"Dashboard pret : {URL}/superset/dashboard/{identifiant}/")


if __name__ == "__main__":
    main()
