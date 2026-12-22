"""Étape 10 : création automatique du dashboard métier dans Superset.

Le script se connecte à Superset (compte admin créé au démarrage), déclare
la base PostgreSQL de service en lecture seule, puis crée deux tableaux de bord :
  - « IrrigationFlow Maroc - Décision du jour » : le direct, pour agir ;
  - « IrrigationFlow Maroc - Analyse 2015-2025 » : l'historique, pour comprendre.

Relancer le script met à jour les graphiques existants, sans créer de doublon.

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


# L'API renvoie 20 éléments par page : on en demande assez pour tout voir.
PAGE = "?q=(page_size:100)"

MOIS = ("(ARRAY['01 janv.','02 févr.','03 mars','04 avril','05 mai','06 juin','07 juil.',"
        "'08 août','09 sept.','10 oct.','11 nov.','12 déc.'])[mois]")

# Jeux de données : une requête SQL lisible par dataset, avec des colonnes en français.
# Superset 4.1 relit chaque nom de colonne comme du SQL : au plus deux mots, ou « mot (mot) ».
REQUETES = {
    # Décision du jour
    "jour_suivi": """
        SELECT to_char(calcule_le, 'DD/MM/YYYY HH24:MI') AS "Calculé le",
               parcelles_suivies AS "Parcelles suivies", points_suivis AS "Points météo",
               parcelles_incompletes AS "Données incomplètes",
               alertes_prevision AS "Alertes (règle)", alertes_modele AS "Alertes (modèle)"
        FROM service.suivi_live""",
    "jour_parcelles": """
        SELECT code_parcelle AS "Parcelle", region AS "Région", culture AS "Culture",
               round(deficit_futur_7j::numeric, 1) AS "Déficit (mm)",
               round(humidite_sol_moy::numeric, 3) AS "Humidité sol",
               round(probabilite_modele::numeric, 2) AS "Probabilité modèle",
               CASE WHEN alerte_prevision = 1 THEN 'À irriguer'
                    WHEN alerte_prevision = 0 THEN 'Pas nécessaire'
                    ELSE 'Données incomplètes' END AS "Décision",
               coalesce(alerte_prevision, 0) AS alerte
        FROM service.alertes_live""",
    "jour_a_irriguer": """
        SELECT code_parcelle AS "Parcelle", region AS "Région", culture AS "Culture",
               round(deficit_futur_7j::numeric, 1) AS "Déficit (mm)",
               round(humidite_sol_moy::numeric, 3) AS "Humidité sol",
               round(probabilite_modele::numeric, 2) AS "Probabilité modèle"
        FROM service.alertes_live WHERE alerte_prevision = 1""",
    # Analyse de l'historique
    "histo_saison": f"""
        SELECT {MOIS} AS "Mois",
               max(CASE WHEN indicateur = 'part_alertes' THEN 100 * valeur END) AS part_besoin,
               max(CASE WHEN indicateur = 'deficit_moyen' THEN valeur END) AS deficit
        FROM service.cube_region_mois WHERE region = 'Toutes regions' AND mois > 0 GROUP BY mois""",
    "histo_region_mois": f"""
        SELECT region AS "Région", {MOIS} AS "Mois", round((100 * valeur)::numeric) AS part_besoin
        FROM service.cube_region_mois
        WHERE indicateur = 'part_alertes' AND mois > 0 AND region <> 'Toutes regions'""",
    "histo_annees": """
        SELECT extract(year FROM date)::int::text AS "Année",
               sum(pluie_mm) / count(DISTINCT point_id) AS pluie,
               sum(et0_mm) / count(DISTINCT point_id) AS et0
        FROM service.meteo_journalier WHERE date < '2025-01-01' GROUP BY 1""",
    "histo_carte": """
        SELECT code_parcelle AS "Parcelle", region AS "Région",
               round(max(longitude)::numeric, 1) AS longitude, round(max(latitude)::numeric, 1) AS latitude,
               round(100 * avg(irrigation_necessaire), 1) AS part_besoin
        FROM service.indicateurs_parcelles GROUP BY 1, 2""",
    "histo_alertes": """
        SELECT code_parcelle AS "Parcelle", region AS "Région", culture AS "Culture",
               round(deficit_hydrique_7j::numeric, 1) AS "Déficit (mm)",
               round(pluie_7j::numeric, 1) AS "Pluie (mm)",
               round(humidite_sol_moy::numeric, 3) AS "Humidité sol"
        FROM service.alertes""",
    "histo_modeles": """
        SELECT CASE modele WHEN 'foret_aleatoire' THEN 'Forêt aléatoire'
                           ELSE 'Régression logistique' END AS "Modèle", mesure AS "Mesure", valeur
        FROM service.metriques_modele,
             LATERAL (VALUES ('AUC', auc), ('F1', f1), ('Précision', precision), ('Rappel', rappel))
             AS v(mesure, valeur)""",
    "histo_modele_mois": f"""
        SELECT {MOIS} AS "Mois",
               CASE modele WHEN 'foret_aleatoire' THEN 'Forêt aléatoire'
                           ELSE 'Régression logistique' END AS "Modèle", 100 * rappel AS rappel
        FROM service.metriques_modele_mois""",
    "source_donnees": """
        SELECT 'Données météo : Open-Meteo (licence CC BY 4.0, usage non commercial). ' ||
               'Pipeline Kappa : Kafka, Bronze, Silver, Gold, PostgreSQL de service.' AS source""",
}


COULEURS = {
    "À irriguer": "#D1495B", "Pas nécessaire": "#7FB7BE", "Données incomplètes": "#9A9A9A",
    "Pluie": "#2E86AB", "Eau évaporée (ET0)": "#F2A541",
    "Forêt aléatoire": "#2A7F62", "Régression logistique": "#A0A7B4",
}


def trouver_dataset(client, nom):
    """Crée ou met à jour un dataset à partir de sa requête SQL."""
    sql = " ".join(REQUETES[nom].split())
    for dataset in client.get(f"/api/v1/dataset/{PAGE}")["result"]:
        if dataset["table_name"] == nom and dataset.get("schema") == "service":
            client.put(f"/api/v1/dataset/{dataset['id']}", {"sql": sql})
            client.put(f"/api/v1/dataset/{dataset['id']}/refresh", {})
            return dataset["id"]
    dataset = client.post("/api/v1/dataset/", {
        "database": BASE_ID, "schema": "service", "table_name": nom, "sql": sql,
    })
    return dataset["id"]


def mesure(sql, nom):
    """Une mesure calculée, avec le nom affiché dans la légende."""
    return {"expressionType": "SQL", "sqlExpression": sql, "label": nom, "optionName": f"metric_{nom}"}


def contexte_requete(dataset_id, params):
    colonnes = params.get("all_columns") or [
        c for c in [params.get("x_axis"), params.get("entity"), params.get("series")] if c
    ]
    groupes = params.get("groupby") or []
    colonnes = colonnes + (groupes if isinstance(groupes, list) else [groupes])
    mesures = params.get("metrics") or [
        params[c] for c in ("metric", "x", "y", "size") if isinstance(params.get(c), dict)
    ]
    return json.dumps({
        "datasource": {"id": dataset_id, "type": "table"},
        "force": False,
        "queries": [{
            "columns": colonnes, "metrics": mesures, "filters": [],
            "orderby": [json.loads(o) for o in params.get("order_by_cols", [])],
            "row_limit": params.get("row_limit", 1000), "extras": {"having": "", "where": ""},
        }],
        "form_data": params,
        "result_type": "full",
        "result_format": "json",
    })


def creer_chart(client, nom, viz_type, dataset, params, ancien=None):
    """Crée le graphique, ou met à jour celui qui porte ce nom (ou son ancien nom)."""
    dataset_id = DATASETS[dataset]
    params = {"adhoc_filters": [], **params, "datasource": f"{dataset_id}__table", "viz_type": viz_type}
    contenu = {
        "slice_name": nom,
        "viz_type": viz_type,
        "datasource_id": dataset_id,
        "datasource_type": "table",
        "params": json.dumps(params),
        "query_context": contexte_requete(dataset_id, params),
    }
    existants = {c["slice_name"]: c["id"] for c in client.get(f"/api/v1/chart/{PAGE}")["result"]}
    identifiant = existants.get(nom) or existants.get(ancien)
    if identifiant:
        client.put(f"/api/v1/chart/{identifiant}", contenu)
    else:
        identifiant = client.post("/api/v1/chart/", contenu)["id"]
    print(f"Graphique pret : {nom} ({identifiant})")
    return identifiant


def tableau(colonnes, tri, lignes=25, **options):
    return {"query_mode": "raw", "all_columns": colonnes, "row_limit": lignes,
            "order_by_cols": [json.dumps(tri)] if tri else [], "show_cell_bars": False, **options}


def barres(axe, mesures, **options):
    return {"x_axis": axe, "metrics": mesures, "groupby": [], "row_limit": 1000,
            "x_axis_sort_asc": True, "x_axis_sort": axe, "show_legend": len(mesures) > 1,
            "rich_tooltip": True, "show_value": True, "y_axis_format": ".0f", **options}


def nuage(entite, serie, x, y, taille, titre_x, titre_y, **options):
    return {"entity": entite, "series": serie, "x": x, "y": y, "size": taille,
            "x_axis_label": titre_x, "y_axis_label": titre_y, "x_axis_title_margin": 30,
            "y_axis_title_margin": 40, "row_limit": 1000, "opacity": 0.7, "show_legend": True, **options}


def construire_position(titre, lignes):
    """Place les blocs. Un bloc : (texte, largeur, hauteur) ou (id de graphique, largeur, hauteur)."""
    position = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "parents": ["ROOT_ID"],
                    "children": [f"ROW-{n}" for n in range(len(lignes))]},
        "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": titre}},
    }
    for n, blocs in enumerate(lignes):
        parents = ["ROOT_ID", "GRID_ID"]
        cles = []
        for m, (contenu, largeur, hauteur) in enumerate(blocs):
            texte = isinstance(contenu, str)
            cle = f"{'MARKDOWN' if texte else 'CHART'}-{n}-{m}"
            cles.append(cle)
            position[cle] = {
                "type": "MARKDOWN" if texte else "CHART", "id": cle, "children": [],
                "parents": [*parents, f"ROW-{n}"],
                "meta": {"width": largeur, "height": hauteur,
                         **({"code": contenu} if texte else {"chartId": contenu})},
            }
        position[f"ROW-{n}"] = {
            "type": "ROW", "id": f"ROW-{n}", "children": cles, "parents": parents,
            "meta": {"background": "BACKGROUND_TRANSPARENT"},
        }
    return position


def publier_dashboard(client, titre, slug, lignes, ancien=None):
    existants = {d["dashboard_title"]: d["id"] for d in client.get(f"/api/v1/dashboard/{PAGE}")["result"]}
    identifiant = existants.get(titre) or existants.get(ancien)
    if not identifiant:
        identifiant = client.post("/api/v1/dashboard/", {"dashboard_title": titre, "published": True})["id"]
    position = construire_position(titre, lignes)
    client.put(f"/api/v1/dashboard/{identifiant}", {
        "dashboard_title": titre,
        "slug": slug,
        "position_json": json.dumps(position),
        # Superset rattache les graphiques au dashboard a partir de
        # json_metadata.positions (champ meta.chartId de chaque bloc).
        "json_metadata": json.dumps({
            "positions": position, "default_filters": "{}", "label_colors": COULEURS,
        }),
        "published": True,
    })
    print(f"Dashboard pret : {URL}/superset/dashboard/{slug}/")


def dashboard_du_jour(client):
    alertes = creer_chart(
        client, "Parcelles à irriguer aujourd'hui", "big_number_total", "jour_a_irriguer",
        {"metric": mesure("COUNT(*)", "Parcelles"), "subheader": "déficit prévu > 25 mm et sol < 0,15",
         "y_axis_format": ",d"},
        ancien="Parcelles en alerte (live)",
    )
    suivi = creer_chart(
        client, "Dernier calcul", "table", "jour_suivi",
        tableau(["Calculé le", "Parcelles suivies", "Points météo", "Données incomplètes",
                 "Alertes (règle)", "Alertes (modèle)"], None, 5),
        ancien="Suivi live - derniere execution",
    )
    regle = creer_chart(
        client, "La règle en image : en haut à gauche, il faut irriguer", "bubble_v2", "jour_parcelles",
        nuage("Parcelle", "Décision", mesure('MAX("Humidité sol")', "Humidité du sol"),
              mesure('MAX("Déficit (mm)")', "Déficit prévu (mm)"), mesure("1", "Taille"),
              "Humidité du sol (sec à gauche, seuil 0,15)", "Déficit prévu sur 7 jours, en mm (seuil 25)",
              max_bubble_size="10", x_axis_format=".2f", y_axis_format=",.0f"),
    )
    regions = creer_chart(
        client, "Déficit d'eau prévu par région (moyenne, mm)", "echarts_timeseries_bar", "jour_parcelles",
        barres("Région", [mesure('AVG("Déficit (mm)")', "Déficit prévu (mm)")],
               orientation="horizontal", x_axis_sort="Déficit prévu (mm)"),
        ancien="Alertes live par region",
    )
    a_irriguer = creer_chart(
        client, "Liste des parcelles à irriguer (déficit prévu sur 7 jours)", "table", "jour_a_irriguer",
        tableau(["Parcelle", "Région", "Culture", "Déficit (mm)", "Humidité sol",
                 "Probabilité modèle"], ["Déficit (mm)", False], 180),
        ancien="Parcelles a irriguer (live)",
    )
    toutes = creer_chart(
        client, "Toutes les parcelles suivies (recherche possible)", "table", "jour_parcelles",
        tableau(["Parcelle", "Région", "Culture", "Déficit (mm)", "Humidité sol",
                 "Probabilité modèle", "Décision"], ["Parcelle", True], 1000,
                include_search=True, page_length=10),
        ancien="Parcelles a surveiller - modele (live)",
    )
    publier_dashboard(client, "IrrigationFlow Maroc - Décision du jour", "decision", [
        [("## Que faut-il irriguer cette semaine ?\n"
          "Météo d'aujourd'hui et prévision à 7 jours, recalculées toutes les heures. "
          "Pour l'historique, voir [Analyse 2015-2025](/superset/dashboard/analyse/).", 12, 14)],
        [(alertes, 4, 28), (suivi, 8, 28)],
        [(regle, 7, 55), (regions, 5, 55)],
        [(a_irriguer, 12, 48)],
        [(toutes, 12, 65)],
        [(SOURCE, 12, 16)],
    ], ancien="IrrigationFlow Maroc")


def dashboard_analyse(client):
    alertes = creer_chart(
        client, "Parcelles en alerte au 23 novembre 2025", "big_number_total", "histo_alertes",
        {"metric": mesure("COUNT(*)", "Parcelles"), "subheader": "dernier jour dont on connaît la suite",
         "y_axis_format": ",d"},
        ancien="Parcelles en alerte",
    )
    pluie = creer_chart(
        client, "Pluie moyenne par an", "big_number_total", "histo_annees",
        {"metric": mesure("AVG(pluie)", "Pluie"), "subheader": "mm par an, de 2015 à 2024", "y_axis_format": ".0f"},
    )
    et0 = creer_chart(
        client, "Eau évaporée par an (ET0)", "big_number_total", "histo_annees",
        {"metric": mesure("AVG(et0)", "ET0"), "subheader": "mm par an, de 2015 à 2024", "y_axis_format": ".0f"},
    )
    besoin = creer_chart(
        client, "Quand faut-il irriguer ? Part des jours où l'eau manque (%)", "echarts_timeseries_bar",
        "histo_saison", barres("Mois", [mesure("MAX(part_besoin)", "Jours avec besoin (%)")]),
    )
    annees = creer_chart(
        client, "Pluie reçue et eau évaporée, par année (mm)", "echarts_timeseries_bar", "histo_annees",
        barres("Année", [mesure("MAX(pluie)", "Pluie"), mesure("MAX(et0)", "Eau évaporée (ET0)")],
               xAxisForceCategorical=True),
    )
    chaleur = creer_chart(
        client, "Où et quand l'eau manque : région x mois (% des jours)", "heatmap_v2", "histo_region_mois",
        {"x_axis": "Mois", "groupby": "Région", "metric": mesure("MAX(part_besoin)", "Jours avec besoin (%)"),
         "sort_x_axis": "alpha_asc", "sort_y_axis": "value_asc", "normalize_across": "heatmap",
         "linear_color_scheme": "oranges", "legend_type": "continuous", "show_legend": True,
         "show_values": True, "show_percentage": False, "y_axis_format": ",.0f", "row_limit": 1000,
         "xscale_interval": 1, "yscale_interval": 1, "left_margin": "auto", "bottom_margin": "auto",
         "value_bounds": [0, 100], "border_radius": 0},
        ancien="Cube analytique par region",
    )
    carte = creer_chart(
        client, "Les 180 parcelles : plus le cercle est grand, plus l'eau manque souvent", "bubble_v2",
        "histo_carte",
        nuage("Parcelle", "Région", mesure("MAX(longitude)", "Longitude"), mesure("MAX(latitude)", "Latitude"),
              mesure("MAX(part_besoin)", "Jours avec besoin (%)"), "Longitude (ouest à gauche)",
              "Latitude (nord en haut)", max_bubble_size="25", x_axis_format=".0f", y_axis_format=".0f",
              truncateYAxis=True, y_axis_bounds=[25, 37]),
    )
    cultures = creer_chart(
        client, "Alertes du 23 novembre 2025 par culture", "echarts_timeseries_bar", "histo_alertes",
        barres("Culture", [mesure("COUNT(*)", "Parcelles en alerte")]),
        ancien="Alertes par culture",
    )
    liste = creer_chart(
        client, "Parcelles en alerte au 23 novembre 2025 (déficit des 7 jours précédents)", "table", "histo_alertes",
        tableau(["Parcelle", "Région", "Culture", "Déficit (mm)", "Pluie (mm)", "Humidité sol"],
                ["Déficit (mm)", False]),
        ancien="Parcelles a irriguer en priorite",
    )
    modeles = creer_chart(
        client, "Quel modèle est le meilleur ? Scores sur 2024-2025", "echarts_timeseries_bar", "histo_modeles",
        barres("Mesure", [mesure("MAX(valeur)", "Score")], groupby=["Modèle"], show_legend=True,
               y_axis_format=".2f"),
        ancien="Scores des modeles",
    )
    modele_mois = creer_chart(
        client, "Besoins retrouvés par le modèle, mois par mois (rappel, %)", "echarts_timeseries_line",
        "histo_modele_mois",
        barres("Mois", [mesure("MAX(rappel)", "Rappel (%)")], groupby=["Modèle"], show_legend=True,
               show_value=False, markerEnabled=True, markerSize=6),
    )
    publier_dashboard(client, "IrrigationFlow Maroc - Analyse 2015-2025", "analyse", [
        [("## Comprendre 11 ans de météo agricole\n"
          "Ces graphiques décrivent le **passé** (2015 à novembre 2025) : ils servent à comparer et à "
          "entraîner le modèle. Pour agir, voir [Décision du jour](/superset/dashboard/decision/).", 12, 14)],
        [(pluie, 4, 26), (et0, 4, 26), (alertes, 4, 26)],
        [(besoin, 6, 50), (annees, 6, 50)],
        [(chaleur, 12, 65)],
        [(carte, 12, 70)],
        [("## Le modèle est-il fiable ?\nIl apprend sur 2015-2023, puis il est noté sur 2024-2025. "
          "Il est très bon en été et moins sûr de novembre à janvier.", 12, 14)],
        [(modeles, 6, 50), (modele_mois, 6, 50)],
        [("## Dernier jour de l'historique : 23 novembre 2025\n"
          "Ces alertes ne concernent **pas** la semaine en cours.", 12, 14)],
        [(cultures, 5, 45), (liste, 7, 45)],
        [(SOURCE, 12, 16)],
    ])


def main() -> None:
    client = ClientSuperset()
    client.connecter()
    print("Connexion Superset OK.")

    global BASE_ID, DATASETS, SOURCE
    BASE_ID = trouver_base(client)
    DATASETS = {nom: trouver_dataset(client, nom) for nom in REQUETES}
    print(f"Jeux de donnees prets : {len(DATASETS)}")

    # Attribution de la source, obligatoire avec la licence CC BY 4.0.
    SOURCE = creer_chart(
        client, "Source des données", "table", "source_donnees",
        tableau(["source"], None, 1), ancien="Source des donnees",
    )
    dashboard_du_jour(client)
    dashboard_analyse(client)


if __name__ == "__main__":
    main()
