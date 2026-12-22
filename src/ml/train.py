"""Étape 9 : modèles Spark MLlib et suivi MLflow.

Deux modèles sont comparés sur la même cible :
  1. régression logistique (modèle simple, de référence) ;
  2. forêt aléatoire (modèle non linéaire).

Le découpage est TEMPOREL : entraînement jusqu'au 24 décembre 2023, test à
partir du 1er janvier 2024. Les 7 jours entre les deux sont écartés : leur cible
dépend de la météo de janvier 2024, qui appartient au test. On ne mélange jamais les lignes au hasard, sinon le modèle verrait le
futur et les scores seraient trompeurs.

Métriques : AUC, F1, précision, rappel et matrice de confusion.
Résultats écrits dans reports/ml_metrics.json, gold/metriques_modele et MLflow.

Lancement :
    bash infra/spark/run.sh src/ml/train.py
"""

import json
import os
import sys
from datetime import datetime, timezone

# Le module common.py est dans src/lakehouse : on l'ajoute au chemin.
sys.path.insert(0, "/projet/src/lakehouse")

from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator, MulticlassClassificationEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql.functions import avg, col, count, month, sum as sum_spark, when

from common import chemin, session

# La cible regarde 7 jours en avant : on laisse 7 jours entre les deux périodes.
FIN_ENTRAINEMENT = "2023-12-24"
DEBUT_TEST = "2024-01-01"

FEATURES_NUMERIQUES = [
    "surface_ha",
    "temperature_moy",
    "humidite_moy",
    "vent_moy",
    "humidite_sol_moy",
    "pluie_7j",
    "pluie_30j",
    "et0_7j",
    "deficit_hydrique_7j",
    "anomalie_temp",
    "mois",
    "jour_annee",
]


def preparer(spark):
    donnees = spark.read.format("delta").load(chemin("gold", "features_ml"))

    # La culture est une catégorie : StringIndexer lui donne un numéro.
    indexeur = StringIndexer(inputCol="culture", outputCol="culture_index", handleInvalid="keep")
    modele_index = indexeur.fit(donnees)
    # Sauvegardé avec le modèle : le live doit réutiliser les mêmes numéros.
    modele_index.write().overwrite().save(chemin("gold", "model_index_culture"))
    donnees = modele_index.transform(donnees)

    assembleur = VectorAssembler(
        inputCols=FEATURES_NUMERIQUES + ["culture_index"],
        outputCol="features",
        handleInvalid="skip",
    )
    donnees = assembleur.transform(donnees).select(
        "date", "features", col("irrigation_necessaire").cast("double").alias("label")
    )

    entrainement = donnees.filter(col("date") <= FIN_ENTRAINEMENT)
    test = donnees.filter(col("date") >= DEBUT_TEST)
    return entrainement, test


def evaluer(predictions) -> dict:
    auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction").evaluate(predictions)

    f1 = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="f1"
    ).evaluate(predictions)
    precision = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="precisionByLabel", metricLabel=1.0
    ).evaluate(predictions)
    rappel = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="recallByLabel", metricLabel=1.0
    ).evaluate(predictions)
    exactitude = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy"
    ).evaluate(predictions)

    vrais_positifs = predictions.filter((col("label") == 1) & (col("prediction") == 1)).count()
    faux_positifs = predictions.filter((col("label") == 0) & (col("prediction") == 1)).count()
    vrais_negatifs = predictions.filter((col("label") == 0) & (col("prediction") == 0)).count()
    faux_negatifs = predictions.filter((col("label") == 1) & (col("prediction") == 0)).count()

    return {
        "auc": round(auc, 4),
        "f1": round(f1, 4),
        "precision": round(precision, 4),
        "rappel": round(rappel, 4),
        "exactitude": round(exactitude, 4),
        "matrice_confusion": {
            "vrais_positifs": vrais_positifs,
            "faux_positifs": faux_positifs,
            "vrais_negatifs": vrais_negatifs,
            "faux_negatifs": faux_negatifs,
        },
        "lignes_test": predictions.count(),
    }


def evaluer_par_mois(predictions) -> list[dict]:
    """Rappel et précision par mois : le score global cache les saisons."""
    positif = when(col("prediction") == 1, 1).otherwise(0)
    vrai_positif = when((col("prediction") == 1) & (col("label") == 1), 1).otherwise(0)
    lignes = (
        predictions.groupBy(month("date").alias("mois"))
        .agg(
            count("*").alias("lignes"),
            avg("label").alias("part_besoin"),
            sum_spark("label").alias("besoins"),
            sum_spark(positif).alias("alertes"),
            sum_spark(vrai_positif).alias("trouves"),
        )
        .orderBy("mois")
        .collect()
    )
    return [
        {
            "mois": l["mois"],
            "lignes_test": l["lignes"],
            "part_besoin": round(l["part_besoin"], 4),
            "rappel": round(l["trouves"] / l["besoins"], 4) if l["besoins"] else None,
            "precision": round(l["trouves"] / l["alertes"], 4) if l["alertes"] else None,
        }
        for l in lignes
    ]


def entrainer(nom, modele, entrainement, test):
    modele_entraine = modele.fit(entrainement)
    predictions = modele_entraine.transform(test)
    metriques = evaluer(predictions)
    metriques["par_mois"] = evaluer_par_mois(predictions)
    metriques["modele"] = nom
    print(f"{nom} : {json.dumps(metriques, ensure_ascii=False)}")

    # MLflow garde la trace des paramètres et des scores.
    try:
        import mlflow

        mlflow.set_tracking_uri(os.getenv("MLFLOW_TRACKING_URI", "http://mlflow:5000"))
        mlflow.set_experiment("irrigationflow")
        with mlflow.start_run(run_name=nom):
            for cle in ("auc", "f1", "precision", "rappel", "exactitude", "lignes_test"):
                mlflow.log_metric(cle, metriques[cle])
            mlflow.log_param("modele", nom)
            mlflow.log_param("seuil_deficit_mm", 25)
            mlflow.log_param("seuil_humidite_sol", 0.15)
            mlflow.log_param("fin_entrainement", FIN_ENTRAINEMENT)
            mlflow.log_param("debut_test", DEBUT_TEST)
            # Le modèle est sauvegardé dans Gold ; MLflow garde son emplacement.
            mlflow.log_param("emplacement_modele", chemin("gold", f"model_{nom}"))
            for cle, valeur in metriques["matrice_confusion"].items():
                mlflow.log_metric(cle, valeur)
        print(f"MLflow : run {nom} enregistre")
    except Exception as erreur:  # noqa: BLE001 - un MLflow arrêté ne bloque pas l'entraînement
        print(f"MLflow indisponible ({erreur}), scores gardes localement")

    return modele_entraine, metriques


def main() -> None:
    spark = session("irrigationflow-ml")
    entrainement, test = preparer(spark)
    lignes_entrainement = entrainement.count()
    print(f"Entrainement : {lignes_entrainement} lignes, test : {test.count()} lignes")

    # Régression logistique : rapide et interprétable, sert de référence.
    logistique = LogisticRegression(maxIter=50, regParam=0.1, labelCol="label")
    modele_log, metriques_log = entrainer("regression_logistique", logistique, entrainement, test)

    # Forêt aléatoire : capte les interactions entre variables.
    foret = RandomForestClassifier(numTrees=80, maxDepth=6, seed=42, labelCol="label")
    modele_foret, metriques_foret = entrainer("foret_aleatoire", foret, entrainement, test)

    resultats = {
        "genere_le": datetime.now(timezone.utc).isoformat(),
        "cible": "irrigation necessaire dans les 7 prochains jours",
        "decoupage": f"entrainement <= {FIN_ENTRAINEMENT}, test >= {DEBUT_TEST}",
        "lignes_entrainement": lignes_entrainement,
        "modeles": [metriques_log, metriques_foret],
    }
    os.makedirs("/projet/reports", exist_ok=True)
    with open("/projet/reports/ml_metrics.json", "w", encoding="utf-8") as fichier:
        json.dump(resultats, fichier, ensure_ascii=False, indent=2)

    # Une petite table Delta pour l'export vers le dashboard.
    lignes = [
        (m["modele"], float(m["auc"]), float(m["f1"]), float(m["precision"]), float(m["rappel"]), float(m["exactitude"]))
        for m in resultats["modeles"]
    ]
    tableau = spark.createDataFrame(
        lignes, ["modele", "auc", "f1", "precision", "rappel", "exactitude"]
    )
    (
        tableau.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .save(chemin("gold", "metriques_modele"))
    )

    modele_foret.write().overwrite().save(chemin("gold", "model_foret_aleatoire"))
    modele_log.write().overwrite().save(chemin("gold", "model_regression_logistique"))
    print("Modeles enregistres dans le lakehouse.")
    spark.stop()


if __name__ == "__main__":
    main()
