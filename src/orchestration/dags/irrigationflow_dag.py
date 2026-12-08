"""Étape 11 : DAG Airflow du pipeline complet.

Chaque tâche soumet un job au conteneur Spark par le client Docker
(le socket Docker est monté dans le conteneur Airflow). L'ordre est celui
du médaillon :

    Bronze meteo -> Bronze parcelles -> Silver -> Gold -> ML -> Export

Le DAG ne planifie rien automatiquement (schedule=None) : on le déclenche
à la main, ce qui évite de lancer de gros calculs sans le vouloir.
"""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

SOUMISSION = "docker exec irrigationflow-spark bash /projet/infra/spark/submit.sh"

with DAG(
    dag_id="irrigationflow_pipeline",
    description="Bronze, Silver, Gold, ML et export vers PostgreSQL",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["irrigationflow", "kappa"],
) as dag:

    verifier_spark = BashOperator(
        task_id="verifier_spark",
        bash_command="docker exec irrigationflow-spark echo 'conteneur Spark pret'",
    )

    bronze_meteo = BashOperator(
        task_id="bronze_meteo",
        bash_command=f"{SOUMISSION} src/lakehouse/bronze_stream.py",
        execution_timeout=None,
    )

    bronze_parcelles = BashOperator(
        task_id="bronze_parcelles",
        bash_command=f"{SOUMISSION} src/lakehouse/bronze_stream.py",
    )

    silver = BashOperator(
        task_id="silver_qualite",
        bash_command=f"{SOUMISSION} src/lakehouse/silver.py",
    )

    gold = BashOperator(
        task_id="gold_indicateurs",
        bash_command=f"{SOUMISSION} src/lakehouse/gold.py",
    )

    ml = BashOperator(
        task_id="ml_mlflow",
        bash_command=f"{SOUMISSION} src/ml/train.py",
    )

    export = BashOperator(
        task_id="export_postgres",
        bash_command=f"{SOUMISSION} src/serving/export_gold.py",
    )

    verifier_rapport = BashOperator(
        task_id="verifier_rapport_qualite",
        bash_command="test -f /projet/reports/quality/silver_meteo.json && echo 'rapport qualite present'",
    )

    verifier_spark >> bronze_meteo >> bronze_parcelles >> silver >> gold >> ml >> export >> verifier_rapport
