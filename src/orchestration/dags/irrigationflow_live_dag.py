"""DAG Airflow de la décision live, exécuté toutes les heures.

Les données du jour traversent les trois couches du médaillon :
  1. meteo_live    : live_meteo.py interroge Open-Meteo et publie dans Kafka
                     (meteo.live) les jours manquants, la journée en cours et
                     la prévision à 7 jours ;
  2. bronze_live   : copie brute de meteo.live et des changements de parcelles ;
  3. silver_live   : contrôle Great Expectations à l'entrée, puis nettoyage ;
  4. gold_live     : indicateurs et règle, avec les fonctions de l'historique ;
  5. decision_live : probabilité du modèle et écriture dans PostgreSQL.

Si une tâche échoue, les suivantes ne tournent pas : les dashboards gardent
le dernier résultat valable, avec sa date.

Le DAG est actif dès sa création ; le pipeline historique reste manuel
(schedule=None) pour ne pas relancer de gros calculs sans le vouloir.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

SOUMISSION = "docker exec irrigationflow-spark bash /projet/infra/spark/submit.sh"

with DAG(
    dag_id="irrigationflow_live",
    description="Open-Meteo -> Kafka -> Bronze -> Silver -> Gold -> modele -> dashboards",
    start_date=datetime(2026, 12, 1),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["irrigationflow", "live"],
) as dag:

    meteo_live = BashOperator(
        task_id="meteo_live",
        bash_command=(
            "docker exec -e KAFKA_BOOTSTRAP=kafka:29092 -e TOPIC_METEO_LIVE=meteo.live "
            "irrigationflow-spark python3 /projet/src/ingestion/live_meteo.py --once"
        ),
    )

    bronze_live = BashOperator(
        task_id="bronze_live",
        bash_command=f"{SOUMISSION} src/lakehouse/bronze_stream.py --live",
    )

    silver_live = BashOperator(
        task_id="silver_live",
        bash_command=f"{SOUMISSION} src/lakehouse/silver.py --live",
    )

    gold_live = BashOperator(
        task_id="gold_live",
        bash_command=f"{SOUMISSION} src/lakehouse/gold.py --live",
    )

    decision_live = BashOperator(
        task_id="decision_live",
        bash_command=f"{SOUMISSION} src/ml/predire_live.py",
    )

    meteo_live >> bronze_live >> silver_live >> gold_live >> decision_live
