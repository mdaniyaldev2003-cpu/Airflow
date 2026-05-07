from airflow.sdk import dag
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
import pendulum


@dag(
    dag_id="dag_orchestrater_parent",
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
)
def dag_orchestrater_parent():

    triger_first_dag = TriggerDagRunOperator(
        task_id="trigger_first_orchestrater_dag",
        trigger_dag_id="First_orchestrater_dag",
    )

    triger_second_dag = TriggerDagRunOperator(
        task_id="trigger_second_orchestrater_dag",
        trigger_dag_id="Second_orchestrater_dag",
        wait_for_completion=True,
    )

    triger_first_dag >> triger_second_dag


dag_orchestrater_parent()