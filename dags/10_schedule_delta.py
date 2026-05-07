from airflow.sdk import dag, task
import pendulum
from datetime import timedelta
from airflow.timetables.trigger import DeltaTriggerTimetable

@dag(
        dag_id="delta_schedule_dag",
        start_date=pendulum.datetime(2026, 1, 26, tz="UTC"),
        schedule=DeltaTriggerTimetable(timedelta(days=3)),
        end_date=pendulum.datetime(2026, 1, 26, tz="UTC"),
        is_paused_upon_creation=False,
        catchup=True
)
def delta_schedule_dag():

    @task.python
    def First_task():
        print("This is first task")

    @task.python
    def Second_task():
        print("This is Second task")

    @task.python
    def Third_task():
        print("This is Third task dag complete")

    first = First_task()
    second = Second_task()
    third = Third_task()

    first >> second >> third

delta_schedule_dag()