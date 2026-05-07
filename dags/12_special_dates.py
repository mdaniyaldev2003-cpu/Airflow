from airflow.sdk import dag, task
import pendulum
from airflow.timetables.events import EventsTimetable

special_dates = EventsTimetable(event_dates=[
    pendulum.datetime(2026, 1, 1, tz="UTC"),
    pendulum.datetime(2026, 1, 15, tz="UTC"),
    pendulum.datetime(2026, 1, 26, tz="UTC"),
    pendulum.datetime(2026, 1, 30, tz="UTC"),
])

@dag(
    schedule=special_dates,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    end_date=pendulum.datetime(2026, 1, 31, tz="UTC"),
    catchup=True,
)
def special_event_dag():

    @task.python
    def special_event_date(**context):
        execution_date = context["logical_date"]
        print(f"Running DAG for event date: {execution_date}")

    special_event_date()

special_event_dag()