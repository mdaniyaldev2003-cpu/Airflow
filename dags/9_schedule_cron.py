from airflow.sdk import dag, task
import pendulum
from airflow.timetables.trigger import CronTriggerTimetable

@dag(
        dag_id="schedule_cron_dag",
        start_date=pendulum.datetime(2026, 1, 26, tz="UTC"),
        schedule=CronTriggerTimetable("0 16 * * MON-FRI", timezone="UTC"),
        end_date=pendulum.datetime(2026, 1, 26, tz="UTC"),
        is_paused_upon_creation=False,
        catchup=True
)
def schedule_cron_dag():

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

schedule_cron_dag()