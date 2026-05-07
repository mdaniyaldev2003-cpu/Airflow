from airflow.sdk import dag, task
import pendulum

@dag(
        dag_id="First_schedule_dag",
        start_date=pendulum.datetime(2026, 1, 26, tz="UTC"),
        schedule="@daily",
        is_paused_upon_creation=False,
        catchup=True
)
def First_schedule_dag():

    @task.python
    def First_task():
        print("This is first task")

    @task.python
    def Second_task():
        print("This is Second task")

    @task.python
    def Third_task():
        print("This is Third task dag complete")

    #defining tha task dependencies
    first = First_task()
    second = Second_task()
    third = Third_task()

    first >> second >> third

First_schedule_dag()