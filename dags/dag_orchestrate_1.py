from airflow.sdk import dag, task
import os

@dag(dag_id="First_orchestrater_dag")
def First_orchestrater_dag():

    @task.python
    def first_task():
        print("This is first task")

    @task.python
    def second_task():
        print("This is second task")

    @task.python
    def third_task():
        file_path = "/opt/airflow/logs/data/output1.txt"

        os.makedirs(os.path.dirname(file_path), exist_ok=True)

        with open(file_path, "w") as f:
            f.write("Data processed successfully")

        print("File written successfully")

    first = first_task()
    second = second_task()
    third = third_task()

    first >> second >> third


First_orchestrater_dag()