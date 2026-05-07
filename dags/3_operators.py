from airflow.sdk import dag,task
from airflow.operators.bash import BashOperator
@dag(
        dag_id="operator_dag",
)
def operator_dag():

    @task.python
    def First_task():
        print("This is first task")

    @task.python
    def Second_task():
            print("This is Second task")
    @task.bash
    def bash_task_modern():
            return "echo https://airflow.apache.org/"
    
    bash_task_old=BashOperator(
          task_id="bash_task_old",
          bash_command="echo https://airflow.apache.org/"
        )
           

    #defining tha task dependencies
    first=First_task()
    second=Second_task()
    bash_modern=bash_task_modern()
    bash_old=bash_task_old

    first >> second >> bash_modern >> bash_old

operator_dag()            