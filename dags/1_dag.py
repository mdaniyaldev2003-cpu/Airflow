from airflow.sdk import dag,task
@dag(
        dag_id="First_dag",
)
def First_dag():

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
    first=First_task()
    second=Second_task()
    third=Third_task()

    first >> second >> third

First_dag()            