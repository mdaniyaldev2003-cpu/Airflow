from airflow.sdk import dag,task
@dag(
        dag_id="versioned_dag",
)
def versioned_dag():

    @task.python
    def First_task():
        print("This is first task")

    @task.python
    def Second_task():
            print("This is Second task")
            
    @task.python
    def Third_task():
            print("This is Third task dag complete")

    @task.python
    def version_task():
            print("This is version task dag  version 2.0!")        

    #defining tha task dependencies
    first=First_task()
    second=Second_task()
    third=Third_task()
    version=version_task()

    first >> second >> third >> version

versioned_dag()            