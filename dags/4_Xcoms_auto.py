from airflow.sdk import dag,task
@dag(
        dag_id="Xcoms_dag_auto",
)
def Xcoms_dag_auto():

    @task.python
    def First_task():
        print("Extracting data")
        fetched_data={"data":[1,2,3,4,5]}
        return fetched_data

    @task.python
    def Second_task(data:dict):
            fetched_data=data['data']
            transformed_data=fetched_data*2
            transformed_data_dict={"trans_data":transformed_data}
            return transformed_data
    @task.python
    def Third_task(data:dict):
            load_data=data
            return load_data 

    #defining tha task dependencies
    first=First_task()
    second=Second_task(first)
    third=Third_task(second)


Xcoms_dag_auto()            