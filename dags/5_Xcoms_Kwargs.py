from airflow.sdk import dag, task

@dag(
    dag_id="xcoms_dag_manual",
    schedule=None,
    catchup=False
)
def Xcoms_dag_manual():

    @task.python(task_id="first_task")
    def First_task(**kwargs):
        ti = kwargs['ti']
        print("Extracting data")

        fetched_data = {"data": [1, 2, 3, 4, 5]}
        ti.xcom_push(key='return_result', value=fetched_data)

    @task.python(task_id="second_task")
    def Second_task(**kwargs):
        ti = kwargs['ti']

        fetched_data = ti.xcom_pull(
            task_ids='first_task',
            key='return_result'
        )

        print("Transforming data .. this is second task")

        data_list = fetched_data['data']
        transformed_data = [x * 2 for x in data_list]

        transformed_data_dict = {"transf_data": transformed_data}
        ti.xcom_push(key='return_result', value=transformed_data_dict)

    @task.python(task_id="third_task")
    def Third_task(**kwargs):
        ti = kwargs['ti']

        load_data = ti.xcom_pull(
            task_ids='second_task',
            key='return_result'
        )

        return load_data

    first = First_task()
    second = Second_task()
    third = Third_task()

    first >> second >> third


Xcoms_dag_manual()