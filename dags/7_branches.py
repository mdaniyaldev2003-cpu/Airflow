from airflow.sdk import dag, task

@dag(
    dag_id="branch_dag",
)
def branch_dag():

    @task.python
    def extract_task(**kwargs):
        print("Extract data....,This is first task")
        ti = kwargs['ti']
        extracted_data_dict = {
            "api_extracted_data": [1, 2, 3],
            "db_extracted_data": [4, 5, 6],
            "s3_extracted_data": [7, 8, 9],
            "weekend_flag":"false"
        }
        ti.xcom_push(key='return_value', value=extracted_data_dict)

    @task.python
    def transform_task_api(**kwargs):
        print("Transforming data....,This is second task")
        ti = kwargs['ti']

        data = ti.xcom_pull(task_ids='extract_task', key='return_value')
        api_extracted_data = data["api_extracted_data"]

        print(f"transforming api_extracted_data: {api_extracted_data}....")
        transformed_api_data = [i * 10 for i in api_extracted_data]

        ti.xcom_push(key='return_value', value=transformed_api_data)

    @task.python
    def transforming_task_db(**kwargs):
        ti = kwargs['ti']

        data = ti.xcom_pull(task_ids='extract_task', key='return_value')
        db_extracted_data = data["db_extracted_data"]

        transformed_db_data = [i * 100 for i in db_extracted_data]

        print("Transforming DB data....")
        print(f"transformed_db_data: {transformed_db_data}....")

        ti.xcom_push(key='return_value', value=transformed_db_data)

    @task.python
    def transforming_task_s3(**kwargs):
        ti = kwargs['ti']

        data = ti.xcom_pull(task_ids='extract_task', key='return_value')
        s3_extracted_data = data["s3_extracted_data"]

        print("Transforming S3 data....")
        print(f"s3_extracted_data: {s3_extracted_data}....")

        ti.xcom_push(key='return_value', value=s3_extracted_data)

    @task.branch
    def branching_task(**kwargs):
        ti = kwargs['ti']
        weekend_flag = ti.xcom_pull(task_ids='extract_task', key='return_value')
        if weekend_flag == "true":
            return "no_load_task"
        else:
            return "load_task"    

    @task.python   # ❗ fixed (was bash — wrong)
    def load_task(**kwargs):
        print("Loading data....,This is final task")

        ti = kwargs['ti']
        api_data = ti.xcom_pull(task_ids='transform_task_api', key='return_value')
        db_data = ti.xcom_pull(task_ids='transforming_task_db', key='return_value')
        s3_data = ti.xcom_pull(task_ids='transforming_task_s3', key='return_value')

        print(f"loading api_data: {api_data}")
        print(f"loading db_data: {db_data}")
        print(f"loading s3_data: {s3_data}")

    @task.bash
    def no_load_task(**kwargs):
        print("This is no load task, it will not be executed")  
        return "echo No  Load task executeds" 

    # defining task dependencies
    extract = extract_task()

    api = transform_task_api()
    db = transforming_task_db()
    s3 = transforming_task_s3()

    load = load_task()
    no_load = no_load_task()
    decider_task = branching_task()

    # correct dependency chain
    extract >> [api, db, s3] >> decider_task >> [load, no_load]


branch_dag()