from airflow.sdk import dag, task
import pendulum
from airflow.timetables.trigger import CronTriggerTimetable

@dag(
    schedule=CronTriggerTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2026, 1, 26, tz="UTC"),
    end_date=pendulum.datetime(2026, 1, 31, tz="UTC"),
    catchup=True,
)
def incremental_load_dag():

    @task.python
    def incremental_data_fetch(**kwargs):
        date_interval_start = kwargs['data_interval_start']
        date_interval_end = kwargs['data_interval_end']
        print(f"Fetching data from {date_interval_start} to {date_interval_end}")
        print("This is first task")

    @task.bash
    def incremental_data_process():
        return "echo 'Processing incremental data'"

    fetch_task = incremental_data_fetch()
    process_task = incremental_data_process()

    fetch_task >> process_task


incremental_load_dag()