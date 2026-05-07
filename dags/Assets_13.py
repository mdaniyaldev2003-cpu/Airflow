from airflow.sdk import asset
from pendulum import datetime
import os

@asset(
    schedule="@daily",
    uri="/opt/airflow/dags/assets/asset_file.txt",
    name="fetch_data"
)
def fetch_data():
    file_path = "/opt/airflow/dags/assets/asset_file.txt"

    os.makedirs(os.path.dirname(file_path), exist_ok=True)

    with open(file_path, "w") as f:
        f.write(f"Data fetched successfully ")

    print(f"Data written to {file_path}")