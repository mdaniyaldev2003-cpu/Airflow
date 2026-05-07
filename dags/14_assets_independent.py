from airflow.sdk import asset
import os
from Assets_13 import fetch_data

@asset(
    schedule=fetch_data,
    uri="/opt/airflow/logs/data/data_processed.txt",
    name="processed_data"
)
def processed_data():
    file_path = "/opt/airflow/logs/data/data_processed.txt"

    os.makedirs(os.path.dirname(file_path), exist_ok=True)

    with open(file_path, "w") as f:
        f.write("Data processed successfully")

    print(f"Data written to {file_path}")