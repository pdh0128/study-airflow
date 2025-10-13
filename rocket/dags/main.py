import json
import pathlib

import airflow
import requests
import requests.exceptions as request_exceptions
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta

start_date = datetime.now() - timedelta(days=14)

dag = DAG(
    dag_id="download_rocket", # dag 이름
    start_date=start_date,
    schedule="@daily"
)

ROCKET_LAUNCH_JSON_PATH = "/tmp/images/launches.json"
ROCKET_LAUNCH_URL = "https://ll.thespacedevs.com/2.3.0/launches/upcoming"

download_lauches=BashOperator(
    task_id="download_lauches", # 태스크 이름
    bash_command=f"mkdir -p /tmp/images && curl -o {ROCKET_LAUNCH_JSON_PATH} -L '{ROCKET_LAUNCH_URL}'",
    dag=dag
)

def _get_pictures():
    # 경로가 존재하는지 확인
    pathlib.Path("/tmp/images").mkdir(parents=True, exist_ok=True)

    # launches.json 파일에 있는 모든 그림 파일을 다운로드
    with open(ROCKET_LAUNCH_JSON_PATH) as f:
        lauches = json.load(f)
        images_urls = [lauches['image']['image_url'] for lauches in lauches['results']]
        for image_url in images_urls:
            try:
                response = requests.get(image_url)

                image_filename = image_url.split("/")[-1]
                target_file = f"/tmp/images/{image_filename}"
                with open(target_file, "wb") as f:
                    f.write(response.content)
                print(f"Downloaded {image_url} to {target_file}")
            except request_exceptions.MissingSchema:
                print(f"Failed to download {image_url}1")
            except request_exceptions.ConnectionError:
                print(f"Failed to download {image_url}2")

get_pictures = PythonOperator(
    task_id="get_pictures",
    python_callable=_get_pictures,
    dag=dag
)

# operator는 task_id와 dag가 공통 속성

notify = BashOperator(
    task_id="notify",
    bash_command="echo There are now $(ls /tmp/images/ | wc -l) images",
    dag=dag
)

download_lauches >> get_pictures >> notify