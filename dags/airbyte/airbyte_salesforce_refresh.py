from airflow import DAG
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.http.sensors.http import HttpSensor
from airflow.models import Variable
from datetime import datetime, timedelta
import json
# /opt/airflow/dags/airbyte/airbyte_salesforce_refresh.py
from airbyte.airbyte_functions import refresh_airbyte_token # Assuming you have a function to refresh the token if needed
from dotenv import load_dotenv
load_dotenv()

"""
This file demonstrates a simple Airflow DAG that triggers a sync using the Airbyte API on a connection that 
is running in Airbyte Cloud, and that then waits for that sync to succeed.
The Airbyte API endpoints that are demonstrated are "sync" and "jobs" (status).
For more information, consult the Airbyte API at https://reference.airbyte.com/reference/start
"""
AIRBYTE_CONNECTION_ID = Variable.get("airbyte_connection_id")
# API_KEY = f'Bearer {Variable.get("airbyte_api_token")}'
API_KEY = refresh_airbyte_token()

default_args = {
    "owner": "airflow",
    "execution_timeout": timedelta(minutes=10),   # DAG‑level safety net
}

with DAG(dag_id='airbyte_api_sync_salesforce_refresh',
         default_args=default_args,
         schedule_interval='*/15 * * * *',  # Every 15 minutes
         start_date=datetime(2025, 5, 6, 0, 0), 
         catchup=False,
         ) as dag:

    trigger_sync = SimpleHttpOperator(
        method="POST",
        task_id='start_airbyte_sync',
        http_conn_id='airbyte_default',
        headers={
            "Content-Type":"application/json",
            "User-Agent": "fake-useragent",  
            "Accept": "application/json",
            "Authorization": API_KEY},
        endpoint=f'/v1/jobs',
        data=json.dumps({"connectionId": AIRBYTE_CONNECTION_ID, "jobType": "sync"}),
        do_xcom_push=True,
        response_filter=lambda response: response.json()['jobId'],
        log_response=True,
    )

    wait_for_sync_to_complete = HttpSensor(
        method='GET',
        task_id='wait_for_airbyte_sync',
        http_conn_id='airbyte_default',
        headers={
            "Content-Type":"application/json",
            "User-Agent": "fake-useragent",  # Airbyte cloud requires that a user agent is defined
            "Accept": "application/json",
            "Authorization": API_KEY},
        endpoint='/v1/jobs/{}'.format("{{ task_instance.xcom_pull(task_ids='start_airbyte_sync') }}"),
        poke_interval=30,  # seconds
        timeout=600,       # 10‑minute ceiling
        response_check=lambda response: json.loads(response.text)['status'] == "succeeded"
    )
    cancel_sync = SimpleHttpOperator(
        task_id="cancel_airbyte_job",
        http_conn_id="airbyte_default",
        method="DELETE",
        endpoint='/v1/jobs/{}'.format("{{ task_instance.xcom_pull(task_ids='start_airbyte_sync') }}"),
        headers={
            "Accept": "application/json",
            "Authorization": API_KEY,
            "User-Agent": "fake-useragent",
        },
        trigger_rule=TriggerRule.ONE_FAILED,  # run only if sensor failed/timed‑out
    )

    trigger_sync >> wait_for_sync_to_complete >> cancel_sync