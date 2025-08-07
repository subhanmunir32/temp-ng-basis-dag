"""
Description: 
    1. Queries Slack API for list of Users, fetching their unique IDs and names
    2. stores data in dataframe, converts to CSV in /dags directory
Schedule: Runs once a week at 0:00 UTC to catch new entries
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import timedelta, datetime

import pandas as pd
from dotenv import load_dotenv
import os

import ssl
import certifi
from slack_sdk import WebClient

load_dotenv()


ssl_context = ssl.create_default_context(cafile=certifi.where())
client = WebClient(token=os.getenv('SLACK_ABEL_TOKEN'), ssl=ssl_context)

def generate_csv():
    # queries Slack API for list of users
    response = client.users_list()

    if response['ok']:
        users = response['members']
        name_to_slack_id = {}

        for user in users:
            real_name = user.get('real_name')
            user_id = user.get('id')

            if real_name and user_id:
                name_to_slack_id[real_name] = user_id

        df = pd.DataFrame(list(name_to_slack_id.items()), columns=['Real Name', 'Slack ID'])
        print(f'count rows: {len(df)}')

        df.rename(columns={'Real Name': 'agent', 'Slack ID': 'slack_id'}, inplace=True)
        
        # creates or overwrites existing file in /dags directory 
        # could place in a subdirectory, but would need to update other abel_alert DAGs to refer to the new path
        # will store all users as long as they remain in Slack users page
        df.to_csv('dags/slack_id_mapping.csv', index=False)
        

default_args = {
    'owner': 'ehua',
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5)
    
}

with DAG(
    dag_id = 'abel_alert_generate_slack_id_v2',
    default_args = default_args,
    description = 'Update Slack IDs and Names for ABEL user notifications',
    start_date = datetime(2024, 8, 25, 0, 0),
    schedule_interval = '0 0 */7 * *',
    catchup=False
) as dag:
    
    generate_csv_task = PythonOperator(
        task_id = 'generate_csv',
        python_callable = generate_csv
    )


generate_csv_task
    