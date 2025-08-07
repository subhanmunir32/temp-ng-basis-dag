"""
Description: 
    1. generates a token to access Arcadia API
    2. Queries List Meters endpoint for additional meter data not available in webhooks JSON
        (service address, tariff name)
    3. API request passes in a createdAt param, as querying without it will fetch all records again
    4. Queries IDs and created date from existing destination table
    5. Transforms API response into Dataframe
    6. Applies some column name sanitization through camel_to_snake function
    7. Filters out duplicate records from step 4 (if just deduped based on ID and not paired
        with created date, may filter out meter IDs with new data associated)
    8. Passes in all columns to destination table
Schedule: Runs every day at 14:00 and 19:00 UTC (9:00 AM and 2:00 PM CT)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime, timedelta
import requests
from sqlalchemy import create_engine, text
import pandas as pd
import time
import os
from dotenv import load_dotenv

load_dotenv()

conn_string = os.getenv('POSTGRES_CONN_STRING')                        
engine = create_engine(conn_string)
conn = engine.connect()

# function for column name sanitization
def camel_to_snake(name):
    return ''.join(['_' + char.lower() if char.isupper() else char.lower() for char in name]).lstrip('_')



def generate_token():
    # token needs to be generated before accessing Arcadia list API
    url = "https://api.arcadia.com/oauth2/token"

    payload = { "grant_type": "client_credentials",
            "client_id": os.getenv('ARCADIA_CLIENT_ID'),
            "client_secret": os.getenv('ARCADIA_CLIENT_SECRET'), }

    headers = {
            "accept": "application/json",
            "content-type": "application/x-www-form-urlencoded",
    }

    response = requests.post(url, data=payload, headers=headers)
    print(response)

    data = response.json()
    access_token = data['access_token']
    print(f'access_token: {access_token[:5]}')

    write_to_db(access_token)
    

###

def write_to_db(access_token):
    object = 'meters'

    # checks for new records based off MAX date in dest. table
    query = text("SELECT ((MAX(created_at::DATE)) - INTERVAL '1 day')::DATE FROM arcadia.meter")
    result = conn.execute(query).fetchone()
    max_date = result[0]

    print(max_date)


    url = f"https://api.arcadia.com/plug/{object}?search=createdAt>{max_date}"
    print(url)


    headers = {
            "accept": "application/json",
            "Arc-Version": "2024-02-21",
            "authorization": f"Bearer {access_token}",
            
    }

    params = {
            "page": 0,
            "size": 200,
            
    }
    ###

    # generates pairs to dedupe JSON response from
    query = "SELECT id, created_at FROM arcadia.meter"
    
    db_results = pd.read_sql(query, engine)
    pairs = db_results.to_records(index=False).tolist()
    pairs_set = set(pairs)

    while True:
        response = requests.get(url, headers=headers, params = params)
        
        data = response.json()

        if not data[f'{object}']:
            break
        
        # meter data is nested within meter object
        df = pd.json_normalize(data, [f'{object}'])
        columns_to_drop = ['accounts']
        df = df.drop(columns_to_drop, axis=1)


        df.columns = [camel_to_snake(col) for col in df.columns]
        df.rename(columns={col: col.replace('.', '_') for col in df.columns}, inplace=True)
        df['time_inserted'] = datetime.now()

        df = df.dropna(subset=['meter_number'])

        # searches for identical pairs of meter ID and created date to dedupe from
        df['pair'] = df.apply(lambda row: (row['id'], row['created_at']), axis=1)
        filtered_df = df[~df['pair'].isin(pairs_set)]
        filtered_df = filtered_df.drop(columns=['pair'])

        filtered_df.to_sql(name='meter', con=engine, schema='arcadia', index=False, if_exists='append')
        

        print(f"Iteration {params['page']} - Inserted {len(filtered_df)} rows")
        params['page'] += 1
        time.sleep(1.2)
        

default_args = {
    'owner': 'ehua',
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5)
    
}

with DAG(
    dag_id = 'arcadia_list_api_meter_v1',
    default_args = default_args,
    description = 'Twice a day - update Arcadia table reflecting their Meter endpoint',

    start_date = datetime(2024, 8, 19, 14, 0),
    schedule_interval = '0 14,19 * * *',
    catchup=False


) as dag:
    fetch_task = PythonOperator(
        task_id = 'generate_token',
        python_callable = generate_token,
    )

fetch_task