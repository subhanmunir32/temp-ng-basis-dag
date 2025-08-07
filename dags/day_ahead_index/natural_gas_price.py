"""
Description: 
    1. Accesses EIA API for Natural Gas Index rates (API params can be found on their UI)
    2. Establishes deduping by selecting for max quote in dest. table, then adding 1 day and using that
        as API start date param (no duplicate data should ever be entered)
    3. transforms dataframe, enters into dest. table
    4. If there are more records outside of limit 5000 rows,
        EIA API has built in pagination 
Schedule: Runs every day at 23:57 UTC (6:57 PM CT) for EOD rate published
"""

from airflow import DAG
from airflow.operators.python import PythonOperator


from datetime import datetime, timedelta
from sqlalchemy import create_engine, text
import requests
import pandas as pd
import os
#import slack
from dotenv import load_dotenv
load_dotenv()



def fetch():
    eia_base = os.getenv('EIA_BASE')
    ng_index_price_path = os.getenv('NG_INDEX_PRICE_PATH')
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    conn = engine.connect()
    

    if eia_base is None or ng_index_price_path is None or conn_string is None:
        raise ValueError("Environment variables not properly set.")
    
    url = eia_base + ng_index_price_path

    # queries for max date, adds 1 day, uses as start date param
    query = text("SELECT ((MAX(period::DATE)) + INTERVAL '1 day')::DATE FROM eia.ng_index_price")
    result = conn.execute(query).fetchone()
    start_date = result[0]

    print(f'start date: {start_date}')


    params = {
        'api_key': os.getenv('API_KEY'),
        'frequency': 'daily',
        'data[0]': 'value',
        'facets[process][]': 'PS0',
        'start': start_date,

        # if you want to manually backtrace
        #'start': '2024-07-28',
        'sort[0][column]': 'period',

        # never do desc order
        'sort[0][direction]': 'asc',
        'offset': 0,
        'length': 5000
    }

    iteration = 0
    while True:

        response = requests.get(url, params=params)
        json_data = response.json()

        if not json_data['response']['data']:
            print('** NO RECORDS FOUND **')
            break
        
        df = pd.json_normalize(json_data, ['response', 'data'])


        columns_to_drop = ['area-name', 'units', 'product-name', 'duoarea', 'product', 'process', 'process-name', 'series', 'series-description']
        df = df.drop(columns_to_drop, axis=1)
        df['period'] = pd.to_datetime(df['period']).dt.date
        df['value'] = df['value'].astype(float)
        df['time_inserted'] = pd.Timestamp.now()
        

        df.to_sql(name='ng_index_price', con=engine, schema='eia', index=False, if_exists='append')

        # keeps looping until no records are found
        params['offset'] += 5000

        iteration += 1

        print(f'Success: iter {iteration} for {len(df)} rows')

        # optional for monitoring
        #client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))
        #client.chat_postMessage(channel='#test-alerts-channel', text=f"NG Index Price - Iteration {iteration} - Inserted {len(df)} rows")

    
default_args = {
    'owner': 'ehua',
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5)
    
}

with DAG(
    dag_id = 'day_ahead_index_natural_gas_price_v3',
    default_args = default_args,
    description = 'Daily script to fetch EIA NG index prices',
    start_date = datetime(2024, 8, 30, 23, 57),
    schedule_interval = '57 23 * * 1-5',
    catchup=False

) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch,
    )


fetch_task