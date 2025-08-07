"""
Description: 
    1. Data source: 
    https://www.gridstatus.io/datasets/miso_lmp_real_time_5_min
    2. Data 5 min LMP rates for MISO
    3. used for one Tableau dashboard 
    4. dedupes using overwrite

Schedule: Runs every day at 20:45 UTC (3:45 PM CT)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

from datetime import datetime
from sqlalchemy import create_engine
import requests
import pandas as pd
from dotenv import load_dotenv
import os
#import slack
load_dotenv()



def fetch():
    gridstatus_base = os.getenv('GRIDSTATUS_BASE')
    iso_rt_path = 'datasets/miso_lmp_real_time_5_min/query'
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    #client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))
    
    
    url = gridstatus_base + iso_rt_path

    today = datetime.now()
    start_of_day = today.replace(hour=0, minute=0, second=0)

    params = {
        "api_key": os.getenv('GRIDSTATUS_API_KEY'),
        "filter_column": 'location',
        # no need to loop - only care about one ISO Zone
        "filter_value": 'ILLINOIS.HUB',
        "start_time": start_of_day,
        #"end_time": '2024-01-31 23:59:00',
        "order": 'asc',
        
    }

    response = requests.request("GET", url, params=params)
    data = response.json()
    df = pd.json_normalize(data, ['data'])


    df['iso'] = 'MISO'
    df.rename(columns={'lmp': 'latest_lmp'}, inplace=True)
    df.rename(columns={'interval_start_utc': 'lmp_time_utc'}, inplace=True)

    columns_to_drop = ['interval_end_utc', 'market', 'location', 'location_type']
    df = df.drop(columns_to_drop, axis=1)


    df.to_sql(name='real_time_lmp_v2', con=engine, schema='_market_', index=False, if_exists='append')
    #client.chat_postMessage(channel='#test-alerts-channel', text=f"MISO Real Time Index Prices: Sync successful - Inserted {len(df)} rows")
    
    
    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'real_time_index_miso_v2',
    default_args = default_args,
    description = 'Daily script to fetch 5-min interval real-time index prices from GridStatus - abide by API limits',
    start_date = datetime(2024, 8, 28, 20, 45),
    
    
    schedule_interval = '45 20 * * *',
    catchup=False
) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch
    )

    dedupe = PostgresOperator(
        task_id ='delete_old_data',
        postgres_conn_id='postgres_prod',
        sql="""
            delete from _market_.real_time_lmp_v2 where
                DATE_TRUNC('day', lmp_time_utc) >= CURRENT_DATE
                AND iso = 'MISO'
                ;
            
            """
    )

dedupe >> fetch_task