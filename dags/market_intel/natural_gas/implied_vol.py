"""
Description: 
    1. API dashboard below
        https://marketview-query-builder.prod.tr.enverus.com/
        You'll need credentials from password manager
    2. Enverus doesn't really support pagination - so I typically just a manual
        paginate through the commented code below,
        then run each quote date individually for curve date API param to catch any mistakes

Schedule: Runs every weekday at 22:30 UTC (5:30 PM CT)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

from datetime import datetime, timedelta
from sqlalchemy import create_engine
import requests
import pandas as pd
from dotenv import load_dotenv
import os
#import slack
load_dotenv()



def fetch():
    enverus_base = os.getenv('ENVERUS_BASE')
    forward_curve_path = os.getenv('FORWARD_CURVE_PATH')
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    #client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))
    

    if enverus_base is None or forward_curve_path is None or conn_string is None:
        raise ValueError("Environment variables not properly set.")
    
    url = enverus_base + forward_curve_path

    # overwrites old data to catch any lagging data
    current_date = (datetime.now() - timedelta(days=1)).date()
    print(f'start date: {current_date}')

    # if you want to manually backtrace
    #current_date = '2024-08-29'
    

    params = {
        'fields': ['close', 'curveeffectivedate', 'displaydate'],
        'output': 'json',
        'curveroot': '/NG.IVOL',
        'curvevaluetype': '0',
        'includeheaders': 'true',
        'curvedate': current_date,
    }

    payload=""""""
    headers = {
    'Authorization': os.getenv('ENVERUS_AUTH')
    }
    
    # *** ALL COMMENTED OUT CODE below is if you're trying to paginate records 
    # i.e populating historical records in case this DAG is misfiring and data hasn't been sending
    
    # iteration = 0
    # while True:

    response = requests.request("GET", url, params=params, headers=headers, data=payload)
    data = response.json()

    # if not data['results']['items']:
    #     print('no more days left')
    #     break


    if "results" in data and "items" in data["results"]:
        cleaned_json = [item for item in data["results"]["items"] if item is not None]
        if cleaned_json:
            df = pd.json_normalize(cleaned_json)
            print(df.head(10))

            # Enverus terms for quote date (curveeffective) and start month (display date)
            df['curveeffectivedate'] = pd.to_datetime(df['curveeffectivedate']).dt.date.astype(str)
            df['displaydate'] = pd.to_datetime(df['displaydate']).dt.date.astype(str)
            
            # another date column to track entries
            df['time_inserted'] = datetime.now()

            

            df.to_sql(name='ng_futures_implied_vol', con=engine, schema='_market_', index=False, if_exists='append')
            print(f'Success inserting {len(df)} rows for IVOL at date {current_date}')

            #params['curvedate'] += timedelta(days=1)

            #client.chat_postMessage(channel='#test-alerts-channel', text=f"NG Futures Implied Vol: Sync successful - Inserted {len(all_data)} rows")

        else:
            raise ValueError("** NO DATA AVAILABLE **")    
    
    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_natural_gas_implied_vol_v1',
    default_args = default_args,
    description = 'Daily script to fetch data from Enverus API for NG Futures Implied Vols.',
    start_date = datetime(2024, 8, 28, 22, 30),
    
    schedule_interval = '30 22 * * 1-5',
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
            delete from _market_.ng_futures_implied_vol where
                curveeffectivedate >= CURRENT_DATE - INTERVAL '1 day'
                ;
            
            """
    )

    

dedupe >> fetch_task
