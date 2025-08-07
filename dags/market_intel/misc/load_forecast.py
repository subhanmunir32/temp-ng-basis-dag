"""
Description: 
    1. Data source: 
        https://www.eia.gov/opendata/browser/electricity/rto/region-data?frequency=hourly&data=value;&sortColumn=period;&sortDirection=asc;        Accesses EIA API for Fuel mixes by ISO region (API params can be found on their UI)
    2. Data about hourly demand, demand forecast, net gen, and total interchange for each ISO
        Establishes deduping by deleting / overwriting past 3 days data for most fresh version
        Data for forecasts will show up as tomorrow's quote date - so I want to catch lagging data through overwrites

Schedule: Runs every day at 21:45 UTC (4:45 PM CT)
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
    eia_base = os.getenv('EIA_BASE')
    load_forecast_path = os.getenv('LOAD_FORECAST_PATH')
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    #client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))
    

    if eia_base is None or load_forecast_path is None or conn_string is None:
        raise ValueError("Environment variables not properly set.")
    
    url = eia_base + load_forecast_path

    # similar dedupe logic to ISO fuel mixes
    # overwrites old data to catch any lagging data
    prev_date = datetime.now() - timedelta(days=3)
    prev_date = prev_date.strftime('%Y-%m-%dT00')
    print(f'start date: {prev_date}')


    params = {
        'api_key': os.getenv('API_KEY'),
        'frequency': 'hourly',
        'data[0]': 'value',

        # all relevant ISO zones
        'facets[respondent][]': ['SE', 'NW', 'SW', 'CISO', 'ERCO', 'ISNE', 'MISO', 'NYIS', 'PJM', 'SWPP'],
        #'start': '2024-04-11T05',
        'start': prev_date,
        'sort[0][column]': 'period',
        'sort[0][direction]': 'asc',
        'offset': 0,
        'length': 5000
    }

    iteration = 0
    while True:

        response = requests.get(url, params=params)
        json_data = response.json()

        if not json_data['response']['data']:
            print('no more records found')
            break
        
        df = pd.json_normalize(json_data, ['response', 'data'])

        drop_col = ['type', 'value-units']
        df = df.drop(columns=drop_col, axis=1)  

        df = df.rename(columns={'respondent-name': 'iso_zone_name', 
                                'type-name': 'description',
                                'period': 'date',             
                                'respondent': 'iso_zone',
                                })
        
        # transform date column to be more timestamp-legible
        df['date'] = df['date'].str.replace('T', ' ')
        df['date'] = pd.to_datetime(df['date'], format='%Y-%m-%d %H')
        

        df.to_sql(name='load_forecast', con=engine, schema='eia', index=False, if_exists='append')
        params['offset'] += 5000
        iteration += 1
        print(f'iter {iteration} - {len(df)} records inserted')
    
    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_load_forecast_v3',
    default_args = default_args,
    description = 'Daily script to fetch hourly data from EIA API for demand, demand forecast, net gen, and total interchange.',
    start_date = datetime(2024, 8, 28, 21, 45),
    schedule_interval = '45 21 * * *',
    catchup=False

) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch,
        
    )

    dedupe = PostgresOperator(
        task_id ='delete_old_data',
        postgres_conn_id='postgres_prod',
        sql="""
            delete from eia.load_forecast where
                date >= CURRENT_DATE - INTERVAL '3 days'
                ;
            
            """
    )

dedupe >> fetch_task
