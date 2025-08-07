"""
Description: 
    1. Data source: https://www.eia.gov/opendata/browser/electricity/rto/fuel-type-data?frequency=hourly&data=value;&sortColumn=period;&sortDirection=desc;
        Accesses EIA API for Fuel mixes by ISO region (API params can be found on their UI)
    2. Establishes deduping by deleting / overwriting past 3 days data for most fresh version
        I opted to do this instead of passing in max date from table into start date param
        since fuel mixes for different ISOs are available at diff times (i.e PJM data will come out first,
        and then other ISO for that quote period might get released a couple hours later
        so overwriting helps to catch the lagging data. Additionally, the start parameter for the API
        does not seem to support hourly intervals, although that's the format they provide the data in.
    3. transforms dataframe - column names are changed to be more consistent with biz syntax, and timestamps are 
        stored to be more legible
    4. EIA API has built-in pagination, but if this cron job runs everyday it should 
        never surpass 5k records in one iter anyway
Schedule: Runs every day at 22:30 UTC (5:30 PM CT) - fuel mixes reported on weekends as well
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
load_dotenv()


def fetch():
    eia_base = os.getenv('EIA_BASE')
    fuel_mix_path = os.getenv('FUEL_MIX_PATH')
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    

    if eia_base is None or fuel_mix_path is None or conn_string is None:
        raise ValueError("Environment variables not properly set.")
    
    url = eia_base + fuel_mix_path

    # overwrites old data to catch any lagging ISO fuel mixes
    prev_date = datetime.now() - timedelta(days=2)
    prev_date = prev_date.strftime('%Y-%m-%dT00')

    print(f'start date: {prev_date}')

    params = {
        'api_key': os.getenv('API_KEY'),
        'frequency': 'hourly',
        'data[0]': 'value',

        # all relevant ISO zones
        'facets[respondent][]': ['SE', 'NW', 'SW', 'CISO', 'ERCO', 'ISNE', 'MISO', 'NYIS', 'PJM', 'SWPP'],
        #'start': '2024-09-03T00',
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

        drop_col = ['value-units', 'fueltype']
        df = df.drop(columns=drop_col, axis=1)  

        df = df.rename(columns={'respondent-name': 'iso_zone_name', 
                                'type-name': 'fuel_type',
                                'period': 'date',             
                                'respondent': 'iso_zone',
                                })
        
        
        # transform date column to be more timestamp-legible
        df['date'] = df['date'].str.replace('T', ' ')
        df['date'] = pd.to_datetime(df['date'], format='%Y-%m-%d %H')

        df.to_sql(name='iso_fuel_mix', con=engine, schema='eia', index=False, if_exists='append')
        params['offset'] += 5000
        iteration += 1
        print(f'iter {iteration} - {len(df)} records inserted')

        
    
default_args = {
    'owner': 'ehua',
    
}

with DAG(
    dag_id = 'market_intel_fuel_mix_by_iso_v1',
    default_args = default_args,
    description = 'Daily script to fetch data from EIA API for Fuel Mixes by ISO',
    start_date = datetime(2024, 8, 28, 22, 30),
    schedule_interval = '30 22 * * *',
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
            delete from eia.iso_fuel_mix where
                date >= CURRENT_DATE - INTERVAL '2 days'
                ;
            
            """
    )

dedupe >> fetch_task

