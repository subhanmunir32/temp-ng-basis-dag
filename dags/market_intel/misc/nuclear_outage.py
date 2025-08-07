"""
Description: 
    1. Data source: 
    https://www.eia.gov/opendata/browser/nuclear-outages/facility-nuclear-outages?frequency=daily&data=capacity;outage;percentOutage;&start=2020-01-01&end=2024-01-01&sortColumn=period;&sortDirection=asc;
    2. Data about daily nuclear outages by facility in the US
        this API can view the same data but at a generator level (one facility can have multiple generators)
        or at a country level (aggregate numbers across all facilities)
    3. used for one Tableau dashboard - deriving insights is tricky, since outages can be preplanned for scheduled maintenance
        during the same times each year

Schedule: Runs every day at 20:45 UTC (3:45 PM CT)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator


from datetime import datetime
from sqlalchemy import create_engine
import requests
import pandas as pd
import os
from dotenv import load_dotenv
load_dotenv()

def fetch():
    eia_base = os.getenv('EIA_BASE')
    nuclear_outage_path = os.getenv('NUCLEAR_OUTAGE_PATH')
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    

    if eia_base is None or nuclear_outage_path is None or conn_string is None:
        raise ValueError("Environment variables not properly set.")
    
    url = eia_base + nuclear_outage_path

    # for start date API param
    current_date = datetime.now().date()
    print(f'current date {current_date}')
  

    # columns for dataframe as passed in to API param
    params = {
        'api_key': os.getenv('API_KEY'),
        'frequency': 'daily',
        'data[0]': 'capacity',
        'data[1]': 'outage',
        'data[2]': 'percentOutage',
        'start': current_date,
        #'start': '2024-07-25',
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
            print('no new data detected')
            break
        
        df = pd.json_normalize(json_data, ['response', 'data'])


        columns_to_drop = ['capacity-units', 'outage-units', 'percentOutage-units']
        df = df.drop(columns_to_drop, axis=1)
        df['period'] = pd.to_datetime(df['period']).dt.date
        df['outage'] = df['outage'].astype(float)
        df['capacity'] = df['capacity'].astype(float)
        df['percentOutage'] = df['percentOutage'].astype(float)

        df = df.rename(columns={'percentOutage': 'perc_outage', 'facilityName': 'facility_name'})
        
        

        df.to_sql(name='nuclear_outage', con=engine, schema='eia', index=False, if_exists='append')

        params['offset'] += 5000
        iteration += 1

        print(f'Success: iter {iteration} for {len(df)} rows')

    
    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_nuclear_outage_v2',
    default_args = default_args,
    description = 'Daily script to fetch EIA Nuclear Outage data',
   
    start_date = datetime(2024, 8, 28, 20, 45),
    
    schedule_interval = '45 20 * * *',
    catchup=False
) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch,
        
    )

    dedupe_task = PostgresOperator(
        task_id ='delete_old_data',
        postgres_conn_id='postgres_prod',
        sql="""
            DELETE FROM eia.nuclear_outage where
                period >= CURRENT_DATE
                ;
            
            """
    )


    
dedupe_task >> fetch_task