"""
Description: 
    1. Data source: 
    https://www.eia.gov/opendata/browser/natural-gas/move/state?frequency=monthly&data=value;&sortColumn=period;&sortDirection=asc;
    2. Data about exports, imports, and their respective prices going back over 50 years
    3. used for one Tableau dashboard 

Schedule: Runs every Monday at 21:45 UTC (4:45 PM CT)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime
from sqlalchemy import create_engine, text
import requests
import pandas as pd
import os

from dotenv import load_dotenv
load_dotenv()



def fetch():
    eia_base = os.getenv('EIA_BASE')
    ng_trading_path = os.getenv('NG_TRADING_PATH')
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    conn = engine.connect()
    

    if eia_base is None or ng_trading_path is None or conn_string is None:
        raise ValueError("Environment variables not properly set.")
    
    url = eia_base + ng_trading_path

    # queries for max date, adds 1 month, uses as start date param
    # needs to be converted to DATE at the end, otherwise defaulted to timestamp
    query = text("SELECT (MAX(date) + INTERVAL '1 month')::DATE FROM eia.ng_export_and_import")
    result = conn.execute(query).fetchone()
    start_date = result[0]
    print(f'start date: {start_date}')


    params = {
        'api_key': os.getenv('API_KEY'),
        'frequency': 'monthly',
        'data[0]': 'value',
        'start': start_date,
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
            print('** NO RECORDS FOUND **')
            break
        
        df = pd.json_normalize(json_data, ['response', 'data'])


        df['date'] = pd.to_datetime(df['period']).dt.date
        df['value'] = df['value'].astype(float)

        df = df.rename(columns={'process-name': 'process_name'})

        def map_value_unit(process_name):
            if process_name in ['Exports', 'Imports']:
                return 'MMcf'
            elif process_name in ['Exports (Price)', 'Imports Price']:
                return '$/Mcf'
            else:
                return None 

        # use functtion for unit creation
        df['value_unit'] = df['process_name'].apply(map_value_unit)
        
        # filter only the columns i need
        df = df[['date', 'process_name', 'value', 'value_unit']]
        

        df.to_sql(name='ng_export_and_import', con=engine, schema='eia', index=False, if_exists='append')


        params['offset'] += 5000
        iteration += 1

        print(f'Success: iter {iteration} for {len(df)} rows')

    
    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_natural_gas_export_and_import_v1',
    default_args = default_args,
    description = 'Weekly script to fetch EIA NG Import and Export data',
   
    start_date = datetime(2024, 8, 26, 21, 45),
    
    schedule_interval = '45 21 * * 1',
    catchup=False

) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch,
        
    )


    
fetch_task