"""
Description: 
    1. Data source: 
    https://www.eia.gov/opendata/browser/natural-gas/stor/wkly?frequency=weekly&data=value;&sortColumn=period;&sortDirection=desc;
    2. Data about weekly working natural gas in underground storage
        Usually over 2 weeks delayed until reporting
    3. used for one Tableau dashboard 

Schedule: Runs every Monday and Friday at 23:45 UTC (6:45 PM CT)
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
    ng_storage_path = os.getenv('NG_STORAGE_PATH')
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    conn = engine.connect()
    

    if eia_base is None or ng_storage_path is None or conn_string is None:
        raise ValueError("Environment variables not properly set.")
    
    url = eia_base + ng_storage_path

    # queries for max date, adds 1 day, uses as start date param
    # needs to be converted to DATE at the end, otherwise defaulted to timestamp
    query = text("SELECT (MAX(date) + INTERVAL '1 day')::DATE FROM eia.ng_country_storage")
    result = conn.execute(query).fetchone()
    start_date = result[0]

    print(f'start date: {start_date}')
    

    params = {
        'api_key': os.getenv('API_KEY'),
        'frequency': 'weekly',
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


        # data type transform        
        df['date'] = pd.to_datetime(df['period']).dt.date
        df['value'] = df['value'].astype(float)

        # transform description into shorter region

        region_mapping = {
            'Weekly Nonsalt Region Natural Gas Working Underground Storage (Billion Cubic Feet)': 'Nonsalt',
            'Weekly Salt Region Natural Gas Working Underground Storage (Billion Cubic Feet)': 'Salt',
            'Weekly East Region Natural Gas Working Underground Storage (Billion Cubic Feet)': 'East',
            'Weekly Midwest Region Natural Gas Working Underground Storage (Billion Cubic Feet)': 'Midwest',
            'Weekly South Central  Region Natural Gas Working Underground Storage (Billion Cubic Feet)': 'South Central',
            'Weekly Mountain Region Natural Gas Working Underground Storage (Billion Cubic Feet)': 'Mountain',
            'Weekly Pacific Region Natural Gas Working Underground Storage (Billion Cubic Feet)': 'Pacific',
            'Weekly Lower 48 States Natural Gas Working Underground Storage (Billion Cubic Feet)': 'Lower 48 States'
        }

        df['region'] = df['series-description'].map(region_mapping)

        df = df[['date', 'value', 'region']]

        df.to_sql(name='ng_country_storage', con=engine, schema='eia', index=False, if_exists='append')


        params['offset'] += 5000
        iteration += 1

        print(f'Success: iter {iteration} for {len(df)} rows')
    

    
    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_natural_gas_country_storage_v1',
    default_args = default_args,
    description = 'Biweekly script to fetch EIA NG Storage data',
    start_date = datetime(2024, 8, 5, 23, 45),
    schedule_interval = '45 23 * * 1,5',
    catchup=False

) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch
        
    )

    
fetch_task