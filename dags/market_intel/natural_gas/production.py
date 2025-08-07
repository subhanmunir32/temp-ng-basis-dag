"""
Description: 
    1. Data source: 
    https://www.eia.gov/opendata/browser/natural-gas/prod/sum?frequency=monthly&data=value;&sortColumn=period;&sortDirection=desc;
    2. Data about NG production and withdrawals monthly
    3. used for one Tableau dashboard 

Schedule: Runs every 21st day of month at 23:45 UTC (6:45 PM CT)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

from datetime import datetime
from dateutil.relativedelta import relativedelta
from sqlalchemy import create_engine
import requests
import pandas as pd
from dotenv import load_dotenv
import os

load_dotenv()



def fetch():
    eia_base = os.getenv('EIA_BASE')
    state_fuel_mix_path = os.getenv('NG_PRODUCTION_PATH')
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    #client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))
    

    if eia_base is None or state_fuel_mix_path is None or conn_string is None:
        raise ValueError("Environment variables not properly set.")
    
    url = eia_base + state_fuel_mix_path


    # needs to overwrite for dedupe, since EIA delays record population
    current_date = datetime.now()
    start_date = (current_date - relativedelta(months=4)).strftime('%Y-%m')
    print(start_date)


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

        
        df = df.rename(columns={'area-name': 'area_name', 'process-name': 'process_name', 'series-description': 'series_description'})
        df['value'] = df['value'].astype(float)
        
        df['date'] = pd.to_datetime(df['period'] + '-01').dt.date
        drop_col = ['product', 'product-name', 'process', 'series', 'period']
        df = df.drop(columns=drop_col, axis=1)  
        
       
        df.to_sql(name='ng_production_and_withdrawal', con=engine, schema='eia', index=False, if_exists='append')
        params['offset'] += 5000
        iteration += 1

        print(f'Success: iter {iteration} for {len(df)} rows')

        #client.chat_postMessage(channel='#test-alerts-channel', text=f"Fuel Mixes: Sync successful - Iteration {iteration} - Inserted {len(df)} rows")
        
    
    

default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_natural_gas_production_v1',
    default_args = default_args,
    description = 'Script every three weeks to fetch NG Production data from EIA',
    start_date = datetime(2024, 8, 18, 23, 45),
    schedule_interval = '45 23 */21 * *',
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
            DELETE FROM eia.ng_production_and_withdrawal where
                date >= DATE_TRUNC('month', CURRENT_DATE) - interval '4 months'
                ;
            
            """
    )

    
dedupe_task >> fetch_task
