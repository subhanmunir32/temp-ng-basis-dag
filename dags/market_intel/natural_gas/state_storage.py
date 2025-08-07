"""
Description: 
    1. Data source: 
    https://www.eia.gov/opendata/browser/natural-gas/stor/sum?frequency=monthly&data=value;&sortColumn=period;&sortDirection=desc;
    2. Data about monthly natural gas in underground storage by state
        Usually over 3 months delayed until reporting
    3. used for one Tableau dashboard 

Schedule: Runs every first day of month at 23:30 UTC (6:30 PM CT)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime
from sqlalchemy import create_engine, text
import requests
import pandas as pd
from dotenv import load_dotenv
import os
#import slack
load_dotenv()



def fetch():
    eia_base = os.getenv('EIA_BASE')
    all_ng_storage_path = os.getenv('ALL_NG_STORAGE_PATH')
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    conn = engine.connect()


    #client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))
    

    if eia_base is None or all_ng_storage_path is None or conn_string is None:
        raise ValueError("Environment variables not properly set.")
    
    url = eia_base + all_ng_storage_path

    # queries for max date, adds 1 day, uses as start date param
    # needs to be converted to DATE at the end, otherwise defaulted to timestamp

    # has to be 1 month interval, otherwise dupe data will be populated
    query = text("SELECT (MAX(date) + INTERVAL '1 month')::DATE FROM eia.ng_state_storage")
    result = conn.execute(query).fetchone()
    start_date = result[0]
    
    
    print(f'start date: {start_date}')

    params = {
        'api_key': os.getenv('API_KEY'),
        'frequency': 'monthly',
        'data[0]': 'value',
        'facets[duoarea][]': ['SAK', 'SAL', 'SAR', 'SCA', 'SCO', 'SIA', 'SIL', 'SIN', 'SKS', 'SKY', 'SLA', 'SMD', 'SMI', 'SMN', 'SMO', 'SMS', 'SMT', 'SNE', 'SNM', 'SNY', 'SOH', 'SOK', 'SOR', 'SPA', 'SRI', 'STN', 'STX', 'SUT', 'SVA', 'SWA', 'SWV', 'SWY'],
        #'start': '2024-04-17T05',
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


        df['date'] = df['period'] + '-01'
        df['date'] = pd.to_datetime(df['date'])
        
        df = df.rename(columns={'process-name': 'process_name'})
        
        state_mapping = {
            'CALIFORNIA': 'CA',
            'COLORADO': 'CO',
            'MINNESOTA': 'MN',
            'NEW YORK': 'NY',
            'OHIO': 'OH',
            'TEXAS': 'TX',
            'WASHINGTON': 'WA',
            'USA-AK': 'AK',
            'USA-AL': 'AL',
            'USA-AR': 'AR',
            'USA-IA': 'IA',
            'USA-IL': 'IL',
            'USA-IN': 'IN',
            'USA-KS': 'KS',
            'USA-KY': 'KY',
            'USA-LA': 'LA',
            'USA-MD': 'MD',
            'USA-MI': 'MI',
            'USA-MO': 'MO',
            'USA-MS': 'MS',
            'USA-MT': 'MT',
            'USA-NE': 'NE',
            'USA-NM': 'NM',
            'USA-OK': 'OK',
            'USA-OR': 'OR',
            'USA-PA': 'PA',
            'USA-RI': 'RI',
            'USA-TN': 'TN',
            'USA-UT': 'UT',
            'USA-VA': 'VA',
            'USA-WV': 'WV',
            'USA-WY': 'WY'
        }


        df['state_initials'] = df['area-name'].map(state_mapping)
        df = df[['date', 'process_name', 'state_initials', 'value', 'units']]

        df.to_sql(name='ng_state_storage', con=engine, schema='eia', index=False, if_exists='append')
        params['offset'] += 5000
        iteration += 1

        #client.chat_postMessage(channel='#test-alerts-channel', text=f"NG State Storages: Sync successful - Iteration {iteration} - Inserted {len(df)} rows")
        
    
    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_natural_gas_state_storage_v1',
    default_args = default_args,
    description = 'Monthly script to fetch data from EIA API for NG Storage by State',
    start_date = datetime(2024, 3, 1, 23, 30),
    schedule_interval = '30 23 1 * *',
    catchup=False

) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch
    )


fetch_task


