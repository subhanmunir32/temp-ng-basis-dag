"""
Description: 
    1. Data source:
        https://hourlypricing.comed.com/hp-api/
    2. Simple script to fetch Comed's 5min data - other utilities can be added here if they have
        an API to fetch data from / are of interest to Market Intel.
    3. Currently, this is used to populate a singular Tableau dashboard.
    4. Dedupe logic in this script is handled by selecting for min data from df, and overwriting
        existing data in dest. table based on that date
Schedule: Runs every day at 22:30 UTC (5:30 PM CT) - although the rates come in every 5 min, we 
    don't particularly need it to be that fresh for the end user.
"""

from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime
from sqlalchemy import create_engine, text
import pandas as pd
from dotenv import load_dotenv
import os
import requests
load_dotenv()

conn_string = os.getenv('POSTGRES_CONN_STRING')
engine = create_engine(conn_string)



def fetch():

    url = 'https://hourlypricing.comed.com/api'


    params = {
        'type': '5minutefeed',
        'format': 'json',
        #'datestart': '202401010001',
        #'dateend': '202501010000'
    }



    response = requests.get(url, params=params)
    json_data = response.json()


    df = pd.json_normalize(json_data)

    df['millisUTC'] = pd.to_numeric(df['millisUTC'])

    df['date'] = pd.to_datetime(df['millisUTC'], unit='ms', utc=True)
    df['price'] = df['price'].astype(float)
    
    drop_col = ['millisUTC']
    df = df.drop(columns=drop_col, axis=1)  

    # adds mapping ID for Comed in case more utilities are added to this table
    df['salesforce_id'] = 'a0G1H00000zvKSZUA2' 


    # dedupe logic - the minimum date from the dataframe is used to overwrite existing data 
    # in dest. table
    min_date = df['date'].min()

    dedupe_query = text("""
        DELETE FROM _market_.utility_rate_5min
        WHERE date >= :min_date
        """)    

    with engine.connect() as conn:
        conn.execute(dedupe_query, {'min_date': min_date})

        print(f"Rows in table with date greater than {min_date} have been deleted.")



    df.to_sql(name='utility_rate_5min', con=engine, schema = '_market_', index=False, if_exists = 'append')
    print(f'finished inserting {len(df)} rows')
        
        



default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_5min_utility_price_v2',
    default_args = default_args,
    description = 'Daily script to fetch 5 min interval data from Comed Utility Rate API',
    start_date = datetime(2024, 8, 28, 22, 30),
    schedule_interval = '30 22 * * *',
    catchup=False
) as dag:
    
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch
    )


fetch_task