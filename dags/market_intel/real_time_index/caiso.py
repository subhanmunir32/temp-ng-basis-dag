"""
Description: 
    1. Data source: 
    https://www.gridstatus.io/datasets/caiso_lmp_real_time_5_min
    2. Data 5 min LMP rates for CAISO
    3. used for one Tableau dashboard 
    4. dedupes using overwrite

Schedule: Runs every 5th day of month at 23:10 UTC (6:10 PM CT)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator

from datetime import timedelta, datetime
from sqlalchemy import create_engine
import requests
import pandas as pd
from dotenv import load_dotenv
import os
#import slack
load_dotenv()



def fetch():
    gridstatus_base = os.getenv('GRIDSTATUS_BASE')
    iso_rt_path = 'datasets/caiso_lmp_real_time_5_min/query'
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    
    url = gridstatus_base + iso_rt_path

    # increased request interval to every 5 days to subsequently reduce # of API calls for monthly quota
    today = datetime.now() - timedelta(days=5)

    # truncating date
    start_of_day = today.replace(hour=0, minute=0, second=0)


    # GridStatus API currently only supports one filter for one column
    # since there's multiple zones, I'll have to call the API 3 times for 3 zones
    # don't want to pass in irrelevant zones, since it will consume row limit credits for current free license

    params = {
        "api_key": os.getenv('GRIDSTATUS_API_KEY'),
        "filter_column": 'location',
        "start_time": start_of_day,

        # for manual backtracing
        #"end_time": '2024-01-31 23:59:00',
        "order": 'asc',
        
    }


    # CAISO regions that map to our current contract ISO Zones
    filter_values = ['DLAP_SCE-APND', 'DLAP_PGAE-APND', 'DLAP_SDGE-APND']

    # empty dataframe to append smaller dataframes from
    all_data = pd.DataFrame()

    for value in filter_values:

        params["filter_value"] = value
        response = requests.request("GET", url, params=params)
        data = response.json()
        df = pd.json_normalize(data, ['data'])

        # for internal mapping
        df['iso'] = 'CISO'
        df.rename(columns={'lmp': 'latest_lmp'}, inplace=True)
        df.rename(columns={'interval_start_utc': 'lmp_time_utc'}, inplace=True)
        df.rename(columns={'location': 'iso_zone'}, inplace=True)

        columns_to_drop = ['interval_end_utc', 'market', 'location_type']
        df = df.drop(columns_to_drop, axis=1)

        # appends to large dataframe
        all_data = pd.concat([all_data, df], ignore_index=True)
        
        
        #client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))


    
    all_data.to_sql(name='real_time_lmp_v2', con=engine, schema='_market_', index=False, if_exists='append')
    #client.chat_postMessage(channel='#test-alerts-channel', text=f"CAISO Real Time Index Prices: Sync successful - Inserted {len(df)} rows")
    print(f'CAISO successful - Inserted {len(all_data)} rows')
    
    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'real_time_index_caiso_v2',
    default_args = default_args,
    description = 'Script every 5 days to fetch 5-min interval real-time index prices from GridStatus - abide by API limits',
    start_date = datetime(2024, 8, 26, 23, 10),
    schedule_interval = '10 23 */5 * *',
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
            DELETE FROM _market_.real_time_lmp_v2 WHERE
                
                DATE_TRUNC('day', lmp_time_utc) >= (CURRENT_DATE - INTERVAL '5 days')

                AND iso = 'CISO'
                ;
            
            """
    )

dedupe >> fetch_task