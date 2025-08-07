"""
Description: 
    1. For Day Ahead prices, accessing data from Enverus will provide data for the next quote date
    2. Introduces deduping through PostgresOperator (running commands in database as a task)
        as opposed to building an engine through psycopg2 or SQLAlchemy.
        The SQL command removes data from the day ahead before inserting it again
        (in the case of accidentally running this DAG multiple times)
        To optimize in the future, you can use READ instead of WRITE, selecting for
        existing data for tomorrow and deduping the current JSON response from it, similar
        to DAGs in arcadia_list_api folder
    3. Enverus API has no built in pagination, so any backtracing will need manual 
        changes to start and end date API query params
    4. passed in all relevant LMP symbols that can be mapped to our Salesforce contracts
        if you need to add more symbols - query the instrument list, and create a mapping to 
        the relevant ISO zone / utility
    5. checks for JSON structure (results and items) before converting response to dataframe
    6. posts a Slack alert to test channel for confirmation (optional, can be rerouted)
    7. in this case, start date can rely on days_ago() as opposed to manually
        encoding a start date, since this DAG fires everyday, not just on weekdays
Schedule: Runs every day at 23:45 UTC (6:45 PM CT) for EOD
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.utils.dates import days_ago


from datetime import datetime, timedelta
from sqlalchemy import create_engine
import requests
import pandas as pd
import os
#import slack
from dotenv import load_dotenv
load_dotenv()



def fetch():
    enverus_base = os.getenv('ENVERUS_BASE')
    daily_path = os.getenv('DAILY_PATH')
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    
    if enverus_base is None or daily_path is None or conn_string is None:
        raise ValueError("Environment variables not properly set.")
    
    url = enverus_base + daily_path

    # tomorrow's date to pass into API
    current_date = (datetime.now() + timedelta(days=1)).date()
    print(current_date)


    params = {
        'fields': ['symbol', 'tradedatetimeutc', 'open', 'high', 'low', 'close'],
        'output': 'json',
        
        'includeheaders': 'true',
        # we only want tomorrow's data, since start and end date will be the same day
        'startdate': current_date,
        # uncomment this if you want to manually backtrack and fetch a specific day
        #'startdate': '2024-07-26',
        'enddate': current_date,

        # all symbols mapped to our deregulated ISO zones on Salesforce
        'symbols': [
            "#CAISO00000031000000000638",
            "#CAISO00000031000000001725",
            "#CAISO00000031000000002416",
            "#ERC00000016000000000881",
            "#ERC00000016000000000931",
            "#ERC00000016000000008840",
            "#MIS00000700000927",
            "#MIS00000700001090",
            "#MIS00000700001533",
            "#MIS00000700003397",
            "#NEI00006100004001",
            "#NEI00006100004002",
            "#NEI00006100004004",
            "#NEI00006100004005",
            "#NEI00006100004006",
            "#NEI00006100004008",
            "#NYI00002900061754",
            "#NYI00002900061762",
            "#NYI00003200024208",
            "#PJM00000014000000051279",
            "#PJM00000014000000051288",
            "#PJM00000014000000051291",
            "#PJM00000014000000051293",
            "#PJM00000014000000051295",
            "#PJM00000014000000051297",
            "#PJM00000014000000051301",
            "#PJM00000014000000338268",
            "#PJM00000014000000338269",
            "#PJM00000014000000338270",
            "#PJM00000014000007633629",
            "#PJM00000014000008394954",
            "#PJM00000014000008445784",
            "#PJM00000014000033092371",
            "#PJM00000014000034497151",
            "#PJM00000014000034508503",
            "#PJM00000014000034964545",
            "#PJM00000014000035010337",
            "#PJM00000014000037737283",
            "#PJM00000014000115944307",
            "#PJM00000014000116472933",
            "#PJM00000014000116472947",
            "#PJM00000014000116472949",
            "#PJM00000014000116472953",
            "#PJM00000014000124076095",
            "#PJM00000014001269364674",
            "#ERC00000015000000007312",
            "#ERC00000015000000017101",
            "#PJM00000012000000338269",
            "#PJM00000014000000051298",
            "#PJM00000014000004669664",
            "#PJM00000014000033092315",
            "#PJM00000014000040523629"
        ]

    }

    payload=""""""
    headers = {
    'Authorization': os.getenv('ENVERUS_AUTH')
    }
    
    response = requests.request("GET", url, params=params, headers=headers, data=payload)
    data = response.json()

    # checks for JSON structure prior to transforming JSON response to dataframe
    if "results" in data and "items" in data["results"]:
        cleaned_json = [item for item in data["results"]["items"] if item is not None]
        if cleaned_json:
            df = pd.json_normalize(cleaned_json)
    
    df['tradedatetimeutc'] = pd.to_datetime(df['tradedatetimeutc'], format='%m/%d/%Y %I:%M:%S %p').dt.date
    
    float_cols = ['open', 'high', 'low', 'close']
    # df[float_cols] = df[float_cols].astype(float)
    df[float_cols] = df[float_cols].replace('', pd.NA)
    df[float_cols] = df[float_cols].apply(pd.to_numeric, errors='coerce')

    
    df['time_inserted'] = datetime.now()
    df = df.rename(columns={'tradedatetimeutc': 'date'})

    
    df.to_sql(name='electric_index_price_day_ahead', con=engine, schema='enverus', index=False, if_exists='append')
    print(f'success for {len(df)} rows')

    # optional for monitoring
    #client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))
    #client.chat_postMessage(channel='#test-alerts-channel', text=f"Electric Index Price - Inserted {len(df)} rows")
    
default_args = {
    'owner': 'ehua',
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5)
    
}

with DAG(
    dag_id = 'day_ahead_index_electric_price_v1',
    default_args = default_args,
    description = 'Daily script to fetch Enverus Electric index prices',
   
    start_date = days_ago(1),
    
    schedule_interval = '45 23 * * *'
) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch,
        
    )

    dedupe_task = PostgresOperator(
        task_id ='delete_old_data',
        postgres_conn_id='postgres_prod',
        sql="""
            DELETE FROM enverus.electric_index_price_day_ahead where
                date = CURRENT_DATE + INTERVAL '1 DAY'
                ;
            
            """
    )


    
dedupe_task >> fetch_task
