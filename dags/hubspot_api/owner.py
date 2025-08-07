"""
Description: 
    1. Hubspot API about 100 records per 10 seconds
    2. Select for Hubspot workspace owners records
    3. dedupes against current IDs in dest. table, removes nulls, unpacks JSON structure for teams col.
        (couldn't be unpacked later in SQL)
    4. Moved from Airbyte to Airflow, since the stream was bugged and not syncing new owner records
        (reflects a gradual transition from no-code to in-house control of behavior)
        (i. even if owner API doesn't work, we will still preserve the records in our tables)
Schedule: Runs every Friday at 12:20 UTC (2:20 AM CT)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime
import numpy as np
from sqlalchemy import create_engine, text
import pandas as pd
import os
from dotenv import load_dotenv
from dags.utils.slack_notifications import  create_slack_callback
load_dotenv()

# all new libraries have issues in requirements.txt
import pip
pip.main(["install", "hubspot-api-client"])

import hubspot

from hubspot.crm.owners import ApiException


def fetch():
    access_token = os.getenv('HUBSPOT_OWNER_READ_ONLY_API_KEY')
    conn_string = os.getenv('POSTGRES_HUBSPOT_CONN_STRING')
    engine = create_engine(conn_string)
    conn = engine.connect()
    # API token just to read from owners
    client = hubspot.Client.create(access_token=access_token)

    dedupe_query = text("SELECT DISTINCT id FROM hubspot.airflow_owner_team")
    dedupe_df = pd.read_sql(dedupe_query, conn)
    

    try:
        
        api_response = client.crm.owners.owners_api.get_page(limit=500, archived=False)

        owners_data = api_response.to_dict().get('results', [])
        df = pd.DataFrame(owners_data)

        # dedupe logic from DISTINCT ids from dest. atble
        before_dedupe_count = len(df)
        df = df[~df['id'].isin(dedupe_df['id'])]
        after_dedupe_count = len(df)
        print(f"Initial count: {before_dedupe_count} // duplicates removed: {after_dedupe_count - before_dedupe_count}")

        if after_dedupe_count > 0:
            
            
            # removes decimals from user_id before converting to str
            df['user_id'] = df['user_id'].apply(lambda x: str(int(x)) if pd.notnull(x) else np.nan)
            
            # preserve JSON structure and pass into table - I'll transform using SQL instead
            text_cols = ['first_name', 'last_name', 'id', 'user_id', 'email']


            # convert the cols in that list to str
            df[text_cols] = df[text_cols].astype(str)
            df[text_cols] = df[text_cols].map(lambda x: str(x) if pd.notnull(x) else np.nan)

            # validates teams JSON before normalizing it
            df['teams'] = df['teams'].apply(lambda x: x[0] if isinstance(x, list) and len(x) > 0 else {})

            json_df = pd.json_normalize(df['teams'])
            # prevents duplicate column naming
            json_df.columns = ['team_' + col for col in json_df.columns]

            # makes sure the unpacked JSON rows match the original DF when concat together
            json_df.reset_index(drop=True, inplace=True)
            df = pd.concat([df.reset_index(drop=True).drop(columns='teams'), json_df], axis=1)
            

            # NULL corrections
            # for some reason np.nan is literally printing nan as a value, so replacing them again here with empty value
            df.replace([None, '', np.nan], np.nan, inplace=True)
            df = df.replace('nan', np.nan)

            df.to_sql(name='airflow_owner_team', con=engine, schema='hubspot', index=False, if_exists='append')
            print(f'Success for {len(df)} rows')

        else:
            raise ValueError("No new owner data detected. Skipping data insert.")
        
    except ApiException as e:
        print("Exception when calling owners_api->get_page: %s\n" % e)


slack_notifier_on_failure = create_slack_callback(
    "🔥 hubspot_api_owner_v2 failed!",
    "#tech-alerts"
)

default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'hubspot_api_owner_v2',
    default_args = default_args,
    description = 'Script every day to overwrite IDs for Hubspot owners into a table',
    start_date = datetime(2024, 8, 30, 12, 20),
    schedule_interval = '20 12 * * *',
    catchup=False,
    on_failure_callback=slack_notifier_on_failure
) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch,
    )

fetch_task
