"""
Description: 
    1. Queries Prospect or Closed Lost contracts (gas and electric) - can add more stages, but these have the
        most business case in terms of developing message for clients upon receiving these alerts
    2. checks if their futures rate today for their renewal start months 
        (24 mo. term after contract end date if Closed Lost or contract create date if Prospect)
        is >= delta OR <= delta (default 10%, but is an editable field in Salesforce)
    3. Checks if the Salesforce opportunity record ID exists yet in a logging table, filters out any duplicates
    4. Applies some dataframe transformations
    5. Generates the text for the Slack message and its subsequent thread replies of each opportunity
    6. Passes in Slack usernames by mapping the IDs to a CSV in the Airflow directory
    7. Posts the Slack message, and logs the IDs in the same logging table from step 3
Schedule: Runs every weekday at 14:10 UTC (9:10 AM CT)
"""


from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import timedelta, datetime
from sqlalchemy import create_engine
import pandas as pd
import slack
import os

from dotenv import load_dotenv
load_dotenv()



conn_string = os.getenv('POSTGRES_CONN_STRING')
engine = create_engine(conn_string)
conn = engine.connect()
client = slack.WebClient(token=os.getenv('SLACK_ABEL_TOKEN'))

# same logic as CW Futures.py
def insert():
    query = """ 
                 SELECT * FROM _market_.mv_marketwatch_noncw_electric_futures
                    WHERE 
                        (
                        (CASE 
                            WHEN delta IS NULL THEN perc_decrease_from_close_or_create_date >= 0.1 
                            ELSE perc_decrease_from_close_or_create_date >= delta 
                        END)
                        OR 
                        (CASE 
                            WHEN delta IS NULL THEN perc_decrease_from_1year_avg >= 0.1 
                            ELSE perc_decrease_from_1year_avg >= delta 
                        END)
                        OR 
                        (CASE 
                            WHEN delta IS NULL THEN perc_decrease_from_close_or_create_date <= -0.1 
                            ELSE perc_decrease_from_close_or_create_date <= delta * -1 
                        END)
                        OR 
                        (CASE 
                            WHEN delta IS NULL THEN perc_decrease_from_1year_avg <= -0.1 
                            ELSE perc_decrease_from_1year_avg <= delta * -1 
                        END)
                        )

                        AND 
                            (stage = 'Prospect'
                            OR stage = 'Closed Lost')
                        AND
                            perc_decrease_from_close_or_create_date IS NOT NULL

                    UNION ALL

                    SELECT * FROM _market_.mv_marketwatch_noncw_gas_futures
                    WHERE 
                        (
                        (CASE 
                            WHEN delta IS NULL THEN perc_decrease_from_close_or_create_date >= 0.1 
                            ELSE perc_decrease_from_close_or_create_date >= delta 
                        END)
                        OR 
                        (CASE 
                            WHEN delta IS NULL THEN perc_decrease_from_1year_avg >= 0.1 
                            ELSE perc_decrease_from_1year_avg >= delta 
                        END)
                        OR 
                        (CASE 
                            WHEN delta IS NULL THEN perc_decrease_from_close_or_create_date <= -0.1 
                            ELSE perc_decrease_from_close_or_create_date <= delta * -1 
                        END)
                        OR 
                        (CASE 
                            WHEN delta IS NULL THEN perc_decrease_from_1year_avg <= -0.1 
                            ELSE perc_decrease_from_1year_avg <= delta * -1 
                        END)
                        )

                        AND 
                            (stage = 'Prospect'
                            OR stage = 'Closed Lost')
                        AND
                            perc_decrease_from_close_or_create_date IS NOT NULL
                            
                    ORDER BY kwh_e DESC
                
            """
    df = pd.read_sql(query, conn)


    dedupe_query = """
                    SELECT id FROM log.marketwatch_noncw_futures
                    """
    dupe_id_df = pd.read_sql(dedupe_query, conn)
    

    
    before_dedupe_count = len(df)
    df = df[~df['id'].isin(dupe_id_df['id'])]
    after_dedupe_count = len(df)
    print(f"Initial count: {before_dedupe_count} // duplicates removed: {after_dedupe_count - before_dedupe_count}")

    if after_dedupe_count > 0:
        
        # crop df to prevent overload on Slack msgs
        df = df.head(5)
        df.reset_index(drop=True, inplace=True)
        df['perc_decrease_from_close_or_create_date'] = (df['perc_decrease_from_close_or_create_date'] * 100).round(1)
        df['perc_decrease_from_1year_avg'] = (df['perc_decrease_from_1year_avg'] * 100).round(1)
        df['perc_decrease_from_2year_avg'] = (df['perc_decrease_from_2year_avg'] * 100).round(1)
        df['cs_account_manager_name'] = df['cs_account_manager_name'].apply(lambda x: f"{x.split()[0]} {x.split()[-1][0]}." if pd.notnull(x) else None)
        df['kwh_e'] = df['kwh_e'].astype(float)

        df['kwh_e'] = df['kwh_e'].apply(lambda x: "{:,}".format(int(round(x))) if pd.notnull(x) else x)
        # truncating it for text-readable
        df['kwh_e_text'] = df['kwh_e'].apply(lambda x: f"{int(float(x.replace(',', '')) // 1_000_000)}M" if pd.notnull(x) else x)

        slack_msg(df)


        
def slack_msg(df):

    thread_title = f":warning: Futures rates have changed sharply for {len(df)} *Prospect* or *Closed Lost* contract(s):"
 
    response = client.chat_postMessage(

            # swap comments for channel name if you want to send alerts to test channel
            #channel='#test-alerts-channel',
            channel='#marketwatch-alerts',
            text=thread_title
        )
    
   
    slack_df = pd.read_csv('dags/slack_id_mapping.csv')
    df = pd.merge(df, slack_df, how='left', on='agent')

    thread_ts = response['ts']
    
    for index, row in df.iterrows():
        
        text = f"<{row['salesforce_url']}|{row['name']}>  (*{row['stage']}* -> _{row['kwh_e_text']} kwh-e_ -> <@{row['slack_id']}>)\n"

        if row['stage'] == 'Prospect':
            dynamic_text = 'contract creation'
        elif row['stage'] == 'Closed Lost':
            dynamic_text = 'closing'

        if row['perc_decrease_from_close_or_create_date'] < 0:
            row['perc_decrease_from_close_or_create_date'] = row['perc_decrease_from_close_or_create_date'] * -1
            text += f"   *:arrow_up: {row['perc_decrease_from_close_or_create_date']}% from {dynamic_text} date* \n"
            
        else:
            text += f"   *:arrow_down: {row['perc_decrease_from_close_or_create_date']}% from {dynamic_text} date* \n"
        
        if row['perc_decrease_from_1year_avg'] < 0:
            row['perc_decrease_from_1year_avg'] = row['perc_decrease_from_1year_avg'] * -1
            text += f"   :arrow_up: {row['perc_decrease_from_1year_avg']}% from 1-yr hist avg.\n"
        else:
            text += f"   :arrow_down: {row['perc_decrease_from_1year_avg']}% from 1-yr hist avg.\n"
        

        if row['perc_decrease_from_2year_avg'] < 0:
            row['perc_decrease_from_2year_avg'] = row['perc_decrease_from_2year_avg'] * -1
            text += f"   :arrow_up: {row['perc_decrease_from_2year_avg']}% from 2-yr hist avg.\n"
        else:
            text += f"   :arrow_down: {row['perc_decrease_from_2year_avg']}% from 2-yr hist avg.\n"

        text += "\n"

        # swap comments for channel name if you want to send alerts to test channel
        client.chat_postMessage(channel='#marketwatch-alerts', text=text, thread_ts=thread_ts)
        #client.chat_postMessage(channel='#test-alerts-channel', text=text, thread_ts=thread_ts)


    # reverting back to original float for logging purposes, since Slack msg already sent
    df['kwh_e'] = df['kwh_e'].apply(lambda x: x.replace(',', '') if pd.notnull(x) else x)


    columns_to_drop = ['kwh_e_text']
    df = df.drop(columns_to_drop, axis=1)


    # comment this line below out if you're posting to test Slack channel
    # since this helps to dedupe your dataframe before posting to production
    df.to_sql(name='marketwatch_noncw_futures', con=engine, schema = 'log', index=False, if_exists = 'append')

    
default_args = {
    'owner': 'ehua',
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5)
    
}

with DAG(
    dag_id = 'abel_alert_noncw_futures_v1',
    default_args = default_args,
    description = 'Daily script to send Slack alerts for significant futures deltas per Salesforce contract (not CW stage).',
    start_date = datetime(2024, 8, 29, 14, 10),
    schedule_interval = '10 14 * * 1-5',
    catchup=False
) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = insert
    )

fetch_task
