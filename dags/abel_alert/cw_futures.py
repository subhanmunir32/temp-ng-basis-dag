"""
Description: 
    1. Queries Closed Won contracts (gas and electric)
    2. checks if their futures rate today for their renewal start months (24 mo. term after contract end date)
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


def insert():
    # UNIONS electric w gas materialized views (appends them as new rows)
    # UNION only works if the two SELECT results have the exact same schema
    # Currently creates the alert condition based off close date and 1year historical avg, not 2year
    # delta field is the custom Salesforce field for someone to input their own % threshold

    query = """ 
                 SELECT * FROM _market_.mv_marketwatch_cw_electric_futures
                WHERE 
                    ((CASE 
                        WHEN delta IS NULL THEN perc_decrease_from_close_date >= 0.1 
                        ELSE perc_decrease_from_close_date >= delta 
                    END)
                    OR 
                    (CASE 
                        WHEN delta IS NULL THEN perc_decrease_from_1year_avg >= 0.1 
                        ELSE perc_decrease_from_1year_avg >= delta 
                    END)
                    OR 
                    (CASE 
                        WHEN delta IS NULL THEN perc_decrease_from_close_date <= -0.1 
                        ELSE perc_decrease_from_close_date <= delta * -1 
                    END)
                    OR 
                    (CASE 
                        WHEN delta IS NULL THEN perc_decrease_from_1year_avg <= -0.1 
                        ELSE perc_decrease_from_1year_avg <= delta * -1 
                    END))
					
					AND
						perc_decrease_from_close_date IS NOT NULL

                UNION ALL

                SELECT * FROM _market_.mv_marketwatch_cw_gas_futures
                WHERE 
                    ((CASE 
                        WHEN delta IS NULL THEN perc_decrease_from_close_date >= 0.1 
                        ELSE perc_decrease_from_close_date >= delta 
                    END)
                    OR 
                    (CASE 
                        WHEN delta IS NULL THEN perc_decrease_from_1year_avg >= 0.1 
                        ELSE perc_decrease_from_1year_avg >= delta 
                    END)
                    OR 
                    (CASE 
                        WHEN delta IS NULL THEN perc_decrease_from_close_date <= -0.1 
                        ELSE perc_decrease_from_close_date <= delta * -1 
                    END)
                    OR 
                    (CASE 
                        WHEN delta IS NULL THEN perc_decrease_from_1year_avg <= -0.1 
                        ELSE perc_decrease_from_1year_avg <= delta * -1 
                    END))
					
					AND
						perc_decrease_from_close_date IS NOT NULL

                ORDER BY kwh_e DESC
                
                
            """
    df = pd.read_sql(query, conn)
    print('query df')
    print(df)


    # queries existing ID records to filter out duplicates from the Slack msg
    dedupe_query = """
                    SELECT id FROM log.marketwatch_futures
                    """
    dupe_id_df = pd.read_sql(dedupe_query, conn)

    
    before_dedupe_count = len(df)
    df = df[~df['id'].isin(dupe_id_df['id'])]
    after_dedupe_count = len(df)
    print(f"Initial count: {before_dedupe_count} // duplicates removed: {after_dedupe_count - before_dedupe_count}")

    if after_dedupe_count > 0:
        

        # I trimmed the dataframe to prevent Slack from overloading opportunities that meet the condition
        # can be removed, since technically an alert could be delayed and not reported on the day of 
        print('cropping df to prevent msg overload')
        df = df.head(10)

        df.reset_index(drop=True, inplace=True)
        df['perc_decrease_from_close_date'] = (df['perc_decrease_from_close_date'] * 100).round(1)
        df['perc_decrease_from_1year_avg'] = (df['perc_decrease_from_1year_avg'] * 100).round(1)
        df['perc_decrease_from_2year_avg'] = (df['perc_decrease_from_2year_avg'] * 100).round(1)
        df['cs_account_manager_name'] = df['cs_account_manager_name'].apply(lambda x: f"{x.split()[0]} {x.split()[-1][0]}." if pd.notnull(x) else None)
        df['kwh_e'] = df['kwh_e'].astype(float)
        df['kwh_e'] = df['kwh_e'].round().astype(int)
        df['kwh_e'] = df['kwh_e'].apply(lambda x: "{:,}".format(x))


        # generates two different dataframes based on +10% increase or -10% decrease on futures
        # since these will be two different Slack msgs
        neg_df = df[df['perc_decrease_from_close_date'] >= 10]
        pos_df = df[df['perc_decrease_from_close_date'] <= -10]

        if len(neg_df) > 0:
            neg_df['alert_type'] = 'decrease'
            print('neg_df')
            print(neg_df)

            slack_msg(neg_df, 'neg')

        if len(pos_df) > 0:
            pos_df['alert_type'] = 'increase'

            print('pos_df')
            print(pos_df)

            slack_msg(pos_df, 'pos')


        
def slack_msg(df, text):

    if text == 'neg':
        # you can embed Slack emojis using the :: notation and checking Slack API
        thread_title = f":white_check_mark: Futures rates have dropped >10% for {len(df)} *Closed Won* contract(s):"
    elif text == 'pos':
        thread_title = f":small_red_triangle: Futures rates have increased >10% for {len(df)} *Closed Won* contract(s):"
            
    response = client.chat_postMessage(

            # swap comments for channel name if you want to send alerts to test channel
            #channel='#test-alerts-channel',
            channel='#marketwatch-alerts',
            text=thread_title
        )
    
    print(response)
    
    # swaps out Slack IDs for their corresponding text name
    slack_df = pd.read_csv('dags/slack_id_mapping.csv')
    df = pd.merge(df, slack_df, how='left', on='agent')
    
    print('after merging dfs')
    print(df.columns)

    thread_ts = response['ts']
    
    # generates Slack nested thread replies in the overlying Slack msg
    # the repetitive code below just corrects for showing an up or down arrow based on % sign
    for index, row in df.iterrows():
        
        text = f"<{row['salesforce_url']}|{row['name']}>  _({row['kwh_e']} kwh-e_ -> <@{row['slack_id']}> -> {row['cs_account_manager_name']})\n"


        if row['perc_decrease_from_close_date'] < 0:
            row['perc_decrease_from_close_date'] = row['perc_decrease_from_close_date'] * -1
            text += f"   *:arrow_up: {row['perc_decrease_from_close_date']}% from original signing date* \n"
            
        else:
            text += f"   *:arrow_down: {row['perc_decrease_from_close_date']}% from original signing date* \n"
        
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


    df['kwh_e'] = df['kwh_e'].str.replace(',', '')

    # comment this line below out if you're posting to test Slack channel
    # since this helps to dedupe your dataframe before posting to production
    df.to_sql(name='marketwatch_futures', con=engine, schema = 'log', index=False, if_exists = 'append')

    
default_args = {
    'owner': 'ehua',
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5)
    
}

with DAG(
    dag_id = 'abel_alert_cw_futures_v1',
    default_args = default_args,
    description = 'Daily script to send Slack alerts for significant futures deltas per Salesforce contract.',
    start_date = datetime(2024, 8, 29, 14, 5),
    schedule_interval = '5 14 * * 1-5',
    catchup=False
) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = insert
    )

fetch_task
