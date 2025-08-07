"""
Description: 
    1. Data source:
        https://www.eia.gov/electricity/data/eia860m/ 
        Then search for most recent report - usually more than 3 months delayed
    2. Script to fetch the EIA's report on active and retiring electric generators, and what fuel type they're responsible for
        Retiring generators can affect supply side dynamics for that state
    3. Currently, this is used to populate a singular Tableau dashboard. 
        Mostly for curiosity purposes as opposed to biz case.
    
Schedule: Runs every 14th day of month day at 23:45 UTC (6:45 PM CT) 
"""

from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime
from sqlalchemy import create_engine, text
import requests
import pandas as pd
import numpy as np
from dotenv import load_dotenv
import os
import slack
from bs4 import BeautifulSoup

# requires this section, otherwise will return error 'Module Not Found'
import pip
pip.main(["install", "openpyxl"])

load_dotenv()



conn_string = os.getenv('POSTGRES_CONN_STRING')
engine = create_engine(conn_string)
conn = engine.connect()
client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))



def fetch(ti):
    url = "https://www.eia.gov/electricity/data/eia860m/"
    response = requests.get(url)
    if response.status_code == 200:
        soup = BeautifulSoup(response.content, 'html.parser')

        # used for searching for most recent report in webpage
        latest_report_link = None
        max_date = None

        for link in soup.find_all('a'):
            if 'title' in link.attrs:
                title = link.attrs['title']
                if 'EIA 860M' in title and 'codes' not in title:
                    title = title.replace('EIA 860M ', '')

                    # loop to find the most recent month's report dynamically
                    report_date = datetime.strptime(title, "%B %Y")
                    if max_date is None or report_date > max_date:
                        max_date = report_date
                        latest_report_link = link['href']
                            

        if latest_report_link:
            print('latest report')
            print(latest_report_link)

            # once getting the latest report, check if already present in dest. table
            query = text("SELECT MAX(snapshot_date) FROM _market_.eia_electric_generator_inventory")
            result = conn.execute(query).fetchone()
            
            db_snapshot_date = result[0]

            print('EIA Snapshot Date')
            print(max_date)

            print('Database Most Recent')
            print(db_snapshot_date)

            conn.close()
            if db_snapshot_date is None or db_snapshot_date < max_date:
            
                # ti xcom pushes are how you pass values / variables between tasks
                # in retrospect, a xcom is needed, nor does there need to be two tasks in this DAG
                # all this logic could be handled with one function
                ti.xcom_push(key='report_link', value=latest_report_link)
                ti.xcom_push(key='snapshot_date', value=max_date)
            else:  
                # next task will not fire if this is raised
                raise ValueError("Duplcation in database detected. Skipping data insert.")
                
        else:
            print("No recent report found")


# the ti arg helps to transfer the xcoms from the first task
def insert(ti):
    
    report_link = ti.xcom_pull(key='report_link', task_ids='fetch')
    snapshot_date = ti.xcom_pull(key='snapshot_date', task_ids='fetch')


    # searches for the data in the webpage's most recent report
    report_url = "https://www.eia.gov" + report_link
    response = requests.get(report_url)
    if response.status_code == 200:
        with open('report.xlsx', 'wb') as f:
            f.write(response.content)

        # parses through each sheet and appends to the same dest. table
        xls_sheets = ['Operating', 'Planned', 'Retired', 'Canceled or Postponed']
        dfs = pd.read_excel('report.xlsx', sheet_name=None)
        for sheet_name in xls_sheets:
            if sheet_name in dfs:
                print(sheet_name)
                df = dfs[sheet_name]

                df = df.dropna(how='all')
                df = df.dropna(axis=1, how='all')
                df = df.reset_index(drop=True)

                df.columns = df.iloc[0]
                df = df.drop(0)

                # lat and long coordinates from data source
                columns_to_remove = ['Bing Map', 'Google Map']
                df = df.drop(columns=columns_to_remove, errors='ignore') 
                df = df.dropna(subset=['Plant ID'])   
                df.columns = [column.lower().replace(' ', '_') for column in df.columns]

                df['time_inserted'] = datetime.now()
                df['snapshot_date'] = snapshot_date
                df['source'] = sheet_name
                df = df.replace('', np.nan)
                df = df.replace(' ', np.nan)

                
                df.to_sql(name='eia_electric_generator_inventory', con=engine, schema = '_market_', index=False, if_exists = 'append')
                #client.chat_postMessage(channel='#test-alerts-channel', text=f"Electric Generator Inventory ({sheet_name}): Sync successful for snapshot: {snapshot_date} - Inserted {len(df)} rows")

                print(f'inserted {len(df)} records')


    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_gen_capacity_v2',
    default_args = default_args,
    description = 'Monthly script to screen scrape data from EIA for Generator Capacity Updates (XLS file)',
    start_date = datetime(2024, 8, 29, 23, 45),
    schedule_interval = '45 23 */14 * *',
    catchup=False
    
) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch
    )

    insert_task = PythonOperator(
        task_id ='insert',
        python_callable = insert,
        trigger_rule='all_success'
    )

# fetch task must return success status for insert to fire
fetch_task >> insert_task
