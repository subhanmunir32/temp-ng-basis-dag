"""
Description: 
    1. Data source:
        https://www.cftc.gov/dea/newcot/deacom.txt
        Column names:
        https://www.cftc.gov/MarketReports/CommitmentsofTraders/HistoricalViewable/cotvariableslegacy.html
    2. Script to fetch the CFTC's weekly Commitment of Traders report, printed on a txt file for parsing
    3. Includes data on quantity of short and long positions, volume, etc.
        Currently, this is used to populate a singular Tableau dashboard. 
        Mostly for curiosity purposes as opposed to biz case.
    4. Dedupe logic in this script is handled by selecting for max data from df and matching it with
        current report quote date
Schedule: Runs every 7th day of month day at 20:10 UTC (3:10 PM CT) 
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
from io import BytesIO

# requires this section, otherwise will return error 'Module Not Found'
import pip
pip.main(["install", "openpyxl"])

load_dotenv()



conn_string = os.getenv('POSTGRES_CONN_STRING')
engine = create_engine(conn_string)
conn = engine.connect()
#client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))


def fetch():

    
    url = "https://www.cftc.gov/dea/newcot/deacom.txt"
    response = requests.get(url)
    if response.status_code == 200:
        content_bytes = BytesIO(response.content)
        df = pd.read_csv(content_bytes)
        
        # when parsing the data here, they provide the column names separately on a separate page
        # need to manually pass in the col names and then structure the dataframe
        with open('dags/column_names.txt', 'r') as file:
            col_names = [line.strip().strip(', ') for line in file]
            
        
    
        df.loc[-1] = df.columns
        df = df.reset_index(drop=True)
        df.columns = col_names

        # column name sanitization
        df.columns = df.columns.str.lower().str.replace(' ', '_').str.replace('"', '').str.replace('=', '').str.replace('-', '_').str.replace(r'\(|\)', '', regex=True)
       
        drop_cols = ['as_of_date_in_form_yymmdd', 'cftc_region_code', 'cftc_contract_market_code', 'cftc_contract_market_code_quotes', 'cftc_market_code_in_initials_quotes', 'cftc_commodity_code_quotes']
        df = df.drop(columns=drop_cols, axis=1)



        # dedupe logic compared to dest. table max quote date
        query = text("SELECT MAX(as_of_date_in_form_yyyy_mm_dd) FROM _market_.cftc_cot_reports")
        result = conn.execute(query).fetchone()
        db_snapshot_date = result[0]

        print('Database date')
        print(db_snapshot_date)

        print('Dataframe date')
        df_snapshot_date = df['as_of_date_in_form_yyyy_mm_dd'].max()
        print(df_snapshot_date)


        
        if db_snapshot_date is None or db_snapshot_date < df_snapshot_date:
            
            # commodity codes that the CoT uses - I went through each line by line to find which to not select for
            drop_codes = [1, 2, 5, 7, 21, 22, 25, 26, 33, 37 , 39, 40, 47, 50, 52, 63, 54, 57, 58, 61, 63, 66, 73, 75, 76, 80, 84, 85, 88, 90, 92, 95, 96, 102, 112, 122, 134, 135, 146, 188, 189, 191, 192, 232, 99, 864, 865]
            df = df[~df['cftc_commodity_code'].isin(drop_codes)]
            df = df.reset_index(drop=True)

            df.to_sql(name='cftc_cot_reports', con=engine, schema='_market_', index=False, if_exists='append')
            #client.chat_postMessage(channel='#test-alerts-channel', text=f"COT Report: Sync successful - Inserted {len(df)} rows")

        else:
            raise ValueError("Duplcation in database detected. Skipping data insert.")
    

    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_cot_report_v2',
    default_args = default_args,
    description = 'Weekly script to screen scrape data from CFTC for Commitment of Traders Report for Commodity Futures and Options.',
    start_date = datetime(2024, 8, 29, 20, 10),
    schedule_interval = '10 20 */7 * *',
    catchup=False
) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch
    )


fetch_task
