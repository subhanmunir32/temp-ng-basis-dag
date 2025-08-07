"""
Description: 
    1. Data source: 
    OTC FTP server - credentials in password manager
    2. Data about henry basis curve - meant to add to natural gas energy only for the full price
    3. used for one Tableau dashboard (is actively used by Market Intel)
    4. dedupes by checking for quote date in dest. table
    5. still pending schema migration - table should be in otc schema instead
    6. we bought this natural gas package ~May 2024 - that's when they even released basis as a product for data
        so earlier quote dates don't have basis present to scrape from

Schedule: Runs every weekday at 20:17 UTC (3:17 PM CT)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator


import pandas as pd
from ftplib import FTP
from sqlalchemy import create_engine, text
import os 
import re
from dotenv import load_dotenv
from datetime import datetime
#import slack

# need this, otherwise will return Module Not Found error
import pip
pip.main(["install", "xlrd"])
pip.main(["install", "openpyxl"])

load_dotenv()


conn_string = os.getenv('POSTGRES_CONN_STRING')
engine = create_engine(conn_string)
conn = engine.connect()
#client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))

server_address = os.getenv('OTC_FTP_SERVER_ADDRESS')
username = os.getenv('OTC_FTP_USERNAME')
password = os.getenv('OTC_FTP_PASSWORD')
port = int(os.getenv('OTC_FTP_PORT'))

ftp = FTP()
ftp.connect(server_address, port)
ftp.login(username, password)
files_list = ftp.nlst()




def fetch():


    # similar logic to heat rate
    for file_name in files_list:
        if (file_name.lower().endswith('.xls') or file_name.lower().endswith('.xlsx')) and '20YR' not in file_name and 'EOD_NG' in file_name:
            match = re.search(r'\d{8}', file_name)
    
            if match:
                date_string = match.group()
                quote_date = datetime.strptime(date_string, '%Y%m%d').date()
        
            
        
            if quote_date >= datetime.today().date():

            # use this condition if manually backtracing 
            #if quote_date == date(2024, 8, 9):
                

                query = text("SELECT MAX(quote_date) FROM _market_.henry_basis")
                result = conn.execute(query).fetchone()
            
                db_snapshot_date = result[0]

                print(f'quote date {quote_date}')
                print(f'max date from DB {db_snapshot_date}')
                

                # dedupe measure
                if quote_date == db_snapshot_date:
                    raise ValueError("Duplcation in database detected. Skipping data insert.")
            
                else:  
                    
                    insert(file_name, quote_date)
   
    ftp.quit()


def insert(file_name, quote_date):


    local_directory = os.getcwd()
    
    # similar logic to futures parser - writes file to directory for transforming to dataframe               
    with open(os.path.join(local_directory, file_name), 'wb') as f:
        ftp.retrbinary('RETR ' + file_name, f.write)

    print("Downloaded the file: " + file_name)
    local_file_name = os.path.join(local_directory, file_name)
    
    
    xlsx = pd.ExcelFile(local_file_name)
    regex = re.compile(r'(Fixed Prices - Mid|Full Prices - Mid)')
    
    merged_dfs = []

    # loops through 2 xlsx sheets for basis (fixed adder) and full price (adder + energy only)
    for name in xlsx.sheet_names:
        if regex.search(name):
            df = pd.read_excel(xlsx, name, header = 0)
            
            df.dropna(axis=0, how='all', inplace=True)
            df.dropna(axis=1, how='all', inplace=True)
            trunc_name = name.split()[0].lower()

            df = df.drop(df.columns[0], axis = 1)
            
            df.loc[3] = df.loc[4] + '_' + df.loc[5]
                
            df = df.T
            
            new_column_names = df.iloc[0].tolist()
            df.columns = new_column_names
            
            df = df.tail(-1)
            
            df.rename(columns={df.columns[0]: 'region_basis'}, inplace=True)

            df = df[df['region_basis'] == 'Gulf Coast_HENRY BASIS']
        
            columns_to_drop = ['Region:', 'Basis Location:', '$ MMBTU']
            df = df.drop(columns_to_drop, axis=1)

            df = df.melt(id_vars=['region_basis'], 
                        var_name='start_month', 
                        value_name='price')
            
            df['quote_date'] = quote_date 
            df['quote_date'] = pd.to_datetime(df['quote_date']).dt.date
            df['start_month'] = pd.to_datetime(df['start_month']).dt.date
            df[f'{trunc_name}_price'] = df['price'].astype(float)

            df = df.drop('price', axis=1)
            
            if merged_dfs:
                merged_df = pd.merge(merged_dfs[-1], df[['start_month', f'{trunc_name}_price']], on='start_month', how='inner')
                merged_dfs[-1] = merged_df
                
            else:
                merged_dfs.append(df)

    
    final_df = merged_dfs[-1]
    
    print(f'processed {file_name}')
    final_df.to_sql(name='henry_basis', con=engine, schema = '_market_', index=False, if_exists = 'append')
    
    #client.chat_postMessage(channel='#test-alerts-channel', text=f"Henry Basis: Sync successful - Inserted {len(final_df)} rows")
    print(f'Henry Basis - Inserted {len(final_df)} rows')

    os.remove(file_name)

default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_natural_gas_henry_basis_v1',
    default_args = default_args,
    description = 'Daily script to fetch Henry Basis from OTC',
    start_date = datetime(2024, 8, 21, 20, 17),
    schedule_interval = '17 20 * * 1-5',
    catchup = False
    
) as dag:
    
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch
    )

    
fetch_task 