"""
Description: 
    1. Data source: 
    OTC FTP server - credentials in password manager
    2. Data about futures heat rates (how expensive energy is to produce in relationship with natural gas prices)
    3. used for one Tableau dashboard 
    4. dedupes by checking for quote date in dest. table

Schedule: Runs every weekday at 20:15 UTC (3:15 PM CT)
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

start_time = datetime.now()




def fetch():

    # checks FTP server, checks for xlsx / xls files, parses for date, checks if there's a file equal to today
    for file_name in files_list:
        if (file_name.lower().endswith('.xls') or file_name.lower().endswith('.xlsx')) and '20YR' not in file_name and 'EOD_PW' in file_name:
            match = re.search(r'\d{8}', file_name)
    
            if match:
                date_string = match.group()
                quote_date = datetime.strptime(date_string, '%Y%m%d').date()
                
            
            if quote_date >= datetime.today().date():
            
            # use this condition if manually backtracing
            #if quote_date >= date(2024, 8, 9):
                

                query = text("SELECT MAX(quote_date) FROM otc.heat_rate")
                result = conn.execute(query).fetchone()
                db_snapshot_date = result[0]
                
                print(f'max date in DB: {db_snapshot_date}')
                print(f'quote date {quote_date}')

                
                # dedupe measure
                if quote_date == db_snapshot_date:
                    raise ValueError("Duplcation in database detected. Skipping data insert.")
            
                else:  
                    insert(file_name, quote_date)
                
    # closes connection to FTP server
    ftp.quit()
    

    
    

def insert(file_name, quote_date):

   
    local_directory = os.getcwd()
    
    # similar logic to futures parser - writes file to directory for transforming to dataframe
    with open(os.path.join(local_directory, file_name), 'wb') as f:
        ftp.retrbinary('RETR ' + file_name, f.write)

    print("Downloaded the file: " + file_name)
    local_file_name = os.path.join(local_directory, file_name)
    
    
    xlsx = pd.ExcelFile(local_file_name)
    # searches only for this specific sheet
    regex = re.compile(r'(Heat Rates - Mid)')

    print(local_file_name)
    
    # if there were multiple sheets, would loop throughn each one
    for name in xlsx.sheet_names:
        if regex.search(name):
            df = pd.read_excel(xlsx, name, header = 0)
            
            # cleans dataframe
            df.dropna(axis=0, how='all', inplace=True)
            df.dropna(axis=1, how='all', inplace=True)

            df = df.drop(df.columns[0], axis = 1)
            
            df.loc[3] = df.loc[4] + '_' + df.loc[5]
                
            df = df.T
        
            new_column_names = df.iloc[0].tolist()
            df.columns = new_column_names

            df = df.tail(-1)

            df.rename(columns={df.columns[0]: 'iso_zone'}, inplace=True)
            
            columns_to_drop = ['ISO:', 'Market:', '$/C$ - MWh']
            df = df.drop(columns_to_drop, axis=1)
            df.rename(columns={df.columns[1]: 'hours'}, inplace=True)

            # transposes start months to be new rows
            df = df.melt(id_vars=['iso_zone', 'hours'], 
                            var_name='start_month', 
                            value_name='price')
            
            df['quote_date'] = quote_date 
            df['iso_zone'] = df['iso_zone'].str.upper()

            

            # maps region and time values from our postgres tables - IDs have been manually decoded from OTC
            iso_sql_query = """
                SELECT DISTINCT iso_zone, id::INTEGER
                    FROM iso_zone_mapping i
                    LEFT JOIN utility_to_iso_mapping uim ON i.id = uim.iso_zone_id
                    LEFT JOIN utility_key_id uk ON uim.utility_id = uk.utility_id 
                    WHERE uk.salesforce_id IS NOT NULL OR id = 234
                """

            result = conn.execute(text(iso_sql_query))
            iso_df = pd.DataFrame(result.fetchall(), columns = result.keys())
                
                
            hour_sql_query = """
                        SELECT peak_hour AS hours, time_id
                        FROM options_peak_hour_mapping
                        """

            result = conn.execute(text(hour_sql_query))
            time_df = pd.DataFrame(result.fetchall(), columns = result.keys())
            

            df = pd.merge(df, iso_df, how='left', on='iso_zone')
            df = df[df['id'].notnull()]


            df = pd.merge(df, time_df, how='left', on='hours')
            
            # changing all data types
            df['id'] = df['id'].astype(int)

            df['time_id'] = df['time_id'].fillna(-1)
            df['time_id'] = df['time_id'].astype(int)
            df['start_month'] = pd.to_datetime(df['start_month']).dt.date
            df['quote_date'] = pd.to_datetime(df['quote_date']).dt.date
            df['price'] = df['price'].astype(float)


            columns_to_drop = ['iso_zone', 'hours']
            df = df.drop(columns_to_drop, axis=1)


            df.to_sql(name='heat_rate', con=engine, schema = 'otc', index=False, if_exists = 'append')
            

            #client.chat_postMessage(channel='#test-alerts-channel', text=f"Heat Rates: Sync successful - Inserted {len(df)} rows")
            print(f'Heat Rates - Inserted {len(df)} rows')

    
    # removes file that was downloaded in environment
    os.remove(file_name)
    
    # measures how much time script took
    end_time = datetime.now()
    print(f'{(end_time - start_time).total_seconds()} secs')
    
    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_natural_gas_heat_rate_v1',
    default_args = default_args,
    description = 'Daily script to fetch heat rates from OTC',
    start_date = datetime(2024, 8, 21, 20, 15),
    schedule_interval = '15 20 * * 1-5',
    catchup = False

) as dag:
    
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = fetch
    )


fetch_task
