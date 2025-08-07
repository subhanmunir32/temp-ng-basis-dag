"""
Description: 
    1. Data source: 
        https://api.eia.gov/v2/electricity/electric-power-operational-data/data/?frequency=monthly&data[0]=generation&facets[location][]=AK&facets[location][]=AL&facets[location][]=AR&facets[location][]=AZ&facets[location][]=CA&facets[location][]=CO&facets[location][]=CT&facets[location][]=DC&facets[location][]=DE&facets[location][]=FL&facets[location][]=GA&facets[location][]=HI&facets[location][]=IA&facets[location][]=ID&facets[location][]=IL&facets[location][]=IN&facets[location][]=KS&facets[location][]=KY&facets[location][]=LA&facets[location][]=MA&facets[location][]=MD&facets[location][]=ME&facets[location][]=MI&facets[location][]=MN&facets[location][]=MO&facets[location][]=MS&facets[location][]=MT&facets[location][]=NC&facets[location][]=ND&facets[location][]=NE&facets[location][]=NH&facets[location][]=NJ&facets[location][]=NM&facets[location][]=NV&facets[location][]=NY&facets[location][]=OH&facets[location][]=OK&facets[location][]=OR&facets[location][]=PA&facets[location][]=RI&facets[location][]=SC&facets[location][]=SD&facets[location][]=TN&facets[location][]=TX&facets[location][]=UT&facets[location][]=VA&facets[location][]=VT&facets[location][]=WA&facets[location][]=WI&facets[location][]=WV&facets[location][]=WY&facets[fueltypeid][]=AOR&facets[fueltypeid][]=COW&facets[fueltypeid][]=HYC&facets[fueltypeid][]=NG&facets[fueltypeid][]=NUC&facets[fueltypeid][]=PET&facets[sectorid][]=99&start=2001-01&sort[0][column]=period&sort[0][direction]=desc&offset=0&length=5000
        Accesses EIA API for Fuel mixes by state (API params can be found on their UI)
    2. Establishes deduping by deleting / overwriting past 3 months data for most fresh version
        Similar overwrite logic to fuel mix by ISO, but this data is typically 3 months behind 
        i.e Sep will only report up to June 
    3. transforms dataframe - their IDs for certain fuel type names had to be dug through and decoded,
        which I provided for in fuel_mapping dict
    4. EIA API has built-in pagination, but if this cron job runs everyday it should 
        never surpass 5k records in one iter anyway
Schedule: Runs every month on the first day on first hour
"""

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator


from datetime import datetime
from dateutil.relativedelta import relativedelta
from sqlalchemy import create_engine
import requests
import pandas as pd
from dotenv import load_dotenv
import os
#import slack
load_dotenv()



def fetch():
    eia_base = os.getenv('EIA_BASE')
    state_fuel_mix_path = os.getenv('STATE_FUEL_MIX_PATH')
    conn_string = os.getenv('POSTGRES_CONN_STRING')
    engine = create_engine(conn_string)
    #client = slack.WebClient(token=os.getenv('SLACK_TOKEN'))
    

    if eia_base is None or state_fuel_mix_path is None or conn_string is None:
        raise ValueError("Environment variables not properly set.")
    
    url = eia_base + state_fuel_mix_path

    current_date = datetime.now()
    start_date = (current_date - relativedelta(months=3)).strftime('%Y-%m')
    print(f'start date: {start_date}')


    params = {
        'api_key': os.getenv('API_KEY'),
        'frequency': 'monthly',
        'data[0]': 'generation',
        'facets[location][]': ['AK', 'AL', 'AR', 'AZ', 'CA', 'CO', 'CT', 'DC', 'DE', 'FL', 'GA', 'HI', 'IA', 'ID', 'IL', 'IN', 'KS', 'KY', 'LA', 'MA', 'MD', 'ME', 'MI', 'MN', 'MO', 'MS', 'MT', 'NC', 'ND', 'NE', 'NH', 'NJ', 'NM', 'NV', 'NY', 'OH', 'OK', 'OR', 'PA', 'RI', 'SC', 'SD', 'TN', 'TX', 'UT', 'VA', 'VT', 'WA', 'WI', 'WV', 'WY'],
        'facets[fueltypeid][]': ['AOR', 'COW', 'HYC', 'NG', 'NUC', 'PET'],
        'facets[sectorid][]': '99',
        #'start': '2024-04-11T05',
        'start': start_date,
        'sort[0][column]': 'period',
        'sort[0][direction]': 'asc',
        'offset': 0,
        'length': 5000
    }

    iteration = 0
    while True:

        response = requests.get(url, params=params)
        json_data = response.json()

        if not json_data['response']['data']:
            break
        
        df = pd.json_normalize(json_data, ['response', 'data'])

        
        
        df['date'] = pd.to_datetime(df['period'] + '-01', format='%Y-%m-%d')

        fuel_mapping = {
            'PET': 'Petroleum',
            'NG': 'Natural Gas',
            'COW': 'Coal',
            'NUC': 'Nuclear',
            'HYC': 'Hydroelectric',
            'AOR': 'Renewables'
        }

        df['fuel_source'] = df['fueltypeid'].map(fuel_mapping)


        df = df.rename(columns={'location': 'state_initials'})

        df = df[['date', 'state_initials', 'fuel_source', 'generation']]

        df.to_sql(name='state_fuel_mix', con=engine, schema='eia', index=False, if_exists='append')
        params['offset'] += 5000
        iteration += 1
        print(f'iter {iteration} - {len(df)} records inserted')

        # optional for monitoring
        #client.chat_postMessage(channel='#test-alerts-channel', text=f"Fuel Mixes (State): Sync successful - Iteration {iteration} - Inserted {len(df)} rows")
        
    
    
default_args = {
    'owner': 'ehua'
    
}

with DAG(
    dag_id = 'market_intel_fuel_mix_by_state_v1',
    default_args = default_args,
    description = 'Daily script to fetch data from EIA API for Fuel Mixes by ISO',
    start_date = datetime(2024, 8, 1),
    schedule_interval = '0 0 1 * *',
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
            delete from eia.state_fuel_mix where
                date >= DATE_TRUNC('month', CURRENT_DATE) - INTERVAL '3 months'
                ;
            
            """
    )

dedupe >> fetch_task


