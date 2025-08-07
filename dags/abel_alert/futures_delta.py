"""
Description: 
    1. Queries pre-generated weekly and monthly rolling deltas compared to last week and month respectiveky
        for futures rates for all of our deregulated ISO zones
    2. uses matplotlib library to apply formattting, line generation, dynamic coloring
Schedule: Runs every Monday at 13:30 UTC (8:30 AM CT)
"""

from airflow import DAG
from airflow.operators.python import PythonOperator

from datetime import timedelta, datetime
from sqlalchemy import create_engine
import pandas as pd
from dotenv import load_dotenv
import os
import slack
import numpy as np

# matplotlib isn't being properly installed from requirements.txt
# this is a rough workaround, since this installs the library at runtime (I believe) as opposed to in environment
# without this, Airflow will return error 'module 'matplotlib' not found'
import pip
pip.main(["install", "matplotlib"])

import matplotlib.pyplot as plt 
from matplotlib.font_manager import FontProperties
from matplotlib.colors import LinearSegmentedColormap

load_dotenv()



conn_string = os.getenv('POSTGRES_CONN_STRING')
engine = create_engine(conn_string)
conn = engine.connect()
client = slack.WebClient(token=os.getenv('SLACK_ABEL_TOKEN'))



def insert():
    current_date = datetime.now().strftime("%Y-%m-%d-%H-%M")
    # delta columns are the % difference compared to last week or month quote date
    query = """ 
                SELECT 
                 iso_zone
                ,  y1_week_delta
                , y1_month_delta
                , y2_week_delta
                , y2_month_delta
                FROM _market_.v_marketwatch_futures_time_deltas
                ORDER BY iso_zone ASC
                
            """

    df = pd.read_sql(query, conn)

    df.iloc[:, 1:] *= 100
    df.iloc[:, 1:] = df.iloc[:, 1:].round(1)
    df.iloc[:, 1:] = df.iloc[:, 1:].astype(float)

    current_year = datetime.now().year
    year_1 = str(current_year + 1)[-2:]
    year_2 = str(current_year + 2)[-2:]

    # creates columns for the dataframe based on the query
    col = list(df.columns)
    col[1] = f'Cal \'{year_1} Weekly'
    col[2] = f'Cal \'{year_1} Monthly'
    col[3] = f'Cal \'{year_2} Weekly'
    col[4] = f'Cal \'{year_2} Monthly'
    df.columns = col

    # separates the iso_zone table column into the market and hub for organizational hierarchy
    df[['Market', 'Hub']] = df['iso_zone'].str.split('_', n=1, expand=True)
    df.drop(columns=['iso_zone'], inplace=True)
    df = df[['Market', 'Hub', *df.columns[:-2]]]

    
    plt.figure(figsize=(10, 6))
    table = plt.table(cellText=df.values, colLabels=df.columns, loc='center', cellLoc='center')

    prev_market = None
    colormap = plt.cm.RdYlGn
    gamma = 0.5 
    colors = colormap(np.linspace(0, 1, 256)) ** gamma
    custom_cmap = LinearSegmentedColormap.from_list('custom_colormap', colors)


    for j in range(2, len(df.columns)):
        min_val = df.iloc[:, j].min() 
        max_val = df.iloc[:, j].max()

        for i in range(len(df)):
            value = df.iloc[i, j]
            
            norm = plt.Normalize(vmin=min_val, vmax=max_val)
            # generates green to red gradient for cells based on the value spectrum of that column
            color = custom_cmap(norm(value))
            
            
            table._cells[(i + 1, j)].set_facecolor(color)


    for i in range(len(df)): 
        current_market = df.iloc[i, 0] 
        if current_market != prev_market:
            #color = '#B6D0E2'
            border_color = 'black'
            prev_market = current_market
            
        else:
            #color = 'white'
            border_color = '#f0f0f0'
            current_market = ""
            
        table._cells[(i + 1, 0)].get_text().set_text(current_market)

        for j in range(len(df.columns)):
            table._cells[(i + 1, j)].set_edgecolor(border_color)
        



    cells = table._cells
    for cell in table._cells:
        if cell[0] == 0:
            table._cells[cell].set_facecolor('#147ff2')
            table._cells[cell]._text.set_color('white')
            table._cells[cell].set_text_props(fontproperties=FontProperties(weight='bold'))

    for j in range(2, len(df.columns)):
        for i in range(len(df)):
            value = float(df.iloc[i, j])
            value_str = f'{value}%'
            table._cells[(i + 1, j)].get_text().set_text(value_str)

    
    plt.axis('off')
    plt.title(f'Weekly Futures % Increase (updated {current_date})', pad=30)
    
    plt.tight_layout()

    filename = f"ecx_delta_snapshot_{current_date}.png"
    plt.savefig(filename)

    print('before uploading to slack')
    with open(filename, 'rb') as file_content:
        client.files_upload(
                
                # swap the channel names below to insert the chart into a testing channel
                #channels="#test-alerts-channel",
                channels="#marketwatch-alerts",

                file=file_content,
                filename=filename,
                filetype='png'
                            
            )

    plt.close()
    conn.close()

    
default_args = {
    'owner': 'ehua',
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 0,
    'retry_delay': timedelta(minutes=5)
}

with DAG(
    dag_id = 'abel_alert_futures_delta_v11',
    default_args = default_args,
    description = 'Weekly script to send Slack screenshots for deltas w/w or m/m for next 2 futures start years',
    start_date = datetime(2024, 8, 26, 13, 30),
    schedule_interval = '30 13 * * 1',
    catchup=False
) as dag:
    fetch_task = PythonOperator(
        task_id = 'fetch',
        python_callable = insert
    )

fetch_task
