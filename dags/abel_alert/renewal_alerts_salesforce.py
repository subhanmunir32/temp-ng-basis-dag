#!/usr/bin/env python
# coding: utf-
# # Alerting Project

# ## Make an engine and load environment variables

# In[17]:
# # Alerting Project

# ## Make an engine and load environment variables

# In[17]:

"""
Renewal Alerts - Salesforce Integration DAG

This Airflow DAG identifies energy procurement opportunities that warrant renewal alerts based on significant
deviations between current and historical market prices for Gas and Electric commodities. Qualified opportunities
are logged and tickets are automatically created in Salesforce.

Workflow Summary:
1. Establish a connection to a PostgreSQL database.
2. Fetch open procurement opportunities that haven't been alerted.
3. Retrieve and calculate commodity pricing trends.
4. Filter opportunities based on user-defined delta thresholds.
5. Create and log Salesforce tickets for alert-triggering opportunities.
6. Log processed opportunities to prevent re-processing.

Salesforce Record Types and Ticket Fields:
- RecordTypeId: "012Rd000002KXDBIA4" (Renewal Alert)
- Fields include: Subject, Description, Status, OwnerId, Analyst, Company

Schedule:
- Runs every weekday (Mon–Fri) at 6:00 PM CST (23:00 UTC)

Tags:
- alerting, renewals, tech

Author: Subhan
Last Updated: 2025-03-24
"""


import pandas as pd
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine
from dotenv import load_dotenv
import logging
from typing import Optional
from sqlalchemy import text
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from simple_salesforce import Salesforce
import os
from airflow.decorators import dag, task
from airflow.utils.dates import days_ago
from datetime import datetime
from dotenv import load_dotenv

# Setup logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

# Load environment variables
load_dotenv()


def get_engine() -> Optional[Engine]:
    """
    Creates and returns a SQLAlchemy engine using the POSTGRES_CONN_STRING from environment variables.

    Returns:
        Optional[Engine]: A SQLAlchemy Engine instance if successful, otherwise None.
    """
    try:
        conn_string = os.getenv('POSTGRES_CONN_STRING')
        if not conn_string:
            raise ValueError("POSTGRES_CONN_STRING not found in environment variables.")
        engine = create_engine(conn_string)
        logger.info("Database engine created successfully.")
        return engine
    except Exception as e:
        logger.error(f"Error creating database engine: {e}")
        return None



def fetch_alerting_opportunities(engine: Engine) -> pd.DataFrame:
    try:
        query = """ 
WITH opportunity_cw_filtered AS (
    SELECT
        "Opportunity"."Id",
        COALESCE(CASE
            WHEN "futures_delta_alert__c" IS NOT NULL THEN "futures_delta_alert__c"
        END, 10) AS futures_delta_alert,
        "Opportunity"."Name" AS opportunity_name,
		"Opportunity"."kWhe__c",
        "Opportunity"."Commodity__c",
        "Opportunity"."Start_Date__c",
        ac."CS_Account_Manager__c" as user_id,
        "Opportunity"."AccountId" as company_id,

		-- Assign 'NYMEX' to Gas opportunities, otherwise retain the existing utility
	    CASE
	        WHEN "Commodity__c" = 'Gas' THEN 'NYMEX' -- Modify the utility__c so that we use NYMEX for Gas opportunities
	        ELSE "Utility__c"
	    END AS "Utility__c"
    FROM "Opportunity"
    LEFT JOIN "Account" ac ON "Opportunity"."AccountId"::text = ac."Id"::text
	-- Only pull relevant opportunities, current renewals, inside sales, gas and electric and check if its been alerted yet
    WHERE "StageName" NOT IN ('Closed Won', 'Closed Lost', 'dropped')
		AND "Opportunity"."RecordTypeId" = '0121H0000019ox8QAA' -- Procurement opportunities only
        AND  "Start_Date__c" > CURRENT_DATE
        AND "Opportunity"."Renewal__c" = TRUE
        -- AND "New_Contract_End_Date__c" > CURRENT_DATE
        AND "Agent_1_is_Inside_Sales__c" = TRUE
        AND "Commodity__c" IN ('Gas', 'Electric')
        AND "Opportunity"."Id" NOT IN (select "id" from log.marketwatch_futures)
        AND "Opportunity"."IsDeleted" = FALSE
        --and ac."CS_Account_Manager__c" is not null
),
-- Fetch relevant market prices for Gas and Electric
all_gas_elec_prices AS (
    SELECT *
    FROM (
        /* Electric prices from fixed_prices_atc */
        SELECT
            uk.salesforce_id       AS utility_sf_id,
            f.quote_date           AS quote_date,
            f.start_month          AS contract_month,
            f.price                AS price,
            'electric'::text       AS commodity
        FROM fixed_prices_atc f
        LEFT JOIN iso_zone_mapping i ON f.id = i.id
        LEFT JOIN utility_to_iso_mapping uim ON f.id = uim.iso_zone_id
        LEFT JOIN utility_key_id uk ON uim.utility_id = uk.utility_id

        UNION ALL

        /* Gas prices from options_prices */
        SELECT
            'NYMEX'::character varying AS utility_sf_id,
            options_prices.quote_date,
            options_prices.start_month AS contract_month,
            options_prices.price,
            'gas'::text AS commodity
        FROM options_prices
    ) AS union_futures
    WHERE quote_date > CURRENT_DATE - INTERVAL '25 months'
    AND utility_sf_id IN (
    SELECT distinct("Utility__c") FROM opportunity_cw_filtered)
    AND contract_month < (SELECT max("Start_Date__c") + INTERVAL '2 years' FROM opportunity_cw_filtered)
),
-- Retrieve the most recent quote dates for Gas and Electric
max_quote_dates AS (
    SELECT
        (SELECT MAX(quote_date) FROM options_prices) AS max_gas_quote_date,
        (SELECT MAX(quote_date) FROM public.fixed_prices_atc) AS max_electric_quote_date
),
-- Compute price trends for each opportunity
price_calculations AS (
    SELECT
        op.*,
        -- Determine the latest available price for the commodity
        AVG(CASE
            WHEN op."Commodity__c" = 'Electric'
                AND prices.quote_date = max_quote_dates.max_electric_quote_date
                AND prices.contract_month >= op."Start_Date__c"
                AND prices.contract_month < op."Start_Date__c" + INTERVAL '24 months'
                THEN prices.price
            WHEN op."Commodity__c" = 'Gas'
                AND prices.quote_date = max_quote_dates.max_gas_quote_date
                AND prices.contract_month >= op."Start_Date__c"
                AND prices.contract_month < op."Start_Date__c" + INTERVAL '24 months'
                THEN prices.price
        END) AS latest_price,

        -- Two year trailing average based on commodity type, with contract month filter
        AVG(CASE
            WHEN op."Commodity__c" = 'Electric'
                AND prices.quote_date BETWEEN (max_quote_dates.max_electric_quote_date - INTERVAL '2 years') AND max_quote_dates.max_electric_quote_date
                AND prices.contract_month >= op."Start_Date__c"
                AND prices.contract_month < op."Start_Date__c" + INTERVAL '24 months'
                THEN prices.price
            WHEN op."Commodity__c" = 'Gas'
                AND prices.quote_date BETWEEN (max_quote_dates.max_gas_quote_date - INTERVAL '2 years') AND max_quote_dates.max_gas_quote_date
                AND prices.contract_month >= op."Start_Date__c"
                AND prices.contract_month < op."Start_Date__c" + INTERVAL '24 months'
                THEN prices.price
        END) AS two_year_trailing_avg
    FROM opportunity_cw_filtered op
    CROSS JOIN max_quote_dates
    JOIN all_gas_elec_prices prices ON op."Utility__c" = prices."utility_sf_id"
    GROUP BY
        op."Id",
        op."futures_delta_alert",
        op."opportunity_name",
        op."Commodity__c",
        op.user_id,
        op.company_id,
        op."Start_Date__c",
        op."Utility__c",
		op."kWhe__c"
)
-- Calculate percentage changes in pricing trends
SELECT
    pc.*,
    (pc.latest_price - pc.two_year_trailing_avg) / (pc.two_year_trailing_avg) AS perc_change_from_2_year_avg
FROM price_calculations pc
where pc.two_year_trailing_avg is not null
        """
        with engine.connect() as conn:
            result = conn.execute(text(query))
            rows = result.fetchall()
            columns = result.keys()
            df = pd.DataFrame(rows, columns=columns)

        logger.info(f"Fetched {len(df)} rows.")
        return df

    except Exception as e:
        import traceback
        logger.error(f"Error fetching data: {e}")
        traceback.print_exc()
        return pd.DataFrame()




def get_attributes(df):
    
    required_cols = ['perc_change_from_2_year_avg', 'futures_delta_alert', 'two_year_trailing_avg']
    if not all(col in df.columns for col in required_cols):
        raise Exception("Missing required columns in input DataFrame.")

    # Not using opportunites with no CS Rep
    df = df[df['user_id'].notna()]

    # Convert gas ops to therms
    df.loc[df['Commodity__c'] == 'Gas', 'kWhe__c'] = df.loc[df['Commodity__c'] == 'Gas', 'kWhe__c'] / 10    
    
    # Converting the perc 
    df['perc_change_from_2_year_avg'] *= 100

    # only taking neccesary opportunities 
    df = df[
        (df['perc_change_from_2_year_avg'] <= -df['futures_delta_alert']) &
        (df['two_year_trailing_avg'].notnull())
    ]

    if df.empty:
        raise Exception("No opportunities met alert criteria after filtering.")

    # Format dates and strings for Salesforce
    df['Start_Date__c'] = pd.to_datetime(df['Start_Date__c'], errors='coerce')
    df['renewal_start_str'] = df['Start_Date__c'].dt.strftime('%Y-%m-%d')


    # Step 6: Round percentage column
    df['perc_change_from_2_year_avg'] = df['perc_change_from_2_year_avg'].round(1)

    return df


def create_salesforce_ticket(sf: Salesforce, df: pd.DataFrame, batch_size: int = 200) -> None:
    """
    Sends Salesforce tickets in batches using the Bulk API.
    Args:
        sf (Salesforce): Authenticated Salesforce connection
        df (pd.DataFrame): DataFrame containing alert-triggering opportunities
        batch_size (int): Number of records to process per batch
    """
    if df.empty:
        logger.info("No opportunities to process.")
        return
    def format_description(row):
     if row['Commodity__c'] == 'Electric':
        return (
            f"Usage: {int(row['kWhe__c']):,} kWh<br>"
            f"Renewal Start Date: {row['Start_Date__c'].strftime('%Y-%m-%d')}<br>"
            f" Term Length: 24 months<br>"
            f"Threshold: {round(row['futures_delta_alert'], 1)}%<br>"
            f"Comparison: {round(row['perc_change_from_2_year_avg'], 1)}% from 2-yr hist avg.<br>"
        )
     else:
         return (
            f"Usage: {int(row['kWhe__c']):,} therms<br>"
            f"Renewal Start Date: {row['Start_Date__c'].strftime('%Y-%m-%d')}<br>"
            f"Term Length: 24 months<br>"
            f"Threshold: {round(row['futures_delta_alert'], 1)}%<br>"
            f"Comparison: {round(row['perc_change_from_2_year_avg'], 1)}% from 2-yr hist avg.<br>"
        )

    df['Description__c'] = df.apply(format_description, axis=1)
    # Build ticket records in one go
    ticket_records = df.apply(lambda row: {
        "Subject__c": "Renewal Alert - 2Y AVG",
        "Description__c": row['Description__c'],
        "Status__c": "Open",
        "OwnerId": row['user_id'],
        "Analyst__c": row['user_id'],
        "RecordTypeId": "012Rd000002KXDBIA4", # live 
        # "RecordTypeId": "012Rt000004nSyXIAU",
        "Ticket_Type__c": "Renewal Alert",
        "Company__c": row['company_id']
    }, axis=1).tolist()
    opportunity_ids = df['Id'].tolist()
    # Process in batches
    for i in range(0, len(ticket_records), batch_size):
        batch_tickets = ticket_records[i:i+batch_size]
        batch_opps = opportunity_ids[i:i+batch_size]
        try:
            responses = sf.bulk.Ticket__c.insert(batch_tickets)
            logger.info(responses)
            logger.info(f"Batch {i//batch_size + 1}: {len(responses)} tickets created.")
            opp_ticket_links = [
                {
                    "Ticket__c": resp["id"],
                    "Opportunity__c": opp_id
                }
                for resp, opp_id in zip(responses, batch_opps)
                if resp.get("success")
            ]
            for link in opp_ticket_links:
                logger.info(f"Linked Opportunity {link['Opportunity__c']} to Ticket {link['Ticket__c']}")
            if opp_ticket_links:
                opp_response = sf.bulk.Opportunity_Ticket__c.insert(opp_ticket_links) 
                logger.info(opp_response)
                success_count = 0
                for item in opp_response:
                    if item.get('success') == True:
                        success_count += 1
                logger.info(f"Batch {i//batch_size + 1}: Linked {(success_count)} opportunity-ticket pairs. Expected {len(opp_ticket_links)} ")
                # Count the successful responses in the dictionary success: True
        except Exception as e:
            logger.error(f"Error in batch {i//batch_size + 1}: {str(e)}")
            
    
def mark_opportunities_as_logged(df: pd.DataFrame):
    engine = get_engine()
    if engine is None:
        raise Exception("Could not connect to the database.")

    try:
        ids_to_insert = df['Id'].unique().tolist()
        logger.info(f"Inserting {len(ids_to_insert)} triggered opportunity IDs into log.marketwatch_futures")

        with engine.begin() as conn:
            insert_query = text("""
                INSERT INTO log.marketwatch_futures (id)
                    SELECT id
                    FROM unnest(:ids) AS id
                    WHERE id NOT IN (
                       SELECT id FROM log.marketwatch_futures
    )
""")
            conn.execute(insert_query, {"ids": ids_to_insert})

        logger.info("Successfully inserted triggered opportunities into log.marketwatch_futures.")

    except Exception as e:
        logger.error(f"Error inserting into log.marketwatch_futures: {e}")
        raise

# Helper functions: get_engine(), fetch_alerting_opportunities(), get_attributes(), send_salesforce_alert_api()
default_args = {
    "owner": "subhan",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

@dag(
    dag_id="alerts_renewal_salesforce",
    default_args=default_args,
    start_date=datetime(2025, 3, 24, 17, 10),
    schedule_interval='0 23 * * 1-5',  # every weekday Mon-Fri at 6:00 PM CST
    catchup=False,
    tags=["alerting", "renewals", "tech"],
)

def alert_pipeline():

    @task()
    def fetch_opportunities() -> pd.DataFrame:
        engine = get_engine()
        df = fetch_alerting_opportunities(engine)
        if df.empty:
            raise Exception("No opportunities triggered alerts.")
        return df

    @task()
    def process_opportunities(df: pd.DataFrame) -> pd.DataFrame:
        return get_attributes(df)

    @task()
    def send_salesforce_alerts(df: pd.DataFrame):
        sf = Salesforce(
            username=os.getenv("SALESFORCE_USERNAME"),
            password=os.getenv("SALESFORCE_PASSWORD"),
            security_token=os.getenv("SALESFORCE_SECURITY_TOKEN")
            # domain="test"
        )
        create_salesforce_ticket(sf, df)
        
    @task()
    def mark_logged(df: pd.DataFrame):
        mark_opportunities_as_logged(df)
        

    # Define task instances
    fetch = fetch_opportunities()
    process = process_opportunities(fetch)
    send = send_salesforce_alerts(process)
    log = mark_logged(process)

    # Set dependencies 
    fetch >> process >> send >> log

dag = alert_pipeline()