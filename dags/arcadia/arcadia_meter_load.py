from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.hooks.postgres_hook import PostgresHook
from airflow.models import Variable
from datetime import datetime, timedelta
import pandas as pd
import requests
import json
from sqlalchemy import text
import os
import logging
import slack
# from dotenv import load_dotenv
# load_dotenv()

logger = logging.getLogger(__name__)

# ---- Postgres → SQLAlchemy dtypes -----------------------------------------
from decimal import Decimal
from sqlalchemy.dialects.postgresql import (
    JSONB, ARRAY, TEXT, NUMERIC, BOOLEAN,
    TIMESTAMP, DATE
)

PG_TYPES = {
    # ---- Identification & audit -------------
    "id": TEXT,
    "createdAt": TIMESTAMP(timezone=True),
    "createdBy": TEXT,
    "lastModifiedAt": TIMESTAMP(timezone=True),
    "lastModifiedBy": TEXT,

    # ---- Meter + account context ------------
    "account_number": TEXT,
    "account_id": TEXT,
    "correlationIds": ARRAY(TEXT),
    "generalDescriptionAsPrinted": TEXT,
    "site": TEXT,
    "localTimezone": TEXT,

    # ---- Time windows -----------------------
    "earliestIntervalAt": TIMESTAMP(timezone=True),
    "latestIntervalAt": TIMESTAMP(timezone=True),
    "latestIntervalsCheckedAt": TIMESTAMP(timezone=True),
    "latestStatementDate": DATE,
    "nextExpectedPostDate": DATE,

    # ---- Booleans ---------------------------
    "isIntervalsProductActive": BOOLEAN,
    "isIntervalsThirdPartyPortalMeter": BOOLEAN,
    "isLocationRecommendationIgnored": BOOLEAN,
    "isStandalone": BOOLEAN,

    # ---- Numbers & strings ------------------
    "meterNumber": TEXT,
    "normalizedMeterNumber": TEXT,
    "meterConstantMultiplier": NUMERIC,
    "previousMeterNumber": TEXT,
    "previousMeterConstantMultiplier": NUMERIC,
    "pointOfDeliveryNumber": TEXT,
    "normalizedPointOfDeliveryNumber": TEXT,
    "pipeType": TEXT,

    # ---- Status & service -------------------
    "serviceType": TEXT,
    "serviceTypeClassification": TEXT,
    "status": TEXT,
    "statusDetail": TEXT,

    # ---- Current tariff ---------------------
    "currentTariff_provider_country": TEXT,
    "currentTariff_provider_id": TEXT,
    "currentTariff_provider_isIntervalDataSupported": BOOLEAN,
    "currentTariff_provider_isRealTimeCredentialValidationSupported": BOOLEAN,
    "currentTariff_provider_name": TEXT,
    "currentTariff_tariffName": TEXT,

    # ---- Provider summary -------------------
    "provider_country": TEXT,
    "provider_id": TEXT,
    "provider_isIntervalDataSupported": BOOLEAN,
    "provider_isRealTimeCredentialValidationSupported": BOOLEAN,
    "provider_name": TEXT,

    # ---- Custom mapping ---------------------
    "customData_sf_utility_account_id": TEXT,

    # ---- Service address --------------------
    "serviceAddress_addressType": TEXT,
    "serviceAddress_city": TEXT,
    "serviceAddress_country": TEXT,
    "serviceAddress_fullAddress": TEXT,
    "serviceAddress_postalCode": TEXT,
    "serviceAddress_recipient": TEXT,
    "serviceAddress_state": TEXT,
    "serviceAddress_streetLine1": TEXT,
    "serviceAddress_streetLine2": TEXT,
}

# Initialize Slack client using the token from environment variables

# client = slack.WebClient(token=os.getenv('SLACK_TOKEN_AIRFLOW_ALERTS'))
client = slack.WebClient(token=Variable.get('SLACK_TOKEN_AIRFLOW_ALERTS'))

def get_access_token():
    """Get access token from Arcadia API."""
    try:
        client_id = Variable.get("ARC_CLIENT_ID")
        client_secret = Variable.get("ARC_CLIENT_SECRET")
    except:
        # Fallback to environment variables
        # client_id = os.getenv("ARCADIA_CLIENT_ID")
        # client_secret = os.getenv("ARCADIA_CLIENT_SECRET")
        pass
    
    # Add debugging for variables
    logger.info(f"ARCADIA_CLIENT_ID available: {client_id is not None}")
    logger.info(f"ARCADIA_CLIENT_SECRET available: {client_secret is not None}")
    
    url = "https://api.arcadia.com/oauth2/token"
    logger.info(f"Attempting to authenticate with Arcadia API at: {url}")
    
    payload = {
        "grant_type": "client_credentials",
        "client_id": client_id,
        "client_secret": client_secret,
    }
    headers = {
        "accept": "application/json",
        "content-type": "application/x-www-form-urlencoded",
    }
    
    try:
        logger.info("Sending authentication request...")
        resp = requests.post(url, data=payload, headers=headers)
        logger.info(f"Response status code: {resp.status_code}")
        
        # Log detailed error information if available
        if resp.status_code != 200:
            logger.error(f"Authentication failed. Response: {resp.text}")
        
        resp.raise_for_status()
        token = resp.json()["access_token"]
        logger.info("Successfully obtained access token")
        return token
        
    except requests.exceptions.RequestException as e:
        logger.error(f"Request error: {str(e)}")
        logger.error(f"URL attempted: {url}")
        raise
    except KeyError as e:
        logger.error(f"Missing key in response: {str(e)}")
        logger.error(f"Response content: {resp.text}")
        raise

def sanitise_df(df: pd.DataFrame) -> pd.DataFrame:
    """Coerce each column to the dtype expected by the table."""
    df = df.copy()
    df.rename(columns={"account_accountNumber": "account_number"}, inplace=True)
    # ——————————— TIMESTAMP / DATE ————————————
    ts_cols = [
        "createdAt", "lastModifiedAt",
        "earliestIntervalAt", "latestIntervalAt",
        "latestIntervalsCheckedAt"
    ]
    date_cols = ["latestStatementDate", "nextExpectedPostDate"]

    df[ts_cols]   = df[ts_cols].apply(
        pd.to_datetime, errors="coerce", utc=True
    )
    df[date_cols] = df[date_cols].apply(
        pd.to_datetime, errors="coerce"
    ).apply(lambda s: s.dt.date)

    # ——————————— TEXT (object → str) ————————
    df["customData_sf_utility_account_id"] = df["customData_sf_utility_account_id"].replace('null', None)

    df["correlationIds"] = df["correlationIds"].apply(
        lambda x: x if isinstance(x, list) else (
            json.loads(x) if isinstance(x, str) else None
        )
    )

    # ——————————— NUMERIC --------------------------
    numeric_cols = ["meterConstantMultiplier",
                    "previousMeterConstantMultiplier"]
    for c in numeric_cols:
        df[c] = (
            df[c]
            .apply(lambda v: Decimal(str(v)) if pd.notnull(v) else None)
        )

    # ——————————— BOOLEAN (object → bool) ——————
    bool_obj_cols = [
        "currentTariff_provider_isIntervalDataSupported",
        "currentTariff_provider_isRealTimeCredentialValidationSupported",
    ]
    for c in bool_obj_cols:
        df[c] = df[c].astype("boolean")


    # ——————————— Drop columns the table doesn’t have
    expected = PG_TYPES.keys() | {"time_inserted"}  # keep system col if present
    df = df[[c for c in df.columns if c in expected]]

    return df

def normalize_account_number(val):
    """Normalize account numbers by removing separators and leading zeros."""
    if pd.isnull(val):
        return val
    return str(val).replace('-', '').replace('_', '').replace(' ', '').lstrip('0')

def fetch_new_meters(**context):
    """Step 1: Fetch new Arcadia meters since last update."""
 
    # raise Exception("Test Slack Alert") 
    try:
        logger.info("Starting to fetch new Arcadia meters")
        # Database connection using Airflow's PostgresHook
        pg_hook = PostgresHook(postgres_conn_id='postgres_prod')
        engine = pg_hook.get_sqlalchemy_engine()
        
        # Get the latest created date from the database
        with engine.connect() as conn:
            logger.info("Querying for latest meter creation timestamp")
            result = conn.execute(text("SELECT max(\"createdAt\") FROM arcadia.meter"))
            max_created_at = result.fetchone()[0]
        
        # Format date for API
        if max_created_at:
            latest_created_at_str = max_created_at.strftime('%Y-%m-%dT%H:%M:%SZ')
            logger.info(f"Fetching meters created after {latest_created_at_str}")
        else:
            latest_created_at_str = "2000-01-01T00:00:00Z"
            logger.info("No existing meters found, fetching all meters")
        
        # Get Arcadia API token
        logger.info("Requesting Arcadia API access token")
        token = get_access_token()
        
        # Fetch new meters
        all_meters = []
        page = 0
        page_size = 200
        total_api_calls = 0
        
        logger.info(f"Beginning pagination with page size {page_size}")
        while True:
            total_api_calls += 1
            url = "https://api.arcadia.com/plug/meters"
            headers = {
                "Authorization": f"Bearer {token}",
                "Arcadia-Version": "2024-02-21",
                "Accept": "application/json"
            }
            
            params = {
                "search": f"createdAt>{latest_created_at_str}",
                "page": page,
                "size": page_size
            }
            
            logger.info(f"Requesting page {page} from Arcadia API with params: {params}")
            resp = requests.get(url, headers=headers, params=params, timeout=30)
            
            if resp.status_code != 200:
                logger.error(f"API error: Status {resp.status_code}, Response: {resp.text}")
                resp.raise_for_status()
                
            data = resp.json()
            meters = data.get("meters", [])
            
            if not meters:
                logger.info("No more meters found in API response")
                break
                
            all_meters.extend(meters)
            logger.info(f"Fetched {len(meters)} meters from page {page}")
            
            if "page" in data:
                logger.info(f"Pagination info: current page {data['page']['number']}, total pages {data['page']['totalPages']}")
                
            if page >= data["page"]["totalPages"] - 1:
                logger.info("Reached last page of results")
                break
                
            page += 1
        
        # If no new meters, log and return empty list
        if not all_meters:
            logger.info("No new meters found in API")
            return []
        
        # Process meters and return
        logger.info(f"Found {len(all_meters)} new meters across {total_api_calls} API calls")
        logger.info(f"Sample meter IDs: {[m['id'] for m in all_meters[:3]]}...")
        return all_meters
        
    except Exception as e:
        logger.error(f"Error fetching Arcadia meters: {str(e)}", exc_info=True)
        raise

def load_meters_to_db(postgres_conn_id='postgres_prod', **context):
    """Step 2: Load fetched meters into database."""
    try:
        logger.info(f"Starting to load meters to {postgres_conn_id}")
        meters = context['ti'].xcom_pull(task_ids='fetch_new_meters')
        logger.info(f"Retrieved {len(meters)} meters from XCom")
        
        if not meters:
            logger.warning("No meters found to load, returning empty list")
            return []
        
        # Convert to DataFrame and sanitize
        logger.info("Converting meters to DataFrame")
        df = pd.json_normalize(meters, sep="_")
        logger.info(f"Created DataFrame with {len(df)} rows and {len(df.columns)} columns")
        
        # Log DataFrame schema and sample data for debugging
        logger.info(f"DataFrame columns: {df.columns.tolist()}")
        if not df.empty:
            logger.info(f"Sample data types: {df.dtypes.head().to_dict()}")
    
        # Expand the 'accounts' column into separate rows
        logger.info("Expanding accounts column")
        df_accounts_expanded = df.explode('accounts').reset_index(drop=True)
        logger.info(f"Expanded DataFrame now has {len(df_accounts_expanded)} rows")

        # Convert the dict in 'accounts' to separate columns
        logger.info("Normalizing accounts column")
        accounts_df = pd.json_normalize(df_accounts_expanded['accounts'])
        accounts_df.columns = [f"account_{col}" for col in accounts_df.columns]
        df_accounts_combined = df_accounts_expanded.drop(columns=['accounts']).join(accounts_df)
        logger.info(f"Combined DataFrame has {len(df_accounts_combined)} rows")

        # Connect to database
        logger.info(f"Connecting to {postgres_conn_id} database")
        pg_hook = PostgresHook(postgres_conn_id=postgres_conn_id)
        engine = pg_hook.get_sqlalchemy_engine()
        
        # Query utility accounts
        logger.info("Querying utility accounts from database")
        query = 'SELECT * FROM public."Utility_Account__c"'
        with engine.connect() as conn:
            result = conn.execute(text(query))
            df_utility_account = pd.DataFrame(result.fetchall(), columns=result.keys())
        logger.info(f"Retrieved {len(df_utility_account)} utility accounts")

        # Normalize account numbers for matching
        logger.info("Normalizing account numbers for matching")
        df_accounts_combined['account_accountNumber'] = (
            df_accounts_combined['account_accountNumber'].apply(normalize_account_number)
        )
        df_utility_account['Name'] = (
            df_utility_account['Name'].apply(normalize_account_number)
        )

        # Join with utility accounts by account number
        logger.info("Joining meters with utility accounts by account number")
        df_combined_utility_account = (
            df_accounts_combined
            .merge(df_utility_account[['Name','Id']],
                    left_on='account_accountNumber',
                    right_on='Name',
                    how='left')
        )
        logger.info(f"Account number matches: {df_combined_utility_account['Id'].notna().sum()}/{len(df_combined_utility_account)}")

        # Also match by POD number if available
        logger.info("Joining meters with utility accounts by POD number")
        df_accounts_combined['pointOfDeliveryNumber'] = (
            df_accounts_combined['pointOfDeliveryNumber'].apply(normalize_account_number)
        )
        df_combined_podid = (
            df_accounts_combined
            .merge(df_utility_account[['Name','Id']],
                    left_on='pointOfDeliveryNumber',
                    right_on='Name',
                    how='left')
        )
        logger.info(f"POD number matches: {df_combined_podid['Id'].notna().sum()}/{len(df_combined_podid)}")

        # Concatenate the two DataFrames
        df_concat = pd.concat([df_combined_utility_account, df_combined_podid], ignore_index=True)

        # Drop duplicates based on Id and account_number
        logger.info("Dropping duplicates based on Id and account_number")
        df_concat_dedupe = df_concat.drop_duplicates(subset=['Id', 'id','account_id','account_accountNumber'], keep='first')
        
        df_concat_dedupe = df_concat_dedupe.copy()  

        # Delete column from Arcadia API that is not in the database
        df_concat_dedupe.drop(
            columns=['customData_sf_utility_account_id'],
            inplace=True
            )
        
        # Rename column to match database schema
        df_concat_dedupe.rename(
                columns={'Id': 'customData_sf_utility_account_id'},
                inplace=True
            )

        # Sanitize dataframe for database
        logger.info("Sanitizing DataFrame for database loading")
        df_clean = sanitise_df(df_concat_dedupe)
        logger.info(f"Sanitized DataFrame has {len(df_clean)} rows and {len(df_clean.columns)} columns")
    
        
        # Load to database
        logger.info(f"Loading {len(df_clean)} meters to database using {postgres_conn_id}")
        df_clean.to_sql("meter", engine, schema="arcadia", if_exists="append", index=False,dtype=PG_TYPES, method="multi")
        logger.info(f"Successfully loaded meters to {postgres_conn_id}")
        
        # Return meter IDs for next task
        meter_ids = df_clean["id"].tolist()
        logger.info(f"Returning {len(meter_ids)} meter IDs for downstream tasks")
        if meter_ids:
            logger.info(f"Sample IDs: {meter_ids[:3]}...")
        return meter_ids
        
    except Exception as e:
        logger.error(f"Error loading meters to {postgres_conn_id}: {str(e)}", exc_info=True)
        raise

def check_meters(**context):
    """Check if meters were found and decide whether to continue the DAG."""
    logger.info("Checking if meters were found")
    meters = context['ti'].xcom_pull(task_ids='fetch_new_meters')
    
    if not meters:
        logger.info("No meters found in XCom, skipping remaining tasks")
        return False
    
    has_meters = len(meters) > 0
    logger.info(f"Found {len(meters)} meters, continuing DAG: {has_meters}")
    
    if not has_meters:
        logger.info("No new meters found, skipping remaining tasks")
    return has_meters

def slack_alert(context):
    """
    Send a Slack alert when the DAG fails.
    """
    dag_id = context.get('dag').dag_id
    task_id = context.get('task_instance').task_id
    execution_date = context.get('execution_date')
    exception = context.get('exception')
    log_url = context.get('task_instance').log_url

    # Compose the Slack message
    thread_title = (
        f":red_circle: DAG *{dag_id}* failed on task *{task_id}* at {execution_date}.\n"
        f"Error: `{exception}`\n"
        f"<{log_url}|View logs>"
    )

    # Send the message to the #tech-alerts channel
    client.chat_postMessage(
        channel='#tech-alerts',
        # channel='#test-tech-alerts',
        text=thread_title
    )

# Define DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
    'on_failure_callback': slack_alert,  
}

with DAG(
    'arcadia_meter_update',
    default_args=default_args,
    description='Update Arcadia meters nightly',
    schedule_interval='0 6 * * 1-5',  # Run at 6 AM UTC, Monday-Friday only
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=["arcadia", "meter","portal"],
) as dag:
    
    # Task 1: Fetch new meters
    fetch_meters_task = PythonOperator(
        task_id='fetch_new_meters',
        python_callable=fetch_new_meters,
        provide_context=True,
        on_success_callback=lambda context: logger.info(
            f"fetch_new_meters completed successfully, found {len(context['ti'].xcom_pull(task_ids='fetch_new_meters') or [])} meters"
        ),
    )
    
    # Check if meters were found and branch the DAG
    check_meters_task = ShortCircuitOperator(
        task_id='check_meters',
        python_callable=check_meters,
        provide_context=True,
        on_success_callback=lambda context: logger.info(
            f"check_meters evaluated to: {context['ti'].xcom_pull(task_ids='check_meters')}"
        ),
    )
    
    # Task 2: Load meters to production database
    load_meters_task = PythonOperator(
        task_id='load_meters_to_prod',
        python_callable=load_meters_to_db,
        provide_context=True,
        op_kwargs={'postgres_conn_id': 'postgres_prod'},
        on_success_callback=lambda context: logger.info(
            f"load_meters_to_prod completed, processed {len(context['ti'].xcom_pull(task_ids='load_meters_to_prod') or [])} meters"
        ),
    )
    
    # Task 2b: Load meters to staging database
    load_meters_staging_task = PythonOperator(
        task_id='load_meters_to_staging',
        python_callable=load_meters_to_db,
        provide_context=True,
        op_kwargs={'postgres_conn_id': 'postgres_staging'},
        on_success_callback=lambda context: logger.info(
            f"load_meters_to_staging completed, processed {len(context['ti'].xcom_pull(task_ids='load_meters_to_staging') or [])} meters"
        ),
    )
    
    # Set task dependencies
    fetch_meters_task >> check_meters_task >> [load_meters_task, load_meters_staging_task]
    # load_meters_task
    # load_meters_staging_task
