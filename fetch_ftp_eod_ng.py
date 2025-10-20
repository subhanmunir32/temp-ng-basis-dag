# ============================================================
# Getting Imports
# ============================================================
import os, re, logging, boto3, pendulum
from io import StringIO
from pathlib import Path
from datetime import timedelta
from ftplib import FTP
from botocore.exceptions import ClientError
import io  
from psycopg2.extras import execute_values
from sqlalchemy import text

import pandas as pd
from sqlalchemy import create_engine
from psycopg2.extras import execute_values

from airflow import DAG
from airflow.operators.python import PythonOperator
from dotenv import load_dotenv

import re, pandas as pd
from pathlib import Path

logger = logging.getLogger(__name__)
CHI = pendulum.timezone("America/Chicago")

# We are loading environment vsariables from local env.txt file
# ============================================================
ENV_PATH = os.path.join(os.path.dirname(__file__), "env.txt")
load_dotenv(dotenv_path=ENV_PATH)

FTP_HOST = os.getenv("OTC_FTP_SERVER_ADDRESS")
FTP_USER = os.getenv("OTC_FTP_USERNAME")
FTP_PASS = os.getenv("OTC_FTP_PASSWORD")
FTP_PORT = int(os.getenv("OTC_FTP_PORT", "21"))

DO_ENDPOINT_URL = os.getenv("DO_ENDPOINT_URL")
DO_REGION_NAME  = os.getenv("DO_REGION_NAME")
DO_ACCESS_KEY   = os.getenv("DO_ACCESS_KEY")
DO_SECRET       = os.getenv("DO_SECRET")
DO_BUCKET       = os.getenv("DO_BUCKET_QUEUE")

POSTGRES_HOST = os.getenv("POSTGRES_HOST")
POSTGRES_PORT = os.getenv("POSTGRES_PORT")
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASS = os.getenv("POSTGRES_PASSWORD")
POSTGRES_DB   = os.getenv("POSTGRES_DBNAME")

PG_CONN_STR = (
    f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASS}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

## Didnt want to repeat this code so made it a function
def _s3_client():
    return boto3.client(
    "s3",
    region_name=DO_REGION_NAME,
    endpoint_url=DO_ENDPOINT_URL,
    aws_access_key_id=DO_ACCESS_KEY,
    aws_secret_access_key=DO_SECRET,
)

# ============================================================
# 1) Search S3 first, skip FTP if already in S3
# ============================================================
def get_or_fetch_file(
    save_dir: str = "/opt/airflow/dags/data",
    s3_prefix: str = None,                   # I've kept the function reusable for other prices as well 
    file_pattern: str = "EOD_NG_{ymd}_1430.xlsx",  # pattern using year, month, and date 
    **context,
) -> str:
    """
    - So first we want to check s3 bucket, if we have fie in their then pull that 
    - Otherwise we will fetch from ftp server and upload to s3 bucket for future use.
    """
    #if not s3_prefix:
     #   raise ValueError("s3_prefix is required (e.g., 'ng_basis').")

    local_dt = context["logical_date"].in_timezone(CHI) # logical_date is similar to {{ ds }} to get prvious dates to run and we are formatting it to Chicago timezone
    ymd = local_dt.strftime("%Y%m%d")
    filename = file_pattern.format(ymd=ymd)
    year, month = ymd[:4], ymd[4:6] # we are using this to create folder structure in s3 bucket
    s3_key = f"{s3_prefix}/raw/{year}/{month}/{filename}"

    # We have s3 client setup function above so we will use that here
    s3 = _s3_client()
    bucket = DO_BUCKET

    # We will check if object exists in S3 using HEAD instead of downloading to disk
    try:
        s3.head_object(Bucket=bucket, Key=s3_key)
        logger.info(f"[fetch] S3 hit → s3://{bucket}/{s3_key}")
        return s3_key  # return S3 key
    except ClientError:
        logger.info(f"[fetch] Not in S3 → will try FTP: s3://{bucket}/{s3_key}")

    # we stream from FTP into memory (no local file) and then upload to S3
    
    bio = io.BytesIO()  # we are using BytesIO for binary files like excel

    with FTP() as ftp:
        ftp.connect(FTP_HOST, FTP_PORT, timeout=30)
        ftp.login(FTP_USER, FTP_PASS)
        ftp.voidcmd("TYPE I")  # set binary mode
        ftp.retrbinary(f"RETR {filename}", bio.write)
        logger.info(f"[fetch] FTP downloaded in-memory → {filename}")

    bio.seek(0)
    s3.upload_fileobj(bio, bucket, s3_key)  # we upload directly from memory to S3
    logger.info(f"[fetch] Uploaded to S3 → s3://{bucket}/{s3_key}")

    return s3_key  # we return the S3 key for downstream tasks and not local path


# ============================================================
# Tranformation of File 
# ============================================================
def transform_to_csv(**context):
    """
    Read the file, transform it and pushes it to the next task
    """
    
    # We are pulling the S3 key from xcom
    ti = context["ti"]
    raw_s3_key = ti.xcom_pull(task_ids="fetch_from_ftp")  # receive S3 key rather than local path
    if not raw_s3_key:
        raise RuntimeError("No raw S3 key from fetch task.")  

    # Here we read raw Excel bytes directly from S3
    s3 = _s3_client()
    obj = s3.get_object(Bucket=DO_BUCKET, Key=raw_s3_key)
    raw_bytes = obj["Body"].read()

    # --- Extracting quote_date from filename ---
    filename_only = os.path.basename(raw_s3_key)  # getting only filename from the full s3 key path
    m = re.search(r"EOD_NG_(\d{8})_", filename_only) # extracting date part from filename
    if not m:
        raise ValueError(f"Cannot parse date from filename: {raw_s3_key}")
    ymd = m.group(1)
    quote_date = f"{ymd[:4]}-{ymd[4:6]}-{ymd[6:8]}" # formatting to YYYY-MM-DD

    # --- We read and anchor on 'MMBTU' ---
    raw = pd.read_excel(io.BytesIO(raw_bytes), sheet_name="Fixed Prices - Mid", header=None)  # Uses BytesIO for reading excel from bytes
    mmbtu_rows = raw.index[ # Scan for the row which contains MMBTU
        raw.apply(lambda r: r.astype(str).str.contains("MMBTU", case=False, na=False).any(), axis=1)
    ]
    if len(mmbtu_rows) == 0:
        raise ValueError("MMBTU anchor row not found.")
    mmbtu_row = int(mmbtu_rows[0])

    # --- build headers from 4-row block and get column names ---
    headers = [
        " ".join([x for x in col if x]).strip()
        for col in zip(*raw.iloc[mmbtu_row-2:mmbtu_row+2].fillna("").astype(str).values) # [('NYMEX', 'Mid'), ('Houston', 'Mid'), ('Chicago', 'Mid')] is used by zip(*) and then join them together to make single header like NYMEX Mid, Houston Mid

    ]
    df = raw.iloc[mmbtu_row+2:].reset_index(drop=True)
    df.columns = headers # setting up the headers we created above

    # Just check for duplicate headers
    try:
        import logging
        dups = pd.Series(df.columns).duplicated(keep=False)
        if dups.any():
            logging.getLogger(__name__).info(
                f"[transform] Duplicate headers detected: {pd.Series(df.columns)[dups].tolist()}"
            )
    except Exception:
        pass

    # detect contract-month and conver it into %Y-%m-01 format 
    best_hits, date_idx = -1, 0
    for j in range(df.shape[1]): # scanning each column to find the one with most date hits
        ser = pd.to_datetime(df.iloc[:, j], errors="coerce") # convert to datetime
        hits = ser.notna().sum() # count how many look like dates 
        if hits > best_hits: # Keep the one with most hits
            best_hits, date_idx = hits, j
    if best_hits <= 0:
        raise ValueError("Could not detect contract month column.")
    contract_months = pd.to_datetime(df.iloc[:, date_idx], errors="coerce").dt.strftime("%Y-%m-01") # we are converting to first of month format YYYY-MM-01

    # --- collect Mid columns by INDEX ---
    out_rows = []
    for j, col_name in enumerate(df.columns): # scanning each column to find the ones with 'Mid' in the header
        cstr = str(col_name) 
        if "Mid" in cstr and "$" not in cstr and "NYMEX" not in cstr.upper() and "INDEX" not in cstr.upper(): # we are skipping NYMEX and INDEX columns as they are not basis locations
            basis = re.sub(r"\s+Mid$", "", cstr).strip() # removing ' Mid' from the end of the string to get basis location name
            prices = pd.to_numeric( # converting the prices to numeric and cleaning up the data
                df.iloc[:, j].astype(str).str.replace(",", "", regex=False).str.replace("−", "-", regex=False), # replacing comma and minus sign
                errors="coerce", # if conversion fails, set to NaN
            )
            for i, val in prices.dropna().items(): # iterating over non-null prices
                cm = contract_months.iat[i] # get the corresponding contract month
                if pd.isna(cm): # if contract month is NaN, skip
                    continue
                out_rows.append(
                    {"basis_location": basis, "quote_date": quote_date, "contract_month": cm, "price": float(val)} # appending to the list of dicts
                )

    out_df = pd.DataFrame(out_rows, columns=["basis_location", "quote_date", "contract_month", "price"]) ## converts the list of dict to dataframe
    if out_df.empty:
     ti.xcom_push(key="transformed_csv", value="") # push empty string to indicate no data
    return


    # Produce CSV text in-memory and push via XCom
    csv_buf = io.StringIO()
    out_df.to_csv(csv_buf, index=False)
    ti.xcom_push(key="transformed_csv", value=csv_buf.getvalue())
    logger.info(f"[transform] Pushed transformed CSV to XCom (rows={len(out_df)})")


# ============================================================
# 3) Insertion into Postgres 
# ============================================================
def upsert_from_csv(**context):
    """
    Pull the transformed CSV text from XCom (produced in-memory by transform step),
    load into a DataFrame, and upsert into Postgres.
    """

    # Pull transformed CSV text from XCom
    ti = context["ti"]
    csv_text = ti.xcom_pull(task_ids="transform_excel", key="transformed_csv")
    if not csv_text:
        logger.info("[insert] No transformed CSV in XCom; nothing to insert.")
        return

    df = pd.read_csv(io.StringIO(csv_text))
    if df.empty:
        logger.info("[insert] CSV is empty; nothing to insert.")
        return

    df["quote_date"] = pd.to_datetime(df["quote_date"]).dt.date
    df["contract_month"] = df["contract_month"].astype(str)
    df["price"] = pd.to_numeric(df["price"], errors="coerce")

    rows = list(df[["basis_location", "quote_date", "contract_month", "price"]].itertuples(index=False, name=None))

    eng = create_engine(PG_CONN_STR)
    conn = eng.raw_connection()
    try:
        cur = conn.cursor()
        execute_values(
            cur,
            """
            INSERT INTO basis_pricing (basis_location, quote_date, contract_month, price)
            VALUES %s
            ON CONFLICT (basis_location, quote_date, contract_month)
            DO UPDATE SET price = EXCLUDED.price
            """,
            rows,
            page_size=100,
        )
        conn.commit()
        cur.close()
        logger.info(f"[insert] Upserted {len(rows)} rows into basis_pricing")
    finally:
        conn.close()
    
          # --- Simple logger: check which quote_dates from S3 aren't in DB ---
    try:
        s3 = _s3_client()
        paginator = s3.get_paginator("list_objects_v2") # we use paginator to handle large number of objects
        keys = []
        for page in paginator.paginate(Bucket=DO_BUCKET, Prefix="ng_basis/"):
            for item in page.get("Contents", []):
                keys.append(item["Key"])

        # extract dates from filenames like EOD_NG_YYYYMMDD_1430.xlsx
        import re, os
        s3_dates = {
            f"{m.group(1)[:4]}-{m.group(1)[4:6]}-{m.group(1)[6:8]}"
            for k in keys
            if (m := re.search(r"EOD_NG_(\d{8})_", os.path.basename(k)))
        }

        
        eng = create_engine(PG_CONN_STR)
        with eng.connect() as conn:
            db_dates = {str(r[0]) for r in conn.execute(text("SELECT DISTINCT quote_date FROM basis_pricing"))}

        unprocessed = s3_dates - db_dates
        if not unprocessed:
            logger.info("[status] All S3 files have been processed.")
        else:
            logger.warning(f"[status] Unprocessed quote_dates: {sorted(unprocessed)}")
    except Exception as e:
        logger.warning(f"[status] Could not log unprocessed files: {e}")



# ============================================================
# DAG 
# ============================================================
default_args = dict(
    retries=3,
    retry_delay=timedelta(seconds=10),
    retry_exponential_backoff=True,
)

with DAG(
    dag_id="ng_basis_pricing_pipeline",
    start_date=pendulum.datetime(2025, 10, 15, tz=CHI),  # backfill from Oct 1, 2025
    schedule="0 17 * * *",                             # we want to run at 5pm CT
    catchup=True,                                      # we want to backfill as well 
    max_active_runs=1,                                 # gentle during backfill by only having one active run at a time 
    default_args=default_args,
    tags=["ftp", "s3", "transform", "postgres", "ng_basis"],
) as dag:

    fetch_task = PythonOperator(
    task_id="fetch_from_ftp",
    python_callable=get_or_fetch_file,
    op_kwargs={
        "s3_prefix": "ng_basis",
        "file_pattern": "EOD_NG_{ymd}_1430.xlsx", 
    },
    pool="ftp_pool", # we are using pool to limit concurrent ftp connections

    )

    transform_task = PythonOperator(
        task_id="transform_excel",
        python_callable=transform_to_csv,
        provide_context=True, # we don’t want too many FTP downloads happening at the same time
    )

    insert_task = PythonOperator(
        task_id="insert_into_postgres",
        python_callable=upsert_from_csv,
        provide_context=True, # we need context to get xcom data
    )

    fetch_task >> transform_task >> insert_task
