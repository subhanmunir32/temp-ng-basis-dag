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
import io, os, re, pendulum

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

# We are loading environment variables from local env.txt file
# ============================================================
ENV_PATH = os.path.join(os.path.dirname(__file__), "env.txt")
load_dotenv(dotenv_path=ENV_PATH, override=True)

FTP_HOST = os.getenv("OTC_FTP_SERVER_ADDRESS")
FTP_USER = os.getenv("OTC_FTP_USERNAME")
FTP_PASS = os.getenv("OTC_FTP_PASSWORD")
FTP_PORT = int(os.getenv("OTC_FTP_PORT"))

# RAW (DigitalOcean Spaces)
RAW_BUCKET       = os.getenv("DO_BUCKET_QUEUE", "ecx-raw-otc")
RAW_ENDPOINT_URL = os.getenv("DO_ENDPOINT_URL")
RAW_REGION_NAME  = os.getenv("DO_REGION_NAME")
RAW_ACCESS_KEY   = os.getenv("DO_ACCESS_KEY")
RAW_SECRET       = os.getenv("DO_SECRET")

# PROCESSED (DigitalOcean Spaces) — separate creds
PROC_BUCKET       = os.getenv("PROC_BUCKET", "ecx-proccessed")
PROC_ENDPOINT_URL = os.getenv("PROC_ENDPOINT_URL")
PROC_REGION_NAME  = os.getenv("PROC_REGION_NAME")
PROC_ACCESS_KEY   = os.getenv("PROC_ACCESS_KEY")
PROC_SECRET       = os.getenv("PROC_SECRET")

POSTGRES_HOST = os.getenv("POSTGRES_HOST")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT"))
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASS = os.getenv("POSTGRES_PASSWORD")
POSTGRES_DB   = os.getenv("POSTGRES_DBNAME")

PG_CONN_STR = (
    f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASS}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)

# ============================================================
# S3 clients (RAW and PROCESSED)
# ============================================================
def _s3_client_raw():
    return boto3.client(
        "s3",
        region_name=RAW_REGION_NAME,
        endpoint_url=RAW_ENDPOINT_URL,
        aws_access_key_id=RAW_ACCESS_KEY,
        aws_secret_access_key=RAW_SECRET,
    )

def _s3_client_proc():
    return boto3.client(
        "s3",
        region_name=PROC_REGION_NAME,
        endpoint_url=PROC_ENDPOINT_URL,
        aws_access_key_id=PROC_ACCESS_KEY,
        aws_secret_access_key=PROC_SECRET,
    )
# ============================================================
# 1) Search S3 first, skip FTP if already in S3
# ============================================================
def get_or_fetch_file(vendor: str, product_type: str, file_pattern: str = "EOD_NG_{ymd}_1430.xlsx", **context) -> str:
    local_dt = context["logical_date"].in_timezone(CHI)
    ymd = local_dt.strftime("%Y%m%d")
    year, month, day = ymd[:4], ymd[4:6], ymd[6:8]
    filename = file_pattern.format(ymd=ymd)

    # Structured RAW path
    s3_key = f"{vendor.lower()}/{product_type.lower()}/{year}/{month}/{day}/{filename}"

    s3 = _s3_client_raw()
    bucket = RAW_BUCKET

    try:
        s3.head_object(Bucket=bucket, Key=s3_key)
        logger.info(f"[fetch] S3 hit → s3://{bucket}/{s3_key}")
        return s3_key
    except ClientError:
        logger.info(f"[fetch] Not in RAW → will try FTP: s3://{bucket}/{s3_key}")

    bio = io.BytesIO()
    with FTP() as ftp:
        ftp.connect(FTP_HOST, FTP_PORT, timeout=30)
        ftp.login(FTP_USER, FTP_PASS)
        ftp.voidcmd("TYPE I")
        ftp.retrbinary(f"RETR {filename}", bio.write)
        logger.info(f"[fetch] FTP downloaded in-memory → {filename}")

    bio.seek(0)
    s3.upload_fileobj(bio, bucket, s3_key)
    logger.info(f"[fetch] Uploaded to RAW → s3://{bucket}/{s3_key}")
    return s3_key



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
    s3 = _s3_client_raw()
    obj = s3.get_object(Bucket=RAW_BUCKET, Key=raw_s3_key)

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

    out_df = pd.DataFrame(out_rows, columns=["basis_location", "quote_date", "contract_month", "price"])
    if out_df.empty:
        ti.xcom_push(key="transformed_csv", value="")  # push empty string to indicate no data
        return  

    # Produce CSV text in-memory and push via XCom
    csv_buf = io.StringIO() 
    out_df.to_csv(csv_buf, index=False)
    ti.xcom_push(key="transformed_csv", value=csv_buf.getvalue())
    logger.info(f"[transform] Pushed transformed CSV to XCom (rows={len(out_df)})")



# ============================================================
# 3) Insertion into Postgres and in processed bucket
# ============================================================
def upsert_from_csv(**context):


    ti = context["ti"]

    # 1) Get transformed CSV from XCom
    csv_text = ti.xcom_pull(task_ids="transform_excel", key="transformed_csv")
    if not csv_text:
        logger.info("[insert] No transformed CSV; nothing to do.")
        return

    df = pd.read_csv(io.StringIO(csv_text))
    if df.empty:
        logger.info("[insert] Transformed CSV is empty; nothing to do.")
        return

    # 2) Upsert into Postgres
    df["quote_date"] = pd.to_datetime(df["quote_date"]).dt.date
    df["contract_month"] = df["contract_month"].astype(str)
    df["price"] = pd.to_numeric(df["price"], errors="coerce")

    rows = list(
        df[["basis_location", "quote_date", "contract_month", "price"]]
        .itertuples(index=False, name=None)
    )

    eng = create_engine(PG_CONN_STR)
    conn = eng.raw_connection()
    try:
        cur = conn.cursor()
        execute_values(
            cur,
            """
            INSERT INTO otc.basis_pricing (basis_location, quote_date, contract_month, price)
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

    # 3) Copy file from RAW → PROCESSED (same structured key), then delete from RAW
   # 3) Copy file from RAW → PROCESSED (same structured key), then delete from RAW
    try:
        raw_key = ti.xcom_pull(task_ids="fetch_from_ftp")
        if not raw_key:
            logger.warning("[processed] Missing raw key; skip copy.")
            return

        raw_client = _s3_client_raw()
        src = raw_client.get_object(Bucket=RAW_BUCKET, Key=raw_key)

        proc_client = _s3_client_proc()
        new_key = raw_key
        proc_client.upload_fileobj(src["Body"], PROC_BUCKET, new_key)
        logger.info(f"[processed] Uploaded to s3://{PROC_BUCKET}/{new_key}")

        raw_client.delete_object(Bucket=RAW_BUCKET, Key=raw_key)
        logger.info(f"[processed] Deleted from RAW s3://{RAW_BUCKET}/{raw_key}")

    except Exception as e:
        logger.warning(f"[processed] Copy failed: {e}")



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
    start_date=pendulum.datetime(2025, 10, 20, tz=CHI),  # backfill from Oct 1, 2025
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
        "vendor": "otc", # We are having vendor as otc here 
        "product_type": "basis_futures", # having product 
        "file_pattern": "EOD_NG_{ymd}_1430.xlsx", # file format 
    },
    pool="ftp_pool",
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
