from airflow.models import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from dags.utils.slack_notifications import create_slack_callback

# from dags.constants import MAX_SQ_COMPANIES

from sqlalchemy import create_engine, text
from datetime import datetime
import pandas as pd
import math
import os
import requests
import json
import logging
from dotenv import load_dotenv

load_dotenv()

# Set up logging
logger = logging.getLogger(__name__)

MAX_SQ_COMPANIES = 15


def fetch():
    logger.info("Starting lead recycling fetch process")
    conn = None

    try:
        conn_string = os.getenv("POSTGRES_HUBSPOT_CONN_STRING")
        if not conn_string:
            logger.error("POSTGRES_HUBSPOT_CONN_STRING environment variable not found")
            raise ValueError("Database connection string not configured")

        engine = create_engine(conn_string)
        conn = engine.connect()
        logger.info("Database connection established")

        # Getting the total SQ companies and breakdown of good, great companies AA and AE own
        user_list = text(
            """
                     	SELECT
                            u.id AS owner_id,
                            CONCAT(u.first_name, ' ', u.last_name) AS owner_name,
                            COUNT(c.id) AS Companies_Owned,
                            COUNT(CASE WHEN c.properties_hs_lead_status = 'Tier 1A' THEN 1 END) AS Great,
                            COUNT(CASE WHEN c.properties_hs_lead_status = 'Tier 1' THEN 1 END) AS Good
                        FROM hubspot.airflow_owner_team u
                        LEFT JOIN hubspot.companies c
                            ON c.properties_hubspot_owner_id = u.id
                            AND c.properties_stage = 'Suspect'
                            AND c.properties_hubspot_team_id IN ('12440428', '12440437')
                        WHERE
                            u.archived = false
                            AND u.team_id IN ('12440428', '12440437')
                        GROUP BY
                            u.id,
                            u.first_name,
                            u.last_name;
                """
        )

        df_user_list = pd.read_sql_query(user_list, conn)
        logger.info(f"Found {len(df_user_list)} users in team")
        print(df_user_list.describe)

        # Fetching Company pool queue
        company_pool_records = text(
            """
            SELECT
                id,
                properties_stage,
                properties_hubspot_owner_id,
                properties_hs_lead_status,
                properties_last_stage_date,
                properties_notes_last_contacted,
                properties_on_break,
                properties_owner_history AS owner_history
            FROM hubspot.companies
            WHERE 	properties_stage = 'Suspect'
                    AND (properties_hubspot_owner_id = '' OR properties_hubspot_owner_id IS NULL)
                    AND properties_hs_lead_status IN ('Tier 1A','Tier 1')
                    --AND CURRENT_TIMESTAMP - properties_last_stage_date < INTERVAL '90 days'
        			AND (properties_on_break IS NULL OR properties_on_break = 'false');
            """
        )

        df_company_pool = pd.read_sql_query(company_pool_records, conn)
        logger.info(f"Found {len(df_company_pool)} companies in pool")

        df_company_pool["properties_last_stage_date"] = pd.to_datetime(
            df_company_pool["properties_last_stage_date"]
        )

        # Filter and sort
        df_company_pool_filtered1 = df_company_pool[
            df_company_pool["properties_last_stage_date"]
            <= (pd.Timestamp.now() - pd.Timedelta(days=90))
        ].sort_values(by="properties_last_stage_date", ascending=False)
        df_company_pool_filtered2 = df_company_pool[
            df_company_pool["properties_last_stage_date"]
            > (pd.Timestamp.now() - pd.Timedelta(days=90))
        ].sort_values(by="properties_notes_last_contacted", ascending=False)

        # Merge two lists
        df_company_pool_sorted = pd.concat(
            [df_company_pool_filtered1, df_company_pool_filtered2]
        )
        """
        df_company_pool_sorted = df_company_pool.sort_values(
            by=['properties_last_stage_date', 'properties_notes_last_contacted'],
            ascending=[False, False]
        ) """
        print(f" Pool: {df_company_pool_sorted.head(5)}")

        # Segregating companies to great and good list
        good_pool_list = df_company_pool_sorted[
            df_company_pool_sorted["properties_hs_lead_status"] == "Tier 1A"
        ].copy()
        great_pool_list = df_company_pool_sorted[
            df_company_pool_sorted["properties_hs_lead_status"] == "Tier 1"
        ].copy()
        print(f" Great pool: {great_pool_list.head(5)}")
        print(f" Good pool: {good_pool_list.head(5)}")

        # Function to compute count of good and great companies to assign
        def compute_count(owner_id, companies_owned, good_count, great_count):
            great_to_assign = 0
            good_to_assign = 0

            if companies_owned >= MAX_SQ_COMPANIES:
                return 0, 0

            remaining_slots = MAX_SQ_COMPANIES - companies_owned

            while remaining_slots > 0:
                if great_count == good_count:
                    dummy = math.ceil(remaining_slots / 2)
                    great_to_assign += dummy
                    good_to_assign += remaining_slots - dummy
                    remaining_slots = 0

                elif great_count > good_count:
                    deficit = great_count - good_count
                    good_to_assign = min(remaining_slots, deficit)
                    remaining_slots -= good_to_assign
                    good_count += good_to_assign

                elif good_count > great_count:
                    deficit = good_count - great_count
                    great_to_assign = min(remaining_slots, deficit)
                    remaining_slots -= great_to_assign
                    great_count += great_to_assign

            print(len(great_pool_list), great_to_assign)
            if len(great_pool_list) < great_to_assign:
                new_good_to_assign = min(
                    good_to_assign + (great_to_assign - len(great_pool_list)),
                    len(good_pool_list),
                )
                new_great_to_assign = len(great_pool_list)
                print("n4", new_good_to_assign, new_great_to_assign)
                return new_great_to_assign, new_good_to_assign

            else:
                return great_to_assign, good_to_assign

        # Function to pop companies from respective pool and store companyid:ownerid pairs in assignment dictionary
        def pop_companies(
            owner_id, great_to_assign, good_to_assign, great_pool_list, good_pool_list
        ):
            assignments = []

            # Filtering companies where the owner's name is in the owner_history
            filtered_great_pool = great_pool_list[
                ~great_pool_list["owner_history"].str.contains(str(owner_id), na=False)
            ]
            filtered_good_pool = good_pool_list[
                ~good_pool_list["owner_history"].str.contains(str(owner_id), na=False)
            ]

            # Checking out of bounds
            great_to_assign = min(len(filtered_great_pool), great_to_assign)
            good_to_assign = min(len(filtered_good_pool), good_to_assign)

            # Assign the companies
            assigned_great = filtered_great_pool.head(great_to_assign)
            assigned_good = filtered_good_pool.head(good_to_assign)

            # Add assignments to list
            for index, row in assigned_good.iterrows():
                assignments.append(
                    {
                        "id": str(row["id"]),
                        "properties": {"hubspot_owner_id": str(owner_id)},
                    }
                )
            for index, row in assigned_great.iterrows():
                assignments.append(
                    {
                        "id": str(row["id"]),
                        "properties": {"hubspot_owner_id": str(owner_id)},
                    }
                )

            # Updating the original DataFrames by removing assigned companies
            great_pool_list = great_pool_list[
                ~great_pool_list["id"].isin(assigned_great["id"])
            ]
            good_pool_list = good_pool_list[
                ~good_pool_list["id"].isin(assigned_good["id"])
            ]

            return assignments, great_pool_list, good_pool_list

        # Function to split into batches
        def split_batches(assignments):
            print("Actual Owner Assignments", assignments)

            if not assignments:
                logger.info("No assignments to process")
                return

            # For each batch, call batch_update_owners to make batch POST call (batch size - 100)
            batch_size = 100
            for i in range(0, len(assignments), batch_size):
                batch = assignments[i : i + batch_size]
                print("batch", batch)
                batch_update_owners(batch)

        # Makes a POST call to batch update companies with respective owners
        def batch_update_owners(batch):
            logger.info(f"Updating batch of {len(batch)} companies")

            payload = {"inputs": batch}
            url = os.getenv("HUBSPOT_BATCH_UPDATE_API")
            token = os.getenv("HUBSPOT_LEAD_RECYCLING_TOKEN")

            if not url or not token:
                logger.error("HubSpot API URL or token not configured")
                raise ValueError("HubSpot API credentials not configured")

            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            }

            try:
                response = requests.post(url, headers=headers, data=json.dumps(payload))
                logger.info(f"HubSpot API response status: {response.status_code}")
                response_data = response.json()
                print("API Response", response_data)
                logger.info(f"API Response: {response_data}")

                if response.status_code != 200:
                    logger.error(f"HubSpot API error: {response_data}")
                    raise Exception(
                        f"HubSpot API returned status {response.status_code}"
                    )

            except requests.RequestException as e:
                logger.error(f"API request failed: {str(e)}")
                print("API request failed", e)
                raise

        user_assignments = []
        total_assignments = 0

        for index, row in df_user_list.iterrows():
            great_to_assign, good_to_assign = compute_count(
                row["owner_id"], row["companies_owned"], row["good"], row["great"]
            )
            logger.info(
                f"Owner {row['owner_name']} (ID: {row['owner_id']}) - Great: {great_to_assign}, Good: {good_to_assign}"
            )
            print(
                f"Owner ID: {row['owner_id']} - Great to Assign: {great_to_assign}, Good to Assign: {good_to_assign}"
            )
            assignments, great_pool_list, good_pool_list = pop_companies(
                row["owner_id"],
                great_to_assign,
                good_to_assign,
                great_pool_list,
                good_pool_list,
            )
            print(f"Owner Assignments: {assignments}")
            print(f"Updated Great Pool size: {len(great_pool_list)}")
            print(f"Updated Good Pool size: {len(good_pool_list)}")
            user_assignments.extend(assignments)
            total_assignments += len(assignments)

        logger.info(f"Total assignments to be made: {total_assignments}")

        if total_assignments == 0:
            logger.warning(
                "No assignments to make - all users may be at capacity or no companies available"
            )
        else:
            split_batches(user_assignments)

        logger.info("Lead recycling fetch process completed successfully")

    except Exception as e:
        logger.error(f"Error in fetch function: {str(e)}")
        raise
    finally:
        # Ensure database connection is properly closed
        if conn:
            conn.close()
            logger.info("Database connection closed")


slack_notifier_on_failure = create_slack_callback(
    "🔥 Lead Recycling failed! Check the logs immediately.", "#tech-alerts"
)


# DAG definition
with DAG(
    dag_id="lead_recycling",
    start_date=datetime(2024, 10, 9, 3, 0),
    schedule_interval="0 3 * * 0-6",
    catchup=False,
    on_failure_callback=slack_notifier_on_failure,
) as dag:
    fetch_task = PythonOperator(task_id="fetch", python_callable=fetch)
