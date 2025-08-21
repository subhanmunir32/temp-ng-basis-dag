from airflow.models import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime
import os
import logging
from dags.hubspot_api.lead_recycling_v2_tasks.process_lead_recycling import (
    process_lead_recycling,
)
from dags.utils.slack_notifications import create_slack_callback
from dags.hubspot_api.lead_recycling_v2_tasks.get_owner_list_from_hubspot import (
    get_owner_list_from_hubspot,
)
from dags.hubspot_api.lead_recycling_v2_tasks.get_companies_from_hubspot import (
    get_companies_from_hubspot,
)
from dags.hubspot_api.lead_recycling_v2_tasks.batch_update_companies import (
    batch_update_companies,
)
import pip

pip.main(["install", "hubspot-api-client"])
import hubspot


from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)

# HubSpot client setup
access_token = os.getenv("HUBSPOT_LEAD_RECYCLING_TOKEN")

client = hubspot.Client.create(access_token=access_token)

TARGET_SUSPECT_COMPANIES = 20

TARGET_TIER_PERCENTAGES = {"Tier 1A": 0.20, "Tier 1": 0.30, "Tier 2": 0.50}
# production team IDs
# TEAM_IDS = ["12440428", "12440437"]
# test team IDs
TEAM_IDS = ["67817343", "67817346"]


# Slack notification for failures
slack_notifier_on_failure = create_slack_callback(
    "🔥 Lead Recycling V2 failed!", "#tech-alerts"
)

# DAG definition
with DAG(
    "lead_recycling_v2",
    start_date=datetime(2025, 8, 10),
    schedule="@weekly",
    catchup=False,
    on_failure_callback=slack_notifier_on_failure,
) as dag:

    get_owners_task = PythonOperator(
        task_id="get_owner_list_from_hubspot",
        python_callable=get_owner_list_from_hubspot,
        op_kwargs={"client": client, "TEAM_IDS": TEAM_IDS},
    )

    get_companies_task = PythonOperator(
        task_id="get_companies",
        python_callable=get_companies_from_hubspot,
        op_kwargs={
            "client": client,
            "logger": logger,
        },
    )

    process_recycling_task = PythonOperator(
        task_id="process_recycling",
        python_callable=process_lead_recycling,
        op_kwargs={
            "logger": logger,
            "client": client,
            "TARGET_SUSPECT_COMPANIES": TARGET_SUSPECT_COMPANIES,
            "TARGET_TIER_PERCENTAGES": TARGET_TIER_PERCENTAGES,
        },
    )
    batch_update_companies_task = PythonOperator(
        task_id="batch_update_companies",
        python_callable=batch_update_companies,
        op_kwargs={
            "logger": logger,
            "client": client,
        },
    )

    # Define task dependencies
    (
        get_owners_task
        >> get_companies_task
        >> process_recycling_task
        >> batch_update_companies_task
    )
