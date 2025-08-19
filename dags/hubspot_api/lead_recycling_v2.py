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
import pip

pip.main(["install", "hubspot-api-client"])
import hubspot

from hubspot.crm.companies import (
    BatchInputSimplePublicObjectBatchInput,
    SimplePublicObjectInput,
    ApiException as CompaniesApiException,
)
from dotenv import load_dotenv

load_dotenv()
logger = logging.getLogger(__name__)

# HubSpot client setup
access_token = os.getenv("HUBSPOT_LEAD_RECYCLING_TOKEN")

client = hubspot.Client.create(access_token=access_token)

MAX_LEADS_PER_TIER = {"Tier 1A": 15, "Tier 1": 25, "Tier 2": 40}

TARGET_SQ_LEADS_PER_TIER = {"Tier 1A": 4, "Tier 1": 6, "Tier 2": 10}

TEAM_IDS = ["12440428", "12440437"]


def batch_update_companies(assignments):
    """Update company owners in batches"""
    try:
        logger.info(f"Updating {len(assignments)} company assignments")

        batch_size = 100
        for i in range(0, len(assignments), batch_size):
            batch = assignments[i : i + batch_size]

            # Prepare batch input
            inputs = [
                SimplePublicObjectInput(
                    id=assignment["id"], properties=assignment["properties"]
                )
                for assignment in batch
            ]

            batch_input = BatchInputSimplePublicObjectBatchInput(inputs=inputs)

            # Make API call
            api_response = client.crm.companies.batch_api.update(
                batch_input_simple_public_object_batch_input=batch_input
            )

            logger.info(f"Updated batch of {len(batch)} companies successfully")

        logger.info("All company assignments completed successfully")

    except CompaniesApiException as e:
        logger.error(f"Error updating companies: {str(e)}")
        create_slack_callback(
            f"🔥 Lead Recycling V2 failed to update companies - Error: {str(e)}",
            "#tech-alerts",
        )
        raise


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
            "MAX_LEADS_PER_TIER": MAX_LEADS_PER_TIER,
            "TARGET_SQ_LEADS_PER_TIER": TARGET_SQ_LEADS_PER_TIER,
            "batch_update_companies": batch_update_companies,
        },
    )

    # Define task dependencies
    get_owners_task >> get_companies_task >> process_recycling_task
