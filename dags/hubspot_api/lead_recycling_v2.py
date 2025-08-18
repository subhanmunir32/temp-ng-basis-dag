import pandas as pd
from airflow.models import DAG
from airflow.operators.python import PythonOperator

from datetime import datetime
import os
import logging
from dags.utils.slack_notifications import create_slack_callback
import pip

pip.main(["install", "hubspot-api-client"])
import hubspot
from hubspot.crm.owners import ApiException as OwnersApiException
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


def get_owner_list_from_hubspot():
    """Fetch owners from the specified teams"""
    try:

        api_response = client.crm.owners.owners_api.get_page(limit=500, archived=False)
        all_owners = api_response.to_dict().get("results", [])

        # Filter owners by team IDs
        filtered_owners = []
        for owner in all_owners:
            if owner.get("teams"):
                for team in owner["teams"]:
                    if team.get("id") in TEAM_IDS:
                        filtered_owners.append(owner)
                        break

        return filtered_owners

    except OwnersApiException as e:
        create_slack_callback(
            f"🔥 Lead Recycling V2 failed to fetch Hubspot Owners - Error: {str(e)}",
            "#tech-alerts",
        )
        raise


def get_companies_from_hubspot(**kwargs):
    """Fetch companies using HubSpot search API with filters"""
    try:
        logger.info("Fetching companies from HubSpot")

        # Get owners from previous task
        ti = kwargs["ti"]
        owners = ti.xcom_pull(task_ids="get_owner_list_from_hubspot")
        owner_ids = [owner["id"] for owner in owners]

        # Properties to retrieve
        properties = [
            "name",
            "hs_object_id",
            "lifecyclestage",
            "hs_lead_status",
            "hubspot_owner_id",
            "last_stage_date",
            "notes_last_contacted",
            "on_break",
            "owner_history",
            "stage",
        ]

        def fetch_all_results(search_request):
            """Helper function to handle pagination and fetch all results"""
            all_results = []
            after = None

            while True:
                if after:
                    search_request["after"] = after

                api_response = client.crm.companies.search_api.do_search(
                    public_object_search_request=search_request
                )

                response_data = api_response.to_dict()
                results = response_data.get("results", [])
                all_results.extend(results)

                # Check if there are more pages
                paging = response_data.get("paging")
                if paging and paging.get("next"):
                    after = paging["next"]["after"]
                else:
                    break

            return all_results

        # Single search for all relevant companies using OR logic
        search_request = {
            "filterGroups": [
                # Filter group 1: Owned companies (both Suspect and Prospect stages)
                # {
                #     "filters": [
                #         {
                #             "propertyName": "hubspot_owner_id",
                #             "operator": "IN",
                #             "values": owner_ids,
                #         },
                #         {
                #             "propertyName": "lifecyclestage",
                #             "operator": "IN",
                #             "values": ["Suspect", "Prospect"],
                #         },
                #         {
                #             "propertyName": "hs_lead_status",
                #             "operator": "IN",
                #             "values": ["Tier 1A", "Tier 1", "Tier 2"],
                #         },
                #     ]
                # },
                # Filter group 2: Unowned companies (Suspect stage only for recycling)
                {
                    "filters": [
                        {
                            "propertyName": "stage",
                            "operator": "EQ",
                            "value": "Suspect",
                        },
                        {
                            "propertyName": "hs_lead_status",
                            "operator": "IN",
                            "values": ["Tier 1A", "Tier 1", "Tier 2"],
                        },
                        # {
                        #     "propertyName": "hubspot_owner_id",
                        #     "operator": "NOT_IN",
                        #     "values": owner_ids,
                        # },
                        {
                            "propertyName": "on_break",
                            "operator": "NEQ",
                            "value": "true",
                        },
                    ]
                },
            ],
            "properties": properties,
            "limit": 100,
        }

        logger.info("Fetching all relevant companies in single API call...")
        all_companies = fetch_all_results(search_request)
        logger.info(f"Retrieved {len(all_companies)} total companies")
        # logger.info(
        #     f"Sample company properties: {all_companies[0]['properties'].keys()}"
        # )
        # logger.info(
        #     f"Sample company properties: {all_companies[1]['properties'].keys()}"
        # )
        # logger.info(
        #     f"Sample company properties: {all_companies[2]['properties'].keys()}"
        # )
        # Separate companies into owned and unowned based on owner criteria
        owned_companies = []
        unowned_companies = []
        print("Sample unowned company properties:")
        if unowned_companies:
            print(unowned_companies[0]["properties"].keys())
        for company in all_companies:
            props = company.get("properties", {})
            owner_id = props.get("hubspot_owner_id")
            lifecycle_stage = props.get("lifecyclestage")

            # Check if company is owned by one of our team members
            if owner_id and owner_id in owner_ids:
                owned_companies.append(company)
            # Unowned companies should be in Suspect stage (Sales Qualified) for recycling
            elif not owner_id and lifecycle_stage == "Suspect":
                unowned_companies.append(company)

        logger.info(
            f"Categorized into {len(owned_companies)} owned companies and {len(unowned_companies)} unowned companies"
        )

        return {
            "owners": owners,
            "owned_companies": owned_companies,
            "unowned_companies": unowned_companies,
        }

    except Exception as e:
        logger.error(f"Failed to fetch companies: {str(e)}")
        create_slack_callback(
            f"🔥 Lead Recycling V2 failed to fetch companies - Error: {str(e)}",
            "#tech-alerts",
        )
        raise


def process_lead_recycling(**kwargs):
    """Main function to process lead recycling logic"""
    try:
        logger.info("Starting lead recycling process")

        # Get data from previous task
        ti = kwargs["ti"]
        data = ti.xcom_pull(task_ids="get_companies")

        owners = data["owners"]
        owned_companies = data["owned_companies"]
        unowned_companies = data["unowned_companies"]

        # Convert to DataFrames for easier processing
        df_owned = pd.DataFrame(
            [
                {
                    "id": comp["id"],
                    "owner_id": comp["properties"].get("hubspot_owner_id"),
                    "stage": comp["properties"].get("lifecyclestage"),
                    "hs_lead_status": comp["properties"].get("hs_lead_status"),
                    "notes_last_contacted": comp["properties"].get(
                        "notes_last_contacted"
                    ),
                    "owner_history": comp["properties"].get("owner_history", ""),
                }
                for comp in owned_companies
            ]
        )

        df_unowned = pd.DataFrame(
            [
                {
                    "id": comp["id"],
                    "hs_lead_status": comp["properties"].get("hs_lead_status"),
                    "notes_last_contacted": comp["properties"].get(
                        "notes_last_contacted"
                    ),
                    "owner_history": comp["properties"].get("owner_history", ""),
                }
                for comp in unowned_companies
            ]
        )

        # Filter unowned companies for leads (older than 90 days by last contacted)
        # Ensure notes_last_contacted column exists even if all values are None
        if "notes_last_contacted" not in df_unowned.columns:
            df_unowned["notes_last_contacted"] = None

        df_unowned["notes_last_contacted"] = pd.to_datetime(
            df_unowned["notes_last_contacted"], errors="coerce"
        )

        cutoff_date = pd.Timestamp.now() - pd.Timedelta(days=90)

        # Filter for companies with notes_last_contacted older than 90 days
        df_unowned_filtered = df_unowned[
            df_unowned["notes_last_contacted"] <= cutoff_date
        ]

        # Create owner summary
        owner_summary = []
        for owner in owners:
            owner_id = owner["id"]
            owner_name = (
                f"{owner.get('firstName', 'Unknown')} {owner.get('lastName', 'User')}"
            )

            # Count current leads by tier and stage
            owner_companies = df_owned[df_owned["owner_id"] == owner_id]

            summary = {"owner_id": owner_id, "owner_name": owner_name}

            for tier in ["Tier 1A", "Tier 1", "Tier 2"]:
                # Count total leads (both Suspect and Prospect stages)
                total_count = len(
                    owner_companies[owner_companies["hs_lead_status"] == tier]
                )
                # Count Sales Qualified leads (Suspect stage only)
                sq_count = len(
                    owner_companies[
                        (owner_companies["hs_lead_status"] == tier)
                        & (owner_companies["stage"] == "Suspect")
                    ]
                )

                summary[f"{tier}_total"] = total_count
                summary[f"{tier}_sq"] = sq_count

            owner_summary.append(summary)

        df_owners = pd.DataFrame(owner_summary)
        logger.info(f"Owner summary:\n{df_owners}")

        # Calculate assignments needed
        assignments = []

        # Separate unowned companies by tier for assignment
        tier_pools = {}
        for tier in ["Tier 1A", "Tier 1", "Tier 2"]:
            tier_pools[tier] = df_unowned_filtered[
                df_unowned_filtered["hs_lead_status"] == tier
            ].copy()

        # Process each owner
        for _, owner in df_owners.iterrows():
            owner_id = owner["owner_id"]
            owner_name = owner["owner_name"]

            logger.info(f"Processing assignments for {owner_name} (ID: {owner_id})")

            for tier in ["Tier 1A", "Tier 1", "Tier 2"]:
                current_total = owner[f"{tier}_total"]
                current_sq = owner[f"{tier}_sq"]
                max_total = MAX_LEADS_PER_TIER[tier]
                target_sq = TARGET_SQ_LEADS_PER_TIER[tier]

                # Calculate how many SQ leads we can assign
                available_slots = max_total - current_total
                sq_needed = max(0, target_sq - current_sq)
                leads_to_assign = min(available_slots, sq_needed)

                if leads_to_assign > 0:
                    # Filter out companies this owner previously owned
                    available_pool = tier_pools[tier][
                        ~tier_pools[tier]["owner_history"].str.contains(
                            str(owner_id), na=False
                        )
                    ]

                    # Assign leads
                    leads_to_assign = min(leads_to_assign, len(available_pool))
                    assigned_leads = available_pool.head(leads_to_assign)

                    # Add to assignments
                    for _, lead in assigned_leads.iterrows():
                        assignments.append(
                            {
                                "id": str(lead["id"]),
                                "properties": {"hubspot_owner_id": str(owner_id)},
                            }
                        )

                    # Remove assigned leads from pool
                    tier_pools[tier] = tier_pools[tier][
                        ~tier_pools[tier]["id"].isin(assigned_leads["id"])
                    ]

                    logger.info(
                        f"Assigned {leads_to_assign} {tier} leads to {owner_name}"
                    )

        logger.info(f"Total assignments: {len(assignments)}")

        if assignments:
            # Update companies in batches
            # batch_update_companies(assignments)
            logger.info("Company assignments would be updated here.")
            logger.info(assignments)
        else:
            logger.info("No assignments to make")

        return len(assignments)

    except Exception as e:
        logger.error(f"Error in lead recycling process: {str(e)}")
        create_slack_callback(
            f"🔥 Lead Recycling V2 failed during lead recycling processing - Error: {str(e)}",
            "#tech-alerts",
        )
        raise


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
    )

    get_companies_task = PythonOperator(
        task_id="get_companies",
        python_callable=get_companies_from_hubspot,
    )

    process_recycling_task = PythonOperator(
        task_id="process_recycling",
        python_callable=process_lead_recycling,
    )

    # Define task dependencies
    get_owners_task >> get_companies_task >> process_recycling_task
