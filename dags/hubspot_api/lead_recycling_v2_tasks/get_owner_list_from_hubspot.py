import logging
from hubspot.crm.owners import ApiException as OwnersApiException

logger = logging.getLogger(__name__)


def get_owner_list_from_hubspot(**kwargs):
    """Fetch owners from the specified teams"""
    try:
        # Get client and team IDs from op_kwargs
        client = kwargs["client"]
        TEAM_IDS = kwargs["TEAM_IDS"]

        logger.info("Fetching owners from HubSpot")

        api_response = client.crm.owners.owners_api.get_page(limit=500, archived=False)
        all_owners = api_response.to_dict().get("results", [])

        # Filter owners by team IDs
        filtered_owners = []
        for owner in all_owners:
            if owner.get("teams"):
                for team in owner["teams"]:
                    if team.get("id") in TEAM_IDS and team.get("primary") == True:
                        logger.info(
                            f"Owner {owner['first_name']} {owner['last_name']} belongs to team {team['id']}, adding to list"
                        )
                        filtered_owners.append(owner)
                        break

        return filtered_owners

    except OwnersApiException as e:
        from dags.utils.exceptions import OwnerRetrievalError
        raise OwnerRetrievalError(
            "Failed to fetch owners from HubSpot",
            task_id="get_owner_list_from_hubspot",
            error_details={
                "api_operation": "get_owners",
                "team_ids": TEAM_IDS,
                "api_exception_type": "OwnersApiException"
            },
            original_exception=e
        )
