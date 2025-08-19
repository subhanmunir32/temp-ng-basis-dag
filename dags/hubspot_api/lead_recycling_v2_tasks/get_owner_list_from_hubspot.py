import logging
from dags.utils.slack_notifications import create_slack_callback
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
        create_slack_callback(
            f"🔥 Lead Recycling V2 failed to fetch Hubspot Owners - Error: {str(e)}",
            "#tech-alerts",
        )
        raise
