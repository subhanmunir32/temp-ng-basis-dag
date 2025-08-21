def get_companies_from_hubspot(**kwargs):
    """Fetch companies using HubSpot search API with filters"""
    logger = kwargs.get("logger")
    client = kwargs.get("client")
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

        # Search for all relevant companies using OR logic
        search_request = {
            "filterGroups": [
                # Filter group 1: Owned companies (both Suspect and Prospect stages)
                {
                    "filters": [
                        {
                            "propertyName": "hubspot_owner_id",
                            "operator": "IN",
                            "values": owner_ids,
                        },
                        {
                            "propertyName": "stage",
                            "operator": "IN",
                            "values": ["Suspect", "Prospect"],
                        },
                        {
                            "propertyName": "hs_lead_status",
                            "operator": "IN",
                            "values": ["Tier 1A", "Tier 1", "Tier 2"],
                        },
                        {
                            "propertyName": "sales_nurturing",
                            "operator": "NEQ",
                            "value": "true",
                        },
                    ]
                },
                # Filter group 2: Unowned companies (Suspect stage only for recycling)
                {
                    "filters": [
                        {
                            "propertyName": "hubspot_owner_id",
                            "operator": "NOT_HAS_PROPERTY",
                        },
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
                    ]
                },
            ],
            "properties": properties,
            "limit": 200,
        }

        logger.info("Fetching all relevant companies in single API call...")
        all_companies = fetch_all_results(search_request)
        logger.info(f"Retrieved {len(all_companies)} total companies")

        # Separate companies into owned and unowned based on owner criteria
        owned_companies = []
        unowned_companies = []

        for company in all_companies:
            props = company.get("properties", {})
            owner_id = props.get("hubspot_owner_id")
            stage = props.get("stage")

            # Check if company is owned by one of our team members
            if owner_id and owner_id in owner_ids:
                owned_companies.append(company)
            elif not owner_id and stage == "Suspect":
                logger.info(
                    f"Unowned Suspect company found: {props.get('name')} (ID: {company.get('id')}) (Owner ID: {owner_id})"
                )
                unowned_companies.append(company)

        logger.info(
            f"Found {len(owned_companies)} owned companies and {len(unowned_companies)} unowned companies"
        )

        return {
            "owners": owners,
            "owned_companies": owned_companies,
            "unowned_companies": unowned_companies,
        }

    except Exception as e:
        logger.error(f"Failed to fetch companies: {str(e)}")
        from dags.utils.exceptions import HubSpotAPIError

        raise HubSpotAPIError(
            "Failed to fetch companies from HubSpot",
            task_id="get_companies",
            error_details={
                "api_operation": "company_search",
                "properties_requested": (
                    len(properties) if "properties" in locals() else 0
                ),
                "owner_count": len(owner_ids) if "owner_ids" in locals() else 0,
            },
            original_exception=e,
        )
