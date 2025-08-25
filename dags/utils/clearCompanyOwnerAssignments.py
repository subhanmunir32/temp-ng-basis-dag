import os
import requests
import time
import json
from typing import List, Dict, Optional
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()


class HubSpotCompanyOwnerManager:
    def __init__(self, api_key: str):
        """
        Initialize the HubSpot API client

        Args:
            api_key: Your HubSpot API key or Private App access token
        """
        self.api_key = api_key
        self.base_url = "https://api.hubapi.com"
        self.headers = {
            "Authorization": f"Bearer {api_key}",
            "Content-Type": "application/json",
        }

    def get_team_owners(self, team_ids: List[str]) -> List[Dict]:
        """
        Get owners from specific teams (matching DAG logic)

        Args:
            team_ids: List of team IDs to get owners from

        Returns:
            List of owner dictionaries
        """
        try:
            url = f"{self.base_url}/crm/v3/owners"
            params = {"limit": 500, "archived": False}

            response = requests.get(url, headers=self.headers, params=params)
            response.raise_for_status()

            data = response.json()
            all_owners = data.get("results", [])

            print(f"Retrieved {len(all_owners)} total owners from HubSpot")

            # Filter owners by team IDs (matching DAG logic)
            filtered_owners = []
            for owner in all_owners:
                if owner.get("teams"):
                    for team in owner["teams"]:
                        if team.get("id") in team_ids and team.get("primary") == True:
                            print(
                                f"Owner {owner.get('firstName', '')} {owner.get('lastName', '')} belongs to team {team['id']}, adding to list"
                            )
                            filtered_owners.append(owner)
                            break

            return filtered_owners

        except requests.exceptions.RequestException as e:
            print(f"Error retrieving owners: {e}")
            return []

    def get_companies_with_filters(self, team_ids: List[str]) -> List[Dict]:
        """
        Retrieve companies using HubSpot search API with the same filters as the DAG
        Only gets owned companies that match the recycling criteria

        Args:
            team_ids: List of team IDs to filter owners by

        Returns:
            List of company dictionaries
        """
        # Get team owners first
        print("Getting team owners...")
        owners = self.get_team_owners(team_ids)
        owner_ids = [owner["id"] for owner in owners]

        if not owner_ids:
            print("No owners found for specified teams")
            return []

        print(f"Found {len(owner_ids)} owners from teams: {team_ids}")

        companies = []
        url = f"{self.base_url}/crm/v3/objects/companies/search"

        # Properties to retrieve
        properties = [
            "name",
            "hs_object_id",
            "hs_lead_status",
            "hubspot_owner_id",
            "stage",
            "sales_nurturing",
        ]

        # Search request with filters - only get owned companies that could be recycled
        search_request = {
            "filterGroups": [
                # Only owned companies (both Suspect and Prospect stages) with recycling criteria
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
                }
            ],
            "properties": properties,
            "limit": 200,
        }

        def fetch_all_results(search_req):
            """Helper function to handle pagination"""
            all_results = []
            after = None

            while True:
                if after:
                    search_req["after"] = after

                try:
                    response = requests.post(url, headers=self.headers, json=search_req)
                    response.raise_for_status()

                    data = response.json()
                    results = data.get("results", [])
                    all_results.extend(results)

                    print(f"Retrieved {len(all_results)} companies so far...")

                    # Check if there are more pages
                    paging = data.get("paging")
                    if paging and paging.get("next"):
                        after = paging["next"]["after"]
                    else:
                        break

                    # Rate limiting
                    time.sleep(0.1)

                except requests.exceptions.RequestException as e:
                    print(f"Error in search request: {e}")
                    break

            return all_results

        print("Fetching companies with recycling criteria...")
        companies = fetch_all_results(search_request)

        return companies

    def filter_suspect_companies(self, companies: List[Dict]) -> List[Dict]:
        """
        Filter to only companies in "Suspect" stage (these will become unowned and eligible for recycling)

        Args:
            companies: List of company dictionaries (already filtered by search API)

        Returns:
            List of companies in "Suspect" stage that will be cleared
        """
        suspect_companies = []

        for company in companies:
            properties = company.get("properties", {})
            stage = properties.get("stage")

            # Only clear owners from "Suspect" stage companies
            # (Prospect stage companies shouldn't be recycled)
            if stage == "Suspect":
                suspect_companies.append(company)

        return suspect_companies

    def unassign_owner_from_company(self, company_id: str) -> bool:
        """
        Unassign owner from a specific company

        Args:
            company_id: The HubSpot company ID

        Returns:
            True if successful, False otherwise
        """
        url = f"{self.base_url}/crm/v3/objects/companies/{company_id}"

        payload = {
            "properties": {"hubspot_owner_id": ""}  # Empty string removes the owner
        }

        try:
            response = requests.patch(url, headers=self.headers, json=payload)
            print(
                f"API Response for company {company_id}: Status {response.status_code}"
            )
            if response.status_code != 200:
                print(f"Response body: {response.text}")
            response.raise_for_status()
            return True

        except requests.exceptions.RequestException as e:
            print(f"Error unassigning owner from company {company_id}: {e}")
            if hasattr(e, "response") and e.response:
                print(f"Response status: {e.response.status_code}")
                print(f"Response body: {e.response.text}")
            return False

    def batch_unassign_owners(
        self, companies: List[Dict], batch_size: int = 10
    ) -> Dict[str, int]:
        """
        Unassign owners from multiple companies in batches

        Args:
            companies: List of companies to process
            batch_size: Number of companies to process per batch

        Returns:
            Dictionary with success and failure counts
        """
        results = {"success": 0, "failed": 0, "total": len(companies)}

        print(f"Starting to unassign owners from {len(companies)} companies...")

        for i in range(0, len(companies), batch_size):
            batch = companies[i : i + batch_size]

            for company in batch:
                company_id = company["id"]
                company_name = company.get("properties", {}).get("name", "Unknown")

                print(f"Processing company: {company_name} (ID: {company_id})")

                if self.unassign_owner_from_company(company_id):
                    results["success"] += 1
                    print(f"✓ Successfully unassigned owner from {company_name}")
                else:
                    results["failed"] += 1
                    print(f"✗ Failed to unassign owner from {company_name}")

                # Rate limiting
                time.sleep(0.1)

            print(
                f"Completed batch {i//batch_size + 1}. Progress: {min(i + batch_size, len(companies))}/{len(companies)}"
            )

            # Longer pause between batches
            time.sleep(1)

        return results

    def unassign_all_company_owners(
        self, dry_run: bool = True, team_ids: List[str] = None
    ) -> Dict[str, int]:
        """
        Main function to unassign owners from companies that match DAG recycling criteria

        Args:
            dry_run: If True, only shows what would be done without making changes
            team_ids: List of team IDs to target (defaults to test teams)

        Returns:
            Dictionary with operation results
        """
        if team_ids is None:
            team_ids = ["67817343", "67817346"]  # Default test team IDs

        print("Starting HubSpot company owner unassignment process...")
        print(f"Targeting teams: {team_ids}")

        # Step 1: Get companies with recycling criteria filters
        print("Step 1: Retrieving companies with recycling criteria...")
        all_companies = self.get_companies_with_filters(team_ids)
        print(f"Found {len(all_companies)} companies matching recycling criteria")

        # Step 2: Filter to only "Suspect" stage companies for clearing
        print("Step 2: Filtering to 'Suspect' stage companies only...")
        companies_to_clear = self.filter_suspect_companies(all_companies)
        print(f"Found {len(companies_to_clear)} 'Suspect' stage companies to clear")

        if not companies_to_clear:
            print("No 'Suspect' stage companies found to clear. Nothing to do.")
            return {"success": 0, "failed": 0, "total": 0}

        # Step 3: Show preview
        print("\nCompanies that will have owners unassigned (Suspect stage only):")
        for i, company in enumerate(companies_to_clear[:5]):  # Show first 5
            name = company.get("properties", {}).get("name", "Unknown")
            owner_id = company.get("properties", {}).get("hubspot_owner_id")
            stage = company.get("properties", {}).get("stage", "Unknown")
            lead_status = company.get("properties", {}).get("hs_lead_status", "Unknown")
            print(
                f"  {i+1}. {name} (Owner: {owner_id}, Stage: {stage}, Tier: {lead_status})"
            )

        if len(companies_to_clear) > 5:
            print(f"  ... and {len(companies_to_clear) - 5} more")

        if dry_run:
            print(
                f"\n[DRY RUN] Would unassign owners from {len(companies_to_clear)} companies"
            )
            return {"success": 0, "failed": 0, "total": len(companies_to_clear)}

        # Step 4: Confirm before proceeding
        confirm = input(
            f"\nAre you sure you want to unassign owners from {len(companies_to_clear)} companies? (yes/no): "
        )
        if confirm.lower() != "yes":
            print("Operation cancelled.")
            return {"success": 0, "failed": 0, "total": 0}

        # Step 5: Perform the unassignment
        print("\nStep 3: Unassigning owners...")
        results = self.batch_unassign_owners(companies_to_clear)

        # Step 6: Summary
        print(f"\n{'='*50}")
        print("OPERATION COMPLETE")
        print(f"{'='*50}")
        print(f"Total companies processed: {results['total']}")
        print(f"Successfully updated: {results['success']}")
        print(f"Failed: {results['failed']}")

        if results["failed"] > 0:
            print(f"Success rate: {(results['success']/results['total']*100):.1f}%")

        return results


def verify_cleared_companies(manager, team_ids: List[str] = None):
    """
    Verify that companies were actually cleared by checking their current state
    """
    if team_ids is None:
        team_ids = ["67817343", "67817346"]

    print("=== VERIFICATION: Checking current state of companies ===")

    # Get team owners and their IDs for comparison
    owners = manager.get_team_owners(team_ids)
    team_owner_ids = [owner["id"] for owner in owners]
    print(f"Team owner IDs: {team_owner_ids}")

    # Get all companies matching the original criteria
    all_companies = manager.get_companies_with_filters(team_ids)
    print(f"Found {len(all_companies)} companies total matching criteria")

    # Separate owned vs unowned and check if owners are team members
    owned_by_team = []
    owned_by_others = []
    unowned_companies = []

    for company in all_companies:
        props = company.get("properties", {})
        owner_id = props.get("hubspot_owner_id")

        if owner_id and owner_id.strip():
            if owner_id in team_owner_ids:
                owned_by_team.append(company)
            else:
                owned_by_others.append(company)
        else:
            unowned_companies.append(company)

    print(f"Companies owned by TEAM members: {len(owned_by_team)}")
    print(f"Companies owned by OTHER users: {len(owned_by_others)}")
    print(f"UNOWNED companies: {len(unowned_companies)}")

    # Show examples
    if owned_by_team:
        print("\nSample companies owned by TEAM members (should be cleared):")
        for i, company in enumerate(owned_by_team[:3]):
            props = company.get("properties", {})
            name = props.get("name", "Unknown")
            owner_id = props.get("hubspot_owner_id")
            stage = props.get("stage", "Unknown")
            print(f"  {i+1}. {name} (Owner: {owner_id}, Stage: {stage})")

    if owned_by_others:
        print("\nSample companies owned by OTHER users (not targeted for clearing):")
        for i, company in enumerate(owned_by_others[:3]):
            props = company.get("properties", {})
            name = props.get("name", "Unknown")
            owner_id = props.get("hubspot_owner_id")
            stage = props.get("stage", "Unknown")
            print(f"  {i+1}. {name} (Owner: {owner_id}, Stage: {stage})")

    if unowned_companies:
        print("\nSample UNOWNED companies (available for recycling):")
        for i, company in enumerate(unowned_companies[:3]):
            props = company.get("properties", {})
            name = props.get("name", "Unknown")
            stage = props.get("stage", "Unknown")
            tier = props.get("hs_lead_status", "Unknown")
            print(f"  {i+1}. {name} (Stage: {stage}, Tier: {tier})")

    # Show who owner 45711236 is
    print(f"\n=== DEBUGGING: Checking owner 45711236 ===")
    try:
        import requests

        url = f"{manager.base_url}/crm/v3/owners/45711236"
        response = requests.get(url, headers=manager.headers)
        if response.status_code == 200:
            owner_data = response.json()
            print(
                f"Owner 45711236 details: {owner_data.get('firstName', 'Unknown')} {owner_data.get('lastName', 'Unknown')}"
            )
            print(f"Owner teams: {owner_data.get('teams', [])}")
        else:
            print(f"Could not fetch owner 45711236: {response.status_code}")
    except Exception as e:
        print(f"Error fetching owner details: {e}")


def main():
    """
    Main function to run the script
    """
    # Configuration
    API_KEY = os.getenv(
        "HUBSPOT_LEAD_RECYCLING_V2_TOKEN"
    )  # Replace with your actual API key

    # Initialize the manager
    manager = HubSpotCompanyOwnerManager(API_KEY)

    # Verify current state
    verify_cleared_companies(manager)

    print("\n" + "=" * 50)
    print("RUNNING CLEARING OPERATION")
    print("=" * 50)

    # Run clearing operation on Suspect stage companies
    manager.unassign_all_company_owners(dry_run=False)


if __name__ == "__main__":
    main()
