import pandas as pd


def get_most_recent_owner(owner_history):
    """
    Parse owner_history string and return the most recent owner ID.

    Args:
        owner_history (str): History string that may contain owner IDs separated by delimiters

    Returns:
        str or None: Most recent owner ID, or None if history is empty/invalid
    """
    try:
        if not owner_history or pd.isna(owner_history):
            return None

        # Convert to string in case it's not already
        owner_history = str(owner_history)

        # Try different common delimiters
        for delimiter in [";", ",", "|", ":"]:
            if delimiter in owner_history:
                parts = owner_history.strip().split(delimiter)
                # Filter out empty parts and return the last non-empty one
                non_empty_parts = [part.strip() for part in parts if part.strip()]
                if non_empty_parts:
                    return non_empty_parts[-1]

        # If no delimiter found, return the whole string (single owner)
        return owner_history.strip() if owner_history.strip() else None
    except Exception:
        # If any error occurs, return None to be safe
        return None


def calculate_tier_needs(current_suspect_counts, target_percentages, target_total):
    """Calculate how many companies of each tier are needed to reach target percentages"""
    needs = {}

    for tier, percentage in target_percentages.items():
        target_count = int(target_total * percentage)
        current_count = current_suspect_counts.get(tier, 0)
        needs[tier] = max(0, target_count - current_count)

    return needs


def process_lead_recycling(**kwargs):
    """Main function to process tier-based lead recycling logic"""
    TARGET_SUSPECT_COMPANIES = kwargs.get("TARGET_SUSPECT_COMPANIES")
    TARGET_TIER_PERCENTAGES = kwargs.get("TARGET_TIER_PERCENTAGES")
    logger = kwargs.get("logger")

    try:
        logger.info("Starting tier-based lead recycling process")

        # Get data from previous task
        ti = kwargs["ti"]
        data = ti.xcom_pull(task_ids="get_companies")

        owners = data["owners"]
        owned_companies = data["owned_companies"]
        unowned_companies = data["unowned_companies"]

        logger.info(
            f"Processing {len(owners)} owners, {len(owned_companies)} owned companies, {len(unowned_companies)} unowned companies"
        )

        # Convert to DataFrames for easier processing
        df_owned = pd.DataFrame(
            [
                {
                    "id": comp["id"],
                    "owner_id": comp["properties"].get("hubspot_owner_id"),
                    "stage": comp["properties"].get("stage"),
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
        if not df_unowned.empty:
            logger.info(f"Total unowned companies before filtering: {len(df_unowned)}")
            df_unowned["notes_last_contacted"] = pd.to_datetime(
                df_unowned["notes_last_contacted"], errors="coerce", utc=True
            )
            cutoff_date = pd.Timestamp.now(tz="UTC") - pd.Timedelta(days=90)
            df_unowned_filtered = df_unowned[
                df_unowned["notes_last_contacted"] <= cutoff_date
            ]
            logger.info(f"Companies after 90-day filter: {len(df_unowned_filtered)}")

            # Log companies filtered out by date
            filtered_out_by_date = len(df_unowned) - len(df_unowned_filtered)
            logger.info(
                f"Companies filtered out by 90-day rule: {filtered_out_by_date}"
            )
        else:
            df_unowned_filtered = df_unowned.copy()

        # Log unique hs_lead_status values in filtered companies
        if not df_unowned_filtered.empty:
            unique_statuses = df_unowned_filtered["hs_lead_status"].value_counts()
            logger.info(
                f"hs_lead_status breakdown in filtered companies: {unique_statuses.to_dict()}"
            )

        # Create tier pools for assignment
        tier_pools = {}
        total_in_tiers = 0
        for tier in TARGET_TIER_PERCENTAGES.keys():
            tier_pools[tier] = df_unowned_filtered[
                df_unowned_filtered["hs_lead_status"] == tier
            ].copy()
            tier_count = len(tier_pools[tier])
            total_in_tiers += tier_count
            logger.info(f"Available {tier} companies for assignment: {tier_count}")

        # Log companies that don't match any target tier
        companies_not_in_tiers = len(df_unowned_filtered) - total_in_tiers
        if companies_not_in_tiers > 0:
            logger.info(
                f"Companies not matching target tiers: {companies_not_in_tiers}"
            )

            # Show what hs_lead_status values these companies have
            non_tier_companies = df_unowned_filtered[
                ~df_unowned_filtered["hs_lead_status"].isin(
                    TARGET_TIER_PERCENTAGES.keys()
                )
            ]
            if not non_tier_companies.empty:
                non_tier_statuses = non_tier_companies["hs_lead_status"].value_counts()
                logger.info(
                    f"Non-tier company hs_lead_status values: {non_tier_statuses.to_dict()}"
                )

        logger.info(
            f"Total companies available for assignment: {total_in_tiers} out of {len(df_unowned_filtered)} filtered companies"
        )

        # Process each owner
        assignments = []

        for owner in owners:
            owner_id = owner["id"]
            owner_name = (
                f"{owner.get('first_name', 'Unknown')} {owner.get('last_name', 'User')}"
            )

            logger.info(f"Processing {owner_name} (ID: {owner_id}) ")

            # Check if there are any owned companies at all
            if df_owned.empty:
                logger.info(
                    f"{owner_name} has no current companies, starting fresh (no owned companies in system)"
                )
                current_suspect_counts = {}
                current_suspect_total = 0
                current_prospect_total = 0
                pipeline_tier_counts = {}
                pipeline_total = 0
            else:
                # Get current companies for this owner
                owner_companies = df_owned[df_owned["owner_id"] == owner_id]

                # Check if owner has any companies
                if owner_companies.empty:
                    logger.info(
                        f"{owner_name} has no current companies, starting fresh"
                    )
                    current_suspect_counts = {}
                    current_suspect_total = 0
                    current_prospect_total = 0
                    pipeline_tier_counts = {}
                    pipeline_total = 0
                else:
                    # Count current Suspect companies by tier for assignment limits
                    suspect_companies = owner_companies[
                        owner_companies["stage"] == "Suspect"
                    ]
                    prospect_companies = owner_companies[
                        owner_companies["stage"] == "Prospect"
                    ]
                    current_suspect_counts = (
                        suspect_companies["hs_lead_status"].value_counts().to_dict()
                    )
                    current_suspect_total = len(suspect_companies)
                    current_prospect_total = len(prospect_companies)

                    # Count both Suspect and Prospect companies for tier percentage calculation
                    pipeline_companies = owner_companies[
                        owner_companies["stage"].isin(["Suspect", "Prospect"])
                    ]
                    pipeline_tier_counts = (
                        pipeline_companies["hs_lead_status"].value_counts().to_dict()
                    )
                    pipeline_total = len(pipeline_companies)

            logger.info(
                f"{owner_name} current Suspect companies: {current_suspect_total} total, breakdown: {current_suspect_counts}"
            )
            logger.info(
                f"{owner_name} current Prospect companies: {current_prospect_total} total,"
            )

            # Log pipeline totals (Suspect + Prospect) for tier percentage calculation
            if "pipeline_total" in locals():
                logger.info(
                    f"{owner_name} total pipeline companies (Suspect + Prospect): {pipeline_total}, breakdown: {pipeline_tier_counts}"
                )
            else:
                pipeline_tier_counts = {}
                pipeline_total = 0

            # Calculate current percentages based on entire pipeline (Suspect + Prospect)
            if pipeline_total > 0:
                current_percentages = {
                    tier: pipeline_tier_counts.get(tier, 0) / pipeline_total
                    for tier in TARGET_TIER_PERCENTAGES.keys()
                }
                logger.info(
                    f"{owner_name} current pipeline percentages (Suspect + Prospect): {current_percentages}"
                )
            else:
                current_percentages = {
                    tier: 0 for tier in TARGET_TIER_PERCENTAGES.keys()
                }

            # Calculate how many companies needed to reach target
            companies_needed = TARGET_SUSPECT_COMPANIES - current_suspect_total

            if companies_needed <= 0:
                logger.info(
                    f"{owner_name} already has {current_suspect_total} Suspect companies (target: {TARGET_SUSPECT_COMPANIES})"
                )
                continue

            logger.info(
                f"{owner_name} needs {companies_needed} more companies to reach {TARGET_SUSPECT_COMPANIES}"
            )

            # Calculate tier needs to balance portfolio
            tier_needs = calculate_tier_needs(
                current_suspect_counts,
                TARGET_TIER_PERCENTAGES,
                TARGET_SUSPECT_COMPANIES,
            )
            logger.info(f"{owner_name} tier needs: {tier_needs}")

            # Prioritize tier assignments based on current pipeline imbalance
            tier_priorities = []
            for tier in TARGET_TIER_PERCENTAGES.keys():
                # Use pipeline percentages (Suspect + Prospect) to determine priority
                current_pct = current_percentages.get(tier, 0)
                target_pct = TARGET_TIER_PERCENTAGES[tier]
                deficit = target_pct - current_pct
                tier_priorities.append((tier, deficit, tier_needs[tier]))

            # Sort by deficit (highest first) to prioritize under-represented tiers
            tier_priorities.sort(key=lambda x: x[1], reverse=True)

            # Assign companies based on priority and availability
            remaining_to_assign = companies_needed

            for tier, deficit, needed in tier_priorities:
                if remaining_to_assign <= 0 or needed <= 0:
                    continue

                # Create mask to exclude companies where current owner was the most recent owner
                tier_pools[tier]["most_recent_owner"] = tier_pools[tier][
                    "owner_history"
                ].apply(get_most_recent_owner)

                # Debug: Show filtering results
                total_in_tier = len(tier_pools[tier])
                excluded_by_recent_owner = len(
                    tier_pools[tier][
                        tier_pools[tier]["most_recent_owner"] == str(owner_id)
                    ]
                )
                logger.info(
                    f"Tier {tier}: {total_in_tier} total, {excluded_by_recent_owner} excluded (recent owner: {owner_id})"
                )

                available_pool = tier_pools[tier][
                    tier_pools[tier]["most_recent_owner"] != str(owner_id)
                ]

                # Assign up to the needed amount or remaining slots
                to_assign = min(needed, remaining_to_assign, len(available_pool))

                if to_assign > 0:
                    assigned_leads = available_pool.head(to_assign)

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

                    remaining_to_assign -= to_assign

                    logger.info(
                        f"Assigned {to_assign} {tier} companies to {owner_name} (deficit: {deficit:.2f})"
                    )

            # If we still need more companies, assign from any available tier
            if remaining_to_assign > 0:
                logger.info(
                    f"{owner_name} still needs {remaining_to_assign} companies, assigning from any available tier"
                )

                for tier in TARGET_TIER_PERCENTAGES.keys():
                    if remaining_to_assign <= 0:
                        break

                    # Use most recent owner logic for fallback assignment too
                    if "most_recent_owner" not in tier_pools[tier].columns:
                        tier_pools[tier]["most_recent_owner"] = tier_pools[tier][
                            "owner_history"
                        ].apply(get_most_recent_owner)

                    available_pool = tier_pools[tier][
                        tier_pools[tier]["most_recent_owner"] != str(owner_id)
                    ]

                    to_assign = min(remaining_to_assign, len(available_pool))

                    if to_assign > 0:
                        assigned_leads = available_pool.head(to_assign)

                        for _, lead in assigned_leads.iterrows():
                            assignments.append(
                                {
                                    "id": str(lead["id"]),
                                    "properties": {"hubspot_owner_id": str(owner_id)},
                                }
                            )

                        tier_pools[tier] = tier_pools[tier][
                            ~tier_pools[tier]["id"].isin(assigned_leads["id"])
                        ]

                        remaining_to_assign -= to_assign
                        logger.info(
                            f"Assigned additional {to_assign} {tier} companies to {owner_name}"
                        )

        logger.info(f"Total assignments: {len(assignments)}")

        if assignments:
            return {"assignments": assignments}
        else:
            logger.info("No assignments to make")

    except Exception as e:
        logger.error(f"Error in lead recycling process: {str(e)}")
        from dags.utils.exceptions import DataProcessingError

        raise DataProcessingError(
            "Lead recycling processing failed",
            task_id="process_recycling",
            error_details={
                "target_companies": TARGET_SUSPECT_COMPANIES,
                "tier_percentages": TARGET_TIER_PERCENTAGES,
                "processing_step": "company_assignment",
            },
            original_exception=e,
        )
