from hubspot.crm.companies import (
    BatchInputSimplePublicObjectBatchInput,
    ApiException as CompaniesApiException,
)
from dags.utils.slack_notifications import create_slack_callback


def batch_update_companies(**kwargs):
    """
    Update company owners in batches - Final DAG task

    Expected data format from upstream task:
    {
        "assignments": [
            {
                "id": "company_id",
                "properties": {"hubspot_owner_id": "owner_id", ...}
            },
            ...
        ]
    }
    """
    logger = kwargs.get("logger")
    ti = kwargs["ti"]
    client = kwargs.get("client")

    # Validate required dependencies
    if not logger:
        raise ValueError("Logger is required but not provided in kwargs")
    if not client:
        raise ValueError("HubSpot client is required but not provided in kwargs")

    try:
        # Pull data from upstream task
        logger.info("Pulling data from upstream task 'process_recycling'")
        data = ti.xcom_pull(task_ids="process_recycling")

        # Validate data structure
        if not data:
            logger.info(
                "No data received from upstream task 'process_recycling' - task completed successfully"
            )
            return

        if not isinstance(data, dict) or "assignments" not in data:
            raise ValueError(
                "Invalid data format: expected dict with 'assignments' key"
            )

        assignments = data["assignments"]

        if not isinstance(assignments, list):
            raise ValueError("Invalid assignments format: expected list")

        if not assignments:
            logger.info(
                "No company assignments to process - task completed successfully"
            )
            return

        # Validate assignment structure
        invalid_assignments = []
        for i, assignment in enumerate(assignments):
            print(f"Validating assignment {i + 1}/{len(assignments)}: {assignment}")
            if not isinstance(assignment, dict):
                invalid_assignments.append(f"Index {i}: not a dict")
                continue
            if "id" not in assignment:
                invalid_assignments.append(f"Index {i}: missing 'id' field")
                continue
            if "properties" not in assignment:
                invalid_assignments.append(f"Index {i}: missing 'properties' field")
                continue
            if not isinstance(assignment["properties"], dict):
                invalid_assignments.append(f"Index {i}: 'properties' must be a dict")

        if invalid_assignments:
            error_msg = f"Invalid assignment data: {'; '.join(invalid_assignments[:5])}"
            if len(invalid_assignments) > 5:
                error_msg += f" (and {len(invalid_assignments) - 5} more)"
            raise ValueError(error_msg)

        logger.info(f"Starting batch update for {len(assignments)} company assignments")

        # Process in batches
        batch_size = 100
        total_processed = 0

        for batch_num, i in enumerate(range(0, len(assignments), batch_size), 1):
            batch = assignments[i : i + batch_size]
            batch_start_idx = i + 1
            batch_end_idx = min(i + batch_size, len(assignments))

            logger.info(
                f"Processing batch {batch_num}: companies {batch_start_idx}-{batch_end_idx}"
            )

            try:
                # Prepare batch input
                inputs = []
                for assignment in batch:
                    try:
                        inputs.append(
                            {
                                "id": str(assignment["id"]),
                                "properties": assignment["properties"],
                            }
                        )
                    except Exception as e:
                        raise ValueError(
                            f"Failed to create input for company ID {assignment.get('id', 'unknown')}: {str(e)}"
                        )

                batch_input = BatchInputSimplePublicObjectBatchInput(inputs=inputs)

                # Make API call
                api_response = client.crm.companies.batch_api.update(
                    batch_input_simple_public_object_batch_input=batch_input
                )

                total_processed += len(batch)
                logger.info(
                    f"Batch {batch_num} completed successfully - {len(batch)} companies updated"
                )

            except Exception as e:
                error_msg = f"Batch {batch_num} failed (companies {batch_start_idx}-{batch_end_idx}): {str(e)}"
                logger.error(error_msg)
                raise Exception(error_msg)

        logger.info(
            f"All company assignments completed successfully - {total_processed}/{len(assignments)} companies updated"
        )

    except CompaniesApiException as e:
        error_msg = f"HubSpot API error updating companies: {str(e)}"
        logger.error(error_msg)
        create_slack_callback(
            f"🔥 Lead Recycling V2: Batch update failed - HubSpot API Error: {str(e)}",
            "#tech-alerts",
        )
        raise

    except ValueError as e:
        error_msg = f"Data validation error: {str(e)}"
        logger.error(error_msg)
        create_slack_callback(
            f"🔥 Lead Recycling V2: Batch update failed - Data Validation Error: {str(e)}",
            "#tech-alerts",
        )
        raise

    except Exception as e:
        error_msg = f"Unexpected error during batch update: {str(e)}"
        logger.error(error_msg)
        create_slack_callback(
            f"🔥 Lead Recycling V2: Batch update failed - Unexpected Error: {str(e)}",
            "#tech-alerts",
        )
        raise
