from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
import logging

logger = logging.getLogger(__name__)


def create_slack_callback(
    message, channel="#tech-alerts", username="Airflow Slack Alerts"
):
    """
    Creates a Slack webhook notification callback with custom message

    Args:
        message (str): The message to send (can include Jinja templates)
        channel (str): Slack channel to send to
        username (str): Username for the bot

    Returns:
        Slack notification callback function
    """


def slack_callback(
    base_message, channel="#tech-alerts", username="Airflow Slack Alerts"
):
    """
    Creates a simple Slack notification callback that includes exception details.

    Args:
        base_message (str): Base message to send
        channel (str): Slack channel to send to
        username (str): Username for the bot

    Returns:
        Slack notification callback function
    """

    def callback(context):
        try:
            task_instance = context["task_instance"]

            # Build message with task details
            message_parts = [base_message]
            message_parts.append(f"*DAG*: {task_instance.dag_id}")
            message_parts.append(f"*Task*: {task_instance.task_id}")

            message_parts.append(f"*Execution Date*: {context.get('ds', 'Unknown')}")

            # Include exception details if available
            exception = context.get("exception")
            if exception:
                exception_str = str(exception)
                if exception_str and exception_str != "None":
                    message_parts.append(f"*Error*: {exception_str}")
                else:
                    message_parts.append(
                        "*Status*: Task failed - no exception details available"
                    )
            else:
                message_parts.append("*Status*: Task failed - no exception in context")

            # Send to Slack
            slack_hook = SlackWebhookHook(
                slack_webhook_conn_id="Slack_Tech_Alerts_Webhook"
            )

            slack_hook.send(
                text="\n".join(message_parts), channel=channel, username=username
            )

            logger.info("Enhanced Slack notification sent successfully")
            return True

        except Exception as e:
            logger.error(f"Failed to send enhanced Slack notification: {str(e)}")
            return False

    callback.__name__ = (
        f"enhanced_slack_notification_{channel.replace('#', '').replace('-', '_')}"
    )
    return callback


# # Predefined templates for common use cases
# FAILURE_TEMPLATE = """🚨 *DAG Failed*
# *DAG*: {{ dag.dag_id }}
# *Task*: {{ ti.task_id }}
# *Execution Date*: {{ ds }}
# *Log URL*: {{ ti.log_url }}"""

# SUCCESS_TEMPLATE = """✅ *DAG Succeeded*
# *DAG*: {{ dag.dag_id }}
# *Execution Date*: {{ ds }}"""

# def create_failure_callback(custom_message=None, channel="#tech-alerts"):
#     message = custom_message or FAILURE_TEMPLATE
#     logger.info(f"Creating failure callback with message: {message[:50]}...")
#     return create_slack_callback(message, channel)

# def create_success_callback(custom_message=None, channel="#tech-alerts"):
#     message = custom_message or SUCCESS_TEMPLATE
#     logger.info(f"Creating success callback with message: {message[:50]}...")
#     return create_slack_callback(message, channel)
