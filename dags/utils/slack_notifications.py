from airflow.providers.slack.hooks.slack_webhook import SlackWebhookHook
import logging

logger = logging.getLogger(__name__)

def create_slack_callback(message, channel="#tech-alerts", username="Airflow Slack Alerts"):
    """
    Creates a Slack webhook notification callback with custom message
    
    Args:
        message (str): The message to send (can include Jinja templates)
        channel (str): Slack channel to send to
        username (str): Username for the bot
    
    Returns:
        Slack notification callback function
    """
    def slack_callback(context):
        try:
            logger.info(f"Sending Slack notification to {channel}")
            
            # Render the message template with Airflow context
            if '{{' in message and '}}' in message:
                # Simple template rendering for common variables
                rendered_message = message.replace('{{ dag.dag_id }}', context['dag'].dag_id)
                rendered_message = rendered_message.replace('{{ ti.task_id }}', context['task_instance'].task_id)
                rendered_message = rendered_message.replace('{{ ds }}', str(context.get('ds', 'Unknown')))
                if 'ti.log_url' in rendered_message:
                    log_url = context.get('task_instance', {}).log_url if hasattr(context.get('task_instance', {}), 'log_url') else 'N/A'
                    rendered_message = rendered_message.replace('{{ ti.log_url }}', str(log_url))
            else:
                rendered_message = message
            
            # Use SlackWebhookHook for webhook-based notifications
            slack_hook = SlackWebhookHook(
                slack_webhook_conn_id="Slack_Tech_Alerts_Webhook"
            )
            
            slack_hook.send(
                text=rendered_message,
                channel=channel,
                username=username
            )
            
            logger.info("Slack notification sent successfully")
            return True
            
        except Exception as e:
            logger.error(f"Failed to send Slack notification: {str(e)}")
            # Don't raise the exception - we don't want Slack failures to break the DAG
            return False
    
    # Give the function a proper name for Airflow
    slack_callback.__name__ = f"slack_notification_{channel.replace('#', '').replace('-', '_')}"
    return slack_callback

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