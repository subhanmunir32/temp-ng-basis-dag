"""
DAG to refresh the arcadia.mv_detailed_statement and _market_.utility_mapped_day_ahead_lmp_mv materialized views
"""
from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.postgres.operators.postgres import PostgresOperator

# Default arguments for the DAG
default_args = {
    'owner': 'badlard',
    'depends_on_past': False,
    'email': ['brett.adlard@energycx.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'max_active_runs': 1,
    'execution_timeout': timedelta(hours=3),
}

# Create the DAG
with DAG(
    'refresh_mv_on_two_databases',
    default_args=default_args,
    description='Refresh materialized views on both staging and prod',
    schedule_interval='0 7 * * *',  # daily at 1am CST (7am UTC)
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['materialized_view', 'refresh'],
    concurrency=1,
) as dag:

    refresh_view_staging = PostgresOperator(
        task_id='refresh_view_staging',
        postgres_conn_id='postgres_staging',
        sql="REFRESH MATERIALIZED VIEW CONCURRENTLY arcadia.mv_detailed_statement;",
    )

    refresh_view_prod = PostgresOperator(
        task_id='refresh_view_prod',
        postgres_conn_id='postgres_prod',
        sql="REFRESH MATERIALIZED VIEW CONCURRENTLY arcadia.mv_detailed_statement;",
    )

    refresh_utility_mv = PostgresOperator(
        task_id='refresh_utility_mv',
        postgres_conn_id='postgres_prod',
        sql="REFRESH MATERIALIZED VIEW _market_.utility_mapped_day_ahead_lmp_mv;",
    )

    # Define task dependencies
    refresh_view_staging >> refresh_view_prod >> refresh_utility_mv