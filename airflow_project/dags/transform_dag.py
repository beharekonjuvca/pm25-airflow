from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago
from airflow.utils.trigger_rule import TriggerRule
from datetime import timedelta


default_args = {
    "owner": "airflow",
    "email": ["addyours@gmail.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5)
}


with DAG(
    dag_id="dbt_transform_dag",
    default_args=default_args,
    description="DAG to run dbt models and transform WHO, Weather, and Air Pollution data",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["dbt", "transformation", "analytics"]
) as dag:

    start = EmptyOperator(task_id="start")

    
    run_dbt = BashOperator(
        task_id="run_dbt_models",
        bash_command="cd /opt/airflow/dags/dbt_project && dbt run"
    )

    
    test_dbt = BashOperator(
        task_id="test_dbt_models",
        bash_command="cd /opt/airflow/dags/dbt_project && dbt test",
        trigger_rule=TriggerRule.ALL_SUCCESS
    )

    end = EmptyOperator(task_id="end", trigger_rule=TriggerRule.NONE_FAILED)

 
    start >> run_dbt >> test_dbt >> end
