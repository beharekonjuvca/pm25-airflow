from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.email import EmailOperator
from airflow.utils.dates import days_ago
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta
import boto3, requests, os


AWS_ACCESS_KEY_ID = "add yours"
AWS_SECRET_ACCESS_KEY = "add yours"

S3_BUCKET = "cancer-mortality-datasets"
RAW_PREFIX = "raw/"
LOCAL_DATA_FOLDER = "/opt/airflow/dags/data_files"

def upload_to_s3(file_path, s3_key):
    """Uploads local file to S3 using hardcoded credentials"""
    s3 = boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY
    )
    s3.upload_file(file_path, S3_BUCKET, s3_key)
    print(f" Uploaded {file_path} → s3://{S3_BUCKET}/{s3_key}")

# =======================================
# WHO BREAST CANCER DATA (API FETCH)
# =======================================
def check_who_update():
    """Always fetch WHO data for testing."""
    return "fetch_who"  # can change to: if datetime.today().weekday() == 0 else "skip_who"

def fetch_who_data(**context):
    """Fetch WHO breast cancer mortality CSV from OWID."""
    url = "https://ourworldindata.org/grapher/breast-cancer-death-rate-in-women.csv"
    file_path = f"/tmp/breast_cancer_{datetime.today().strftime('%Y%m%d')}.csv"
    print(f" Fetching WHO data from {url}")

    resp = requests.get(url, timeout=(10, 20))
    resp.raise_for_status()

    with open(file_path, "wb") as f:
        f.write(resp.content)

    context['ti'].xcom_push(key='who_file', value=file_path)
    print(f" WHO CSV downloaded → {file_path}")

def upload_who_to_s3(**context):
    """Upload WHO CSV to S3."""
    file_path = context['ti'].xcom_pull(key='who_file')
    if not file_path:
        print("No WHO file downloaded → skipping upload")
        return
    key = RAW_PREFIX + f"breast_cancer/{os.path.basename(file_path)}"
    upload_to_s3(file_path, key)

# =======================================
# LOCAL DATA FILES: WEATHER + AIR POLLUTION
# =======================================
def upload_weather():
    """Upload weather.csv from local folder to S3."""
    file_path = os.path.join(LOCAL_DATA_FOLDER, "weather.csv")
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"{file_path} not found – place weather.csv in {LOCAL_DATA_FOLDER}")
    upload_to_s3(file_path, RAW_PREFIX + "weather/weather.csv")

def upload_air_pollution():
    """Upload air_pollution.csv from local folder to S3."""
    file_path = os.path.join(LOCAL_DATA_FOLDER, "air_pollution.csv")
    if not os.path.exists(file_path):
        raise FileNotFoundError(f"{file_path} not found – place air_pollution.csv in {LOCAL_DATA_FOLDER}")
    upload_to_s3(file_path, RAW_PREFIX + "air_pollution/air_pollution.csv")

# =======================================
# DEFAULT ARGS (Emails & Retries)
# =======================================
default_args = {
    "owner": "airflow",
    "email": ["puturemail@email.com"],
    "email_on_failure": True,                 # send email if ANY task fails
    "email_on_retry": False,
    "retries": 2,                             # retry twice before failing
    "retry_delay": timedelta(minutes=3)       # wait 3 minutes between retries
}

# =======================================
# DAG DEFINITION
# =======================================
with DAG(
    dag_id="ingestion_dag",
    default_args=default_args,
    start_date=days_ago(1),
    schedule_interval="@once",
    catchup=False,
    tags=["health", "weather", "air_pollution", "cancer"]
) as dag:

    start = EmptyOperator(task_id="start")
    end = EmptyOperator(task_id="end", trigger_rule=TriggerRule.NONE_FAILED)

    # WHO branch (API fetch)
    check_who = BranchPythonOperator(
        task_id="check_who_update",
        python_callable=check_who_update
    )
    fetch_who_task = PythonOperator(task_id="fetch_who", python_callable=fetch_who_data)
    skip_who = EmptyOperator(task_id="skip_who")
    upload_who_task = PythonOperator(task_id="upload_who_s3", python_callable=upload_who_to_s3)

    #Weather branch (manual upload)
    upload_weather_task = PythonOperator(
        task_id="upload_weather",
        python_callable=upload_weather
    )

    #Air Pollution branch (manual upload)
    upload_air_pollution_task = PythonOperator(
        task_id="upload_air_pollution",
        python_callable=upload_air_pollution
    )

    #Success email (sends only if EVERYTHING succeeds)
    success_email = EmailOperator(
        task_id="send_success_email",
        to="puturemail@email.com", 
        subject="Airflow DAG ingestion_dag finished successfully",
        html_content="<h3>🎉 All ingestion tasks completed successfully.</h3>",
        trigger_rule=TriggerRule.ALL_SUCCESS 
    )

    # DAG FLOW
    start >> check_who
    check_who >> fetch_who_task >> upload_who_task
    check_who >> skip_who

    start >> upload_weather_task
    start >> upload_air_pollution_task

    [upload_who_task, skip_who, upload_weather_task, upload_air_pollution_task] >> end >> success_email
