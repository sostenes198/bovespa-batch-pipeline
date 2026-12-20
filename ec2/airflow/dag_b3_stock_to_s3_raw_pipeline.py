import sys
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.exceptions import AirflowSkipException
from datetime import datetime, timedelta
import yfinance as yf
import boto3

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline.config import (  # noqa: E402
    AWS_REGION,
    BUCKET_NAME,
    CRAWLER_NAME,
    GLUE_CRAWLER_ROLE_ARN,
    GLUE_DB_RAW,
    TICKERS,
)
from pipeline.raw import transform_data  # noqa: E402

GLUE_DB_NAME = GLUE_DB_RAW
TICKER_LIST = TICKERS

AWS_TAGS = {
    "Project": "challange-2-pipeline-batch-bovespa",
    "ManagedBy": "Airflow"
}

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 12, 1),
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(seconds=30),
}


# --- ETL FUNCTIONS ---

def extract_data(tickers, execution_date):
    """Fetches stock data for a specific single day using Pandas/Yfinance."""
    print(f"--- EXTRACT: Fetching data for {execution_date} ---")

    dt_obj = datetime.strptime(execution_date, '%Y-%m-%d')
    next_day = (dt_obj + timedelta(days=1)).strftime('%Y-%m-%d')

    try:
        # Baixa os dados
        df = yf.download(
            tickers=tickers,
            start=execution_date,
            end=next_day,
            group_by='ticker',
            progress=False
        )
        return df
    except Exception as e:
        print(f"❌ Error connecting to yfinance: {e}")
        raise


def run_etl_process(**context):
    """Main wrapper function."""
    execution_date = context['ds']

    # 1. Extract
    df_raw = extract_data(TICKER_LIST, execution_date)

    # 2. Transform
    df_clean = transform_data(df_raw, execution_date)

    if df_clean is None:
        raise AirflowSkipException("No data found for this date.")

    # 3. Load to S3 (Usando Pandas mas forçando compatibilidade)
    s3_path = f"s3://{BUCKET_NAME}/raw/b3_stocks/"
    print(f"--- LOAD: Uploading to {s3_path} ---")

    # engine='pyarrow' é o padrão e mais rápido
    # index=False garante que não vamos salvar índices numéricos estranhos
    df_clean.to_parquet(
        s3_path,
        index=False,
        partition_cols=['reference_date'],
        compression='snappy'
    )
    print("✅ ETL Success.")


# --- INFRASTRUCTURE CHECK ---

def check_and_create_glue_resources():
    """Garante que o Database e Crawler existam antes de rodar."""
    glue_client = boto3.client('glue', region_name=AWS_REGION)

    try:
        glue_client.get_database(Name=GLUE_DB_NAME)
        print(f"✅ Database '{GLUE_DB_NAME}' already exists.")
    except glue_client.exceptions.EntityNotFoundException:
        print(f"⚠️ Creating Database '{GLUE_DB_NAME}'...")
        glue_client.create_database(
            DatabaseInput={'Name': GLUE_DB_NAME, 'Description': 'Database for Raw B3 Stocks'},
            Tags=AWS_TAGS
        )

    try:
        glue_client.get_crawler(Name=CRAWLER_NAME)
        print(f"✅ Crawler '{CRAWLER_NAME}' already exists.")
    except glue_client.exceptions.EntityNotFoundException:
        print(f"⚠️ Creating Crawler '{CRAWLER_NAME}'...")
        s3_target = f"s3://{BUCKET_NAME}/raw/b3_stocks/"
        glue_client.create_crawler(
            Name=CRAWLER_NAME,
            Role=GLUE_CRAWLER_ROLE_ARN,
            DatabaseName=GLUE_DB_NAME,
            Targets={'S3Targets': [{'Path': s3_target}]},
            TablePrefix="tb_",
            SchemaChangePolicy={'UpdateBehavior': 'UPDATE_IN_DATABASE', 'DeleteBehavior': 'DELETE_FROM_DATABASE'},
            Tags=AWS_TAGS
        )


# --- DAG DEFINITION ---

with DAG(
        'b3_stock_to_s3_raw_pipeline',
        default_args=default_args,
        description='Daily B3 Stocks ETL + Glue Infra',
        schedule_interval='0 22 * * *',
        catchup=False,
        max_active_runs=1,
        tags=['b3', 's3', 'raw'],
) as dag:
    task_setup_infra = PythonOperator(
        task_id='setup_glue_infrastructure',
        python_callable=check_and_create_glue_resources
    )

    task_etl = PythonOperator(
        task_id='etl_process_yfinance',
        python_callable=run_etl_process,
        provide_context=True
    )

    task_trigger_crawler = GlueCrawlerOperator(
        task_id='update_glue_catalog',
        config={'Name': CRAWLER_NAME},
        aws_conn_id='aws_default',
        region_name=AWS_REGION,
        wait_for_completion=True
    )

    task_setup_infra >> task_etl >> task_trigger_crawler