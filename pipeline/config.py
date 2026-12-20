import os

# Resource names keep the original spelling. They already exist in AWS.
BUCKET_NAME = os.environ.get("BUCKET_NAME", "challange-2-pipeline-batch-bovespa-datalake")
AWS_REGION = os.environ.get("AWS_REGION", "us-east-1")
GLUE_JOB_NAME = os.environ.get("GLUE_JOB_NAME", "challange-2-pipeline-batch-bovespa-glue-etl")
GLUE_CRAWLER_ROLE_ARN = os.environ.get(
    "GLUE_CRAWLER_ROLE_ARN",
    "arn:aws:iam::ACCOUNT_ID:role/challange-2-pipeline-batch-bovespa-glue",
)
GLUE_DB_RAW = "db_b3_stocks_raw"
GLUE_DB_REFINED = "db_b3_stocks"
GLUE_TABLE = "tb_b3_stocks"
CRAWLER_NAME = "crawler_raw_b3_stock_daily_update"
TICKERS = ["PETR4.SA", "VALE3.SA", "ITUB4.SA", "BBDC4.SA", "WEGE3.SA"]
