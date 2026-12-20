"""Glue job: raw B3 Parquet -> refined Parquet + Data Catalog table.

Ship this file together with the `pipeline` package (`--extra-py-files`).
Resource names match the bucket and database already created for the project.
"""

import sys
from pathlib import Path

import pandas as pd
import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext

ROOT = Path(__file__).resolve().parents[1]
if (ROOT / "pipeline").is_dir() and str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.config import AWS_REGION, BUCKET_NAME, GLUE_DB_REFINED, GLUE_TABLE
from pipeline.refine import refine_quotes

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
sc = SparkContext()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

raw_path = f"s3://{BUCKET_NAME}/raw/b3_stocks/"
refined_path = f"s3://{BUCKET_NAME}/refined/b3_stocks/"

print(f"Reading {raw_path}")
raw_df = spark.read.parquet(raw_path)
refined = refine_quotes(raw_df.toPandas())
refined["data"] = pd.to_datetime(refined["data"])
spark_df = spark.createDataFrame(refined)

print(f"Writing {refined_path}")
spark_df.write.mode("overwrite").partitionBy("ano", "mes", "dia", "codigo_acao").parquet(refined_path)

glue_client = boto3.client("glue", region_name=AWS_REGION)
try:
    glue_client.create_database(DatabaseInput={"Name": GLUE_DB_REFINED})
except glue_client.exceptions.AlreadyExistsException:
    pass

table_input = {
    "Name": GLUE_TABLE,
    "TableType": "EXTERNAL_TABLE",
    "Parameters": {"classification": "parquet"},
    "StorageDescriptor": {
        "Location": refined_path,
        "InputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetInputFormat",
        "OutputFormat": "org.apache.hadoop.hive.ql.io.parquet.MapredParquetOutputFormat",
        "SerdeInfo": {
            "SerializationLibrary": "org.apache.hadoop.hive.ql.io.parquet.serde.ParquetHiveSerDe",
            "Parameters": {"serialization.format": "1"},
        },
        "Columns": [
            {"Name": "valor_abertura", "Type": "double"},
            {"Name": "valor_maximo", "Type": "double"},
            {"Name": "valor_minimo", "Type": "double"},
            {"Name": "valor_fechamento", "Type": "double"},
            {"Name": "volume_negociado", "Type": "bigint"},
            {"Name": "data", "Type": "date"},
            {"Name": "reference_date", "Type": "string"},
            {"Name": "media_movel_3d", "Type": "double"},
            {"Name": "volume_medio_historico", "Type": "double"},
            {"Name": "amplitude_valor", "Type": "double"},
        ],
    },
    "PartitionKeys": [
        {"Name": "ano", "Type": "string"},
        {"Name": "mes", "Type": "string"},
        {"Name": "dia", "Type": "string"},
        {"Name": "codigo_acao", "Type": "string"},
    ],
}

try:
    glue_client.create_table(DatabaseName=GLUE_DB_REFINED, TableInput=table_input)
except glue_client.exceptions.AlreadyExistsException:
    glue_client.update_table(DatabaseName=GLUE_DB_REFINED, TableInput=table_input)

try:
    spark.sql(f"MSCK REPAIR TABLE {GLUE_DB_REFINED}.{GLUE_TABLE}")
except Exception as exc:
    print(f"Run MSCK REPAIR TABLE in Athena to register partitions. ({exc})")

job.commit()
print("Job finished.")
