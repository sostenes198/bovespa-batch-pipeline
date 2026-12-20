import json
import logging

import boto3

from pipeline.config import GLUE_JOB_NAME
from pipeline.events import process_sqs_event

logger = logging.getLogger()
logger.setLevel(logging.INFO)


def lambda_handler(event, context):
    glue_client = boto3.client("glue")
    logger.info("Processing SQS notifications for job %s", GLUE_JOB_NAME)
    runs = process_sqs_event(event, glue_client, GLUE_JOB_NAME)
    for run in runs:
        logger.info("Started %s for s3://%s/%s", run["run_id"], run["bucket"], run["key"])
    return {"statusCode": 200, "body": json.dumps("Ciclo de processamento concluído.")}
