"""Start the refined Glue job from an S3 notification delivered by SQS."""

import json

from pipeline.config import GLUE_JOB_NAME


def process_sqs_event(event, glue_client, job_name=GLUE_JOB_NAME):
    """Start one Glue run per notified object.

    A concurrent-run error is ignored: the job already in flight reads the whole
    raw prefix, so the new file is included. Any other Glue error is raised and
    SQS retries the message.
    """
    runs = []
    for sqs_record in event.get("Records", []):
        body = json.loads(sqs_record["body"])
        if body.get("Event") == "s3:TestEvent":
            continue
        for s3_record in body.get("Records", []):
            bucket = s3_record["s3"]["bucket"]["name"]
            key = s3_record["s3"]["object"]["key"]
            try:
                response = glue_client.start_job_run(JobName=job_name)
            except glue_client.exceptions.ConcurrentRunsExceededException:
                continue
            runs.append({"bucket": bucket, "key": key, "run_id": response["JobRunId"]})
    return runs
