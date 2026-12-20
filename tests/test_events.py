import json

import pytest

from pipeline.events import process_sqs_event


class ConcurrentRunsExceededException(Exception):
    pass


class GlueError(Exception):
    pass


class FakeGlue:
    def __init__(self, exc=None):
        self.exc = exc
        self.jobs = []
        self.exceptions = type(
            "Exceptions",
            (),
            {"ConcurrentRunsExceededException": ConcurrentRunsExceededException},
        )

    def start_job_run(self, JobName):
        self.jobs.append(JobName)
        if self.exc:
            raise self.exc
        return {"JobRunId": f"jr-{len(self.jobs)}"}


def sqs_event(body):
    return {"Records": [{"body": json.dumps(body)}]}


def test_starts_the_glue_job_for_each_uploaded_object():
    event = sqs_event(
        {"Records": [{"s3": {"bucket": {"name": "lake"}, "object": {"key": "raw/b3_stocks/a.parquet"}}}]}
    )
    glue = FakeGlue()
    runs = process_sqs_event(event, glue, "job-name")
    assert glue.jobs == ["job-name"]
    assert runs == [{"bucket": "lake", "key": "raw/b3_stocks/a.parquet", "run_id": "jr-1"}]


def test_ignores_the_s3_test_event():
    glue = FakeGlue()
    assert process_sqs_event(sqs_event({"Event": "s3:TestEvent"}), glue) == []
    assert glue.jobs == []


def test_skips_when_a_run_is_already_active():
    event = sqs_event(
        {"Records": [{"s3": {"bucket": {"name": "lake"}, "object": {"key": "raw/b3_stocks/a.parquet"}}}]}
    )
    glue = FakeGlue(exc=ConcurrentRunsExceededException())
    assert process_sqs_event(event, glue) == []


def test_retries_the_message_on_any_other_glue_error():
    event = sqs_event(
        {"Records": [{"s3": {"bucket": {"name": "lake"}, "object": {"key": "raw/b3_stocks/a.parquet"}}}]}
    )
    glue = FakeGlue(exc=GlueError("throttled"))
    with pytest.raises(GlueError):
        process_sqs_event(event, glue)
