"""Deploy the repo to AWS. GitHub Actions runs this on every merge to main.

  python deploy/deploy.py --bucket globalpartners-pipeline-dea

1. Uploads glue/*.py and dashboard/dashboard.py to s3://<bucket>/scripts/
2. Points each Glue job at its uploaded script (all other job settings stay the same)
3. Updates the Step Functions definition from orchestration/pipeline.asl.json
"""
import argparse
import pathlib

import boto3

REGION = "us-east-1"
ROOT = pathlib.Path(__file__).resolve().parents[1]
JOBS = {"globalpartners-ingest": "ingest_job.py",
        "globalpartners-clean": "clean_job.py",
        "globalpartners-metrics": "metrics_job.py"}
STATE_MACHINE = "globalpartners-pipeline"


def render_definition(bucket, topic_arn):
    text = (ROOT / "orchestration" / "pipeline.asl.json").read_text()
    return text.replace("${BUCKET}", bucket).replace("${TOPIC_ARN}", topic_arn)


def job_update(glue, job):
    """Copy the job's settings into the shape that UpdateJob accepts."""
    allowed = glue.meta.service_model.shape_for("JobUpdate").members
    update = {k: v for k, v in job.items() if k in allowed}
    if update.get("WorkerType"):
        update.pop("MaxCapacity", None)     # AWS rejects both together
    update.pop("AllocatedCapacity", None)
    return update


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bucket", required=True)
    bucket = ap.parse_args().bucket.replace("s3://", "").strip("/ ")
    s3, glue = boto3.client("s3", REGION), boto3.client("glue", REGION)
    sfn, sns = boto3.client("stepfunctions", REGION), boto3.client("sns", REGION)
    account = boto3.client("sts", REGION).get_caller_identity()["Account"]

    for job, script in JOBS.items():
        key = f"scripts/glue/{script}"
        s3.upload_file(str(ROOT / "glue" / script), bucket, key)
        update = job_update(glue, glue.get_job(JobName=job)["Job"])
        update["Command"]["ScriptLocation"] = f"s3://{bucket}/{key}"
        glue.update_job(JobName=job, JobUpdate=update)
        print(f"OK {job} -> s3://{bucket}/{key}")

    s3.upload_file(str(ROOT / "dashboard" / "dashboard.py"), bucket, "scripts/dashboard.py")
    print("OK dashboard.py uploaded (restart the dashboard server to use it)")

    topic = f"arn:aws:sns:{REGION}:{account}:globalpartners-alerts"
    arn = f"arn:aws:states:{REGION}:{account}:stateMachine:{STATE_MACHINE}"
    sfn.update_state_machine(stateMachineArn=arn, definition=render_definition(bucket, topic))
    print(f"OK {STATE_MACHINE} definition updated")


if __name__ == "__main__":
    main()
