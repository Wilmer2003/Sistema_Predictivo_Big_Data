"""Dispatch a versioned S3 IRA input to a running EMR cluster."""

import logging
import os
import re
import uuid
from urllib.parse import unquote_plus

import boto3
from botocore.config import Config

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
emr = boto3.client("emr", config=Config(retries={"total_max_attempts": 1}))
ARTIFACT_PREFIX = "scripts/ira-evento-v2"

CLIENT_STEP = """set -Eeuo pipefail
umask 077
artifacts=$1
export PIPELINE_ENV=aws SPARK_MASTER=yarn
export PIPELINE_RUN_ID="$2" PIPELINE_CONFIG_FILE="$3" S3_BUCKET="$4" AWS_REGION="$5"
export PYSPARK_PYTHON="$6" PYSPARK_DRIVER_PYTHON="$6"
shift 6
if [[ ! -x "$PYSPARK_PYTHON" || ! -r "$PIPELINE_CONFIG_FILE" || ! -s "$PIPELINE_CONFIG_FILE" ]]; then
    printf 'El usuario del step (%s) necesita el Python y el archivo privado del driver.\\n' "$(id -un)" >&2
    exit 1
fi
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
aws s3 cp "$artifacts/run_pipeline.py" "$work/run_pipeline.py" --region "$AWS_REGION" --only-show-errors
aws s3 cp "$artifacts/src.zip" "$work/src.zip" --region "$AWS_REGION" --only-show-errors
spark-submit --master yarn --deploy-mode client \\
    --conf "spark.pyspark.python=$PYSPARK_PYTHON" \\
    --conf "spark.pyspark.driver.python=$PYSPARK_DRIVER_PYTHON" \\
    --packages org.postgresql:postgresql:42.7.3 --py-files "$work/src.zip" \\
    "$work/run_pipeline.py" "$@"
"""


def find_cluster():
    name = os.environ["EMR_CLUSTER_NAME"]
    project = os.environ["EMR_PROJECT_TAG_VALUE"]
    active_states = ["WAITING", "RUNNING"]
    matches = []
    for page in emr.get_paginator("list_clusters").paginate(ClusterStates=active_states):
        for summary in page["Clusters"]:
            if summary["Name"] != name:
                continue
            cluster = emr.describe_cluster(ClusterId=summary["Id"])["Cluster"]
            tags = {tag["Key"]: tag.get("Value") for tag in cluster.get("Tags", [])}
            if cluster["Status"]["State"] in active_states and tags.get("Proyecto") == project:
                matches.append(cluster["Id"])
    if len(matches) != 1:
        raise RuntimeError(
            f"Se esperaba un EMR activo llamado {name} con Proyecto={project}. "
            f"Encontrados: {len(matches)}."
        )
    return matches[0]


def input_objects(event):
    bucket = os.environ["S3_BUCKET"]
    prefix = os.environ["IRA_INPUT_PREFIX"].rstrip("/") + "/"
    if prefix != "entrada/ira/":
        raise ValueError("IRA_INPUT_PREFIX debe ser entrada/ira/.")
    objects = set()
    for record in event.get("Records", []):
        if record.get("eventSource") != "aws:s3":
            continue
        if not record.get("eventName", "").startswith("ObjectCreated:"):
            continue
        notification = record["s3"]
        if notification["bucket"]["name"] != bucket:
            continue
        obj = notification["object"]
        key = unquote_plus(obj["key"])
        if not key.startswith(prefix) or not key.lower().endswith(".csv"):
            continue
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_. -]*", key[len(prefix):]):
            raise ValueError("El CSV debe estar directamente en entrada/ira/ y tener un nombre válido.")
        version_id = obj.get("versionId")
        if not version_id or version_id == "null":
            raise ValueError("El CSV de entrada requiere un versionId de S3.")
        objects.add((key, version_id))
    return sorted(objects)


def spark_args(key, version_id, run_id):
    bucket = os.environ["S3_BUCKET"]
    artifacts = f"s3://{bucket}/{ARTIFACT_PREFIX}"
    return [
        "bash", "-c", CLIENT_STEP, "ira-client",
        artifacts, run_id, os.environ["EMR_PIPELINE_CONFIG_FILE"],
        bucket, os.environ["AWS_REGION"], os.environ["EMR_PYTHON"],
        f"--ira-s3-key={key}",
        f"--ira-s3-version-id={version_id}",
        "--silver", "--gold", "--model", "--serving",
    ]


def lambda_handler(event, context):
    objects = input_objects(event)
    if not objects:
        return {"steps": []}

    cluster_id = find_cluster()
    steps = []
    for key, version_id in objects:
        run_id = uuid.uuid4().hex
        response = emr.add_job_flow_steps(
            JobFlowId=cluster_id,
            Steps=[{
                "Name": f"ira-{run_id}",
                "ActionOnFailure": "CONTINUE",
                "HadoopJarStep": {
                    "Jar": "command-runner.jar",
                    "Args": spark_args(key, version_id, run_id),
                },
            }],
        )
        step_id = response["StepIds"][0]
        logger.info("IRA cluster=%s step=%s run=%s", cluster_id, step_id, run_id)
        steps.append({"step_id": step_id, "run_id": run_id})
    return {"cluster_id": cluster_id, "steps": steps}
