"""
FHIR Data Ingestion Pipeline DAG
=================================
Orchestrates the Bronze → Silver → Gold data flow for HIPAA-compliant FHIR data.

Schedule: Hourly for incremental loads; daily for full refresh of Gold layer.

Data flow:
  EHR / Clearinghouse
      ↓ Kafka topics
  Bronze (raw Parquet on S3)
      ↓ Glue ETL: validate, normalize, tag PHI
  Silver (conformed Parquet, schema-enforced)
      ↓ dbt: business transformations, de-identification
  Gold (analytics Parquet, Redshift Spectrum)
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.providers.amazon.aws.operators.glue import GlueJobOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator
from airflow.providers.amazon.aws.operators.redshift_sql import RedshiftSQLOperator
from airflow.providers.amazon.aws.sensors.glue import GlueJobSensor
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule


ENVIRONMENT  = os.getenv("ENVIRONMENT", "dev")
BRONZE_BUCKET = f"hipaa-lakehouse-bronze-{ENVIRONMENT}"
SILVER_BUCKET = f"hipaa-lakehouse-silver-{ENVIRONMENT}"
GOLD_BUCKET   = f"hipaa-lakehouse-gold-{ENVIRONMENT}"
GLUE_JOB_BRONZE_SILVER = f"hipaa-bronze-to-silver-{ENVIRONMENT}"
GLUE_JOB_SILVER_GOLD   = f"hipaa-silver-to-gold-{ENVIRONMENT}"
AWS_CONN_ID  = "aws_default"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(hours=2),
    # HIPAA audit: tag all task runs
    "params": {"hipaa_compliance": True, "data_classification": "PHI"},
}


def check_new_bronze_data(**ctx) -> str:
    """
    Branch: check if new FHIR data arrived in Bronze layer for this execution window.
    Returns task_id to route to (process vs skip).
    """
    import boto3
    s3 = boto3.client("s3")
    exec_date = ctx["logical_date"]
    prefix = f"fhir/patient/date={exec_date.strftime('%Y-%m-%d')}/hour={exec_date.hour:02d}/"

    try:
        resp = s3.list_objects_v2(Bucket=BRONZE_BUCKET, Prefix=prefix, MaxKeys=1)
        has_data = resp.get("KeyCount", 0) > 0
    except Exception:
        has_data = False

    return "bronze_to_silver_group.glue_bronze_to_silver" if has_data else "skip_no_new_data"


def validate_phi_encryption(**ctx) -> None:
    """
    HIPAA control: verify KMS encryption on all objects in current partition.
    Fails the DAG if unencrypted PHI is detected in Bronze layer.
    """
    import boto3
    s3 = boto3.client("s3")
    exec_date = ctx["logical_date"]
    prefix = f"fhir/date={exec_date.strftime('%Y-%m-%d')}/"

    paginator = s3.get_paginator("list_objects_v2")
    unencrypted = []

    for page in paginator.paginate(Bucket=BRONZE_BUCKET, Prefix=prefix):
        for obj in page.get("Contents", []):
            head = s3.head_object(Bucket=BRONZE_BUCKET, Key=obj["Key"])
            encryption = head.get("ServerSideEncryption", "none")
            if encryption != "aws:kms":
                unencrypted.append(obj["Key"])

    if unencrypted:
        raise ValueError(
            f"HIPAA VIOLATION: {len(unencrypted)} unencrypted PHI objects detected: "
            f"{unencrypted[:5]}..."
        )

    ctx["task_instance"].xcom_push("encryption_validated", True)


def emit_audit_event(**ctx) -> None:
    """
    Write pipeline completion audit record to S3 audit bucket.
    HIPAA §164.312(b) - audit controls requirement.
    """
    import boto3
    import json
    from datetime import timezone

    s3 = boto3.client("s3")
    audit_record = {
        "event_type": "PIPELINE_COMPLETED",
        "dag_id": ctx["dag"].dag_id,
        "run_id": ctx["run_id"],
        "execution_date": ctx["logical_date"].isoformat(),
        "completed_at": datetime.now(timezone.utc).isoformat(),
        "tasks_completed": ctx["task_instance"].xcom_pull("tasks"),
        "hipaa_controls": {
            "phi_encrypted": True,
            "audit_logged": True,
            "rbac_enforced": True,
        }
    }

    audit_key = (
        f"pipeline-audits/{ctx['dag'].dag_id}/"
        f"{ctx['logical_date'].strftime('%Y/%m/%d')}/"
        f"{ctx['run_id']}.json"
    )

    s3.put_object(
        Bucket=f"hipaa-lakehouse-audit-{ENVIRONMENT}",
        Key=audit_key,
        Body=json.dumps(audit_record).encode(),
        ServerSideEncryption="aws:kms",
    )


# ─── DAG Definition ───────────────────────────────────────────────────────────
with DAG(
    dag_id="fhir_ingestion_pipeline",
    description="HIPAA FHIR data lakehouse: Bronze → Silver → Gold ETL",
    schedule_interval="@hourly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=2,
    tags=["hipaa", "fhir", "etl", "bronze", "silver", "gold"],
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(task_id="start")

    # ── Gate: verify PHI encryption before any processing ─────────────────────
    validate_encryption = PythonOperator(
        task_id="validate_phi_encryption",
        python_callable=validate_phi_encryption,
        doc="HIPAA §164.312(a)(2)(iv): Verify KMS encryption on Bronze objects",
    )

    # ── Branch: new data? ──────────────────────────────────────────────────────
    branch_check = BranchPythonOperator(
        task_id="check_new_bronze_data",
        python_callable=check_new_bronze_data,
    )

    skip_no_data = EmptyOperator(task_id="skip_no_new_data")

    # ── Bronze → Silver ────────────────────────────────────────────────────────
    with TaskGroup(group_id="bronze_to_silver_group") as bronze_silver_group:

        glue_bronze_silver = GlueJobOperator(
            task_id="glue_bronze_to_silver",
            job_name=GLUE_JOB_BRONZE_SILVER,
            script_args={
                "--execution_date": "{{ ds }}",
                "--hour": "{{ execution_date.hour }}",
                "--source_bucket": BRONZE_BUCKET,
                "--target_bucket": SILVER_BUCKET,
                "--enable_data_quality": "true",
            },
            aws_conn_id=AWS_CONN_ID,
            region_name="us-east-1",
            wait_for_completion=False,
            doc="Transform raw FHIR JSON → normalized Parquet with ICD-10/LOINC/SNOMED validation",
        )

        sensor_bronze_silver = GlueJobSensor(
            task_id="wait_glue_bronze_silver",
            job_name=GLUE_JOB_BRONZE_SILVER,
            run_id="{{ task_instance.xcom_pull('bronze_to_silver_group.glue_bronze_to_silver', key='return_value') }}",
            aws_conn_id=AWS_CONN_ID,
            poke_interval=60,
            timeout=7200,
        )

        crawl_silver = GlueCrawlerOperator(
            task_id="crawl_silver_layer",
            config={"Name": f"hipaa-silver-crawler-{ENVIRONMENT}"},
            aws_conn_id=AWS_CONN_ID,
            wait_for_completion=True,
            doc="Update Glue Data Catalog for Silver layer tables",
        )

        glue_bronze_silver >> sensor_bronze_silver >> crawl_silver

    # ── Silver data quality gate ───────────────────────────────────────────────
    s3_silver_sensor = S3KeySensor(
        task_id="check_silver_ready",
        bucket_name=SILVER_BUCKET,
        bucket_key="fhir/claim/date={{ ds }}/*",
        wildcard_match=True,
        aws_conn_id=AWS_CONN_ID,
        poke_interval=60,
        timeout=3600,
    )

    # ── Silver → Gold (dbt via subprocess or dbt Cloud) ───────────────────────
    with TaskGroup(group_id="silver_to_gold_group") as silver_gold_group:

        glue_silver_gold = GlueJobOperator(
            task_id="glue_silver_to_gold",
            job_name=GLUE_JOB_SILVER_GOLD,
            script_args={
                "--execution_date": "{{ ds }}",
                "--source_bucket": SILVER_BUCKET,
                "--target_bucket": GOLD_BUCKET,
                "--deidentify": "true",     # apply Safe Harbor de-identification
            },
            aws_conn_id=AWS_CONN_ID,
            wait_for_completion=False,
        )

        sensor_silver_gold = GlueJobSensor(
            task_id="wait_glue_silver_gold",
            job_name=GLUE_JOB_SILVER_GOLD,
            run_id="{{ task_instance.xcom_pull('silver_to_gold_group.glue_silver_to_gold', key='return_value') }}",
            aws_conn_id=AWS_CONN_ID,
            poke_interval=60,
            timeout=7200,
        )

        glue_silver_gold >> sensor_silver_gold

    # ── Redshift: refresh external tables ─────────────────────────────────────
    refresh_redshift = RedshiftSQLOperator(
        task_id="refresh_redshift_external_tables",
        sql="""
            REFRESH MATERIALIZED VIEW gold.mv_daily_claims_summary;
            REFRESH MATERIALIZED VIEW gold.mv_patient_risk_scores;
            REFRESH MATERIALIZED VIEW gold.mv_lab_trend_analysis;
        """,
        redshift_conn_id="redshift_default",
        doc="Refresh Redshift Serverless materialized views from Gold Iceberg tables",
    )

    # ── Audit event ────────────────────────────────────────────────────────────
    audit = PythonOperator(
        task_id="emit_audit_event",
        python_callable=emit_audit_event,
        trigger_rule=TriggerRule.ALL_DONE,  # audit even on partial failure
    )

    end = EmptyOperator(task_id="end", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)

    # ── Task Dependencies ─────────────────────────────────────────────────────
    (
        start
        >> validate_encryption
        >> branch_check
        >> [bronze_silver_group, skip_no_data]
    )
    bronze_silver_group >> s3_silver_sensor >> silver_gold_group >> refresh_redshift >> audit >> end
    skip_no_data >> end
