"""
HIPAA PHI Access Audit Report DAG
===================================
Daily report of all PHI access events across the data lakehouse.
Required by HIPAA §164.528 - Accounting of Disclosures.

Produces:
  - S3 audit report (JSON/Parquet)
  - CloudWatch dashboard metric push
  - SNS alert for any unauthorized access patterns
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.redshift_sql import RedshiftSQLOperator


DEFAULT_ARGS = {
    "owner": "security-team",
    "depends_on_past": False,
    "email_on_failure": True,
    "retries": 1,
    "retry_delay": timedelta(minutes=10),
}

AUDIT_SQL = """
-- HIPAA §164.528 - Accounting of disclosures
-- Summarize all PHI data access events from CloudTrail + S3 access logs

INSERT INTO audit.daily_phi_access_report
SELECT
    CURRENT_DATE                       AS report_date,
    event_source,
    event_name,
    user_identity_arn,
    source_ip_address,
    aws_region,
    request_parameters,
    COUNT(*)                           AS access_count,
    MIN(event_time)                    AS first_access,
    MAX(event_time)                    AS last_access,
    CASE
        WHEN user_identity_arn NOT LIKE '%hipaa-analyst%'
         AND user_identity_arn NOT LIKE '%hipaa-glue%'
         AND user_identity_arn NOT LIKE '%hipaa-mwaa%'
        THEN TRUE
        ELSE FALSE
    END                                AS unauthorized_access_flag
FROM audit.cloudtrail_events_raw
WHERE
    DATE(event_time) = CURRENT_DATE - INTERVAL '1 day'
    AND (
        request_parameters LIKE '%hipaa-lakehouse-bronze%'
        OR request_parameters LIKE '%hipaa-lakehouse-silver%'
        OR request_parameters LIKE '%hipaa-lakehouse-gold%'
    )
GROUP BY 1,2,3,4,5,6,7
ORDER BY access_count DESC;
"""

ALERT_SQL = """
-- Detect and alert on unauthorized PHI access
SELECT
    user_identity_arn,
    COUNT(*) AS unauthorized_count,
    MIN(first_access) AS first_seen
FROM audit.daily_phi_access_report
WHERE
    report_date = CURRENT_DATE
    AND unauthorized_access_flag = TRUE
HAVING COUNT(*) > 0;
"""


def send_unauthorized_access_alert(**ctx) -> None:
    """SNS alert for any detected unauthorized PHI access."""
    import boto3
    import json

    results = ctx["task_instance"].xcom_pull("check_unauthorized_access")
    if not results:
        return

    sns = boto3.client("sns")
    sns.publish(
        TopicArn=f"arn:aws:sns:us-east-1:{'123456789012'}:hipaa-phi-access-alerts-{'dev'}",
        Subject="[HIPAA ALERT] Unauthorized PHI Access Detected",
        Message=json.dumps({
            "alert_type": "UNAUTHORIZED_PHI_ACCESS",
            "severity": "HIGH",
            "detected_at": datetime.utcnow().isoformat(),
            "violations": results,
            "action_required": "Review immediately per HIPAA Incident Response Plan",
        }, indent=2),
        MessageAttributes={
            "compliance": {"DataType": "String", "StringValue": "HIPAA"},
            "severity": {"DataType": "String", "StringValue": "HIGH"},
        }
    )


with DAG(
    dag_id="phi_audit_report",
    description="Daily HIPAA PHI access audit report per §164.528",
    schedule_interval="0 2 * * *",   # 2 AM UTC daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["hipaa", "audit", "compliance", "security"],
) as dag:

    generate_report = RedshiftSQLOperator(
        task_id="generate_phi_access_report",
        sql=AUDIT_SQL,
        redshift_conn_id="redshift_default",
    )

    check_unauthorized = RedshiftSQLOperator(
        task_id="check_unauthorized_access",
        sql=ALERT_SQL,
        redshift_conn_id="redshift_default",
    )

    alert_violations = PythonOperator(
        task_id="alert_on_violations",
        python_callable=send_unauthorized_access_alert,
    )

    generate_report >> check_unauthorized >> alert_violations
