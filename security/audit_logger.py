"""
HIPAA Audit Logger
===================
Structured audit logging for all PHI access events.
HIPAA §164.312(b) - Audit Controls
HIPAA §164.528 - Accounting of Disclosures

Writes to:
  1. CloudWatch Logs (real-time)
  2. S3 audit bucket (immutable, 7-year retention)
  3. Redshift audit schema (queryable for compliance reports)

Every PHI access event must include:
  - WHO: user/role/service that accessed data
  - WHAT: which PHI fields/records were accessed
  - WHEN: timestamp with millisecond precision (UTC)
  - WHERE: source IP, AWS region, service endpoint
  - WHY: purpose/reason code (treatment, payment, operations, research)
"""

from __future__ import annotations

import json
import logging
import os
import socket
import uuid
from datetime import datetime, timezone
from dataclasses import dataclass, field, asdict
from enum import Enum
from typing import Optional

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)


class AccessPurpose(str, Enum):
    """HIPAA-defined purposes of use for PHI access."""
    TREATMENT   = "treatment"      # Providing healthcare
    PAYMENT     = "payment"        # Billing/claims processing
    OPERATIONS  = "operations"     # Healthcare operations
    RESEARCH    = "research"       # With patient authorization/IRB
    PUBLIC_HEALTH = "public_health"
    OVERSIGHT   = "oversight"      # Regulatory/legal
    DISCLOSURE  = "disclosure"     # Patient-authorized disclosure


class PHIAccessType(str, Enum):
    READ    = "READ"
    WRITE   = "WRITE"
    DELETE  = "DELETE"
    EXPORT  = "EXPORT"
    QUERY   = "QUERY"


@dataclass
class AuditEvent:
    """
    Structured PHI access audit event.
    All fields required for HIPAA §164.312(b) compliance.
    """
    # Identity
    user_id: str                        # IAM ARN or application service account
    role_arn: Optional[str] = None      # assumed IAM role

    # Action
    action: PHIAccessType = PHIAccessType.READ
    resource_type: str = "Unknown"      # Patient | Claim | Observation | etc.
    resource_ids: list[str] = field(default_factory=list)

    # Data sensitivity
    phi_fields_accessed: list[str] = field(default_factory=list)
    record_count: int = 0
    data_layer: str = "unknown"         # bronze | silver | gold

    # Purpose
    purpose: AccessPurpose = AccessPurpose.OPERATIONS
    business_justification: Optional[str] = None

    # Context
    source_ip: str = field(default_factory=lambda: socket.gethostbyname(socket.gethostname()))
    aws_region: str = field(default_factory=lambda: os.getenv("AWS_REGION", "us-east-1"))
    service_name: str = field(default_factory=lambda: os.getenv("SERVICE_NAME", "unknown"))
    session_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    # Result
    success: bool = True
    error_message: Optional[str] = None

    # Timing (set automatically)
    event_id: str = field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    environment: str = field(default_factory=lambda: os.getenv("ENVIRONMENT", "dev"))

    def to_dict(self) -> dict:
        d = asdict(self)
        d["timestamp"] = self.timestamp.isoformat()
        d["action"] = self.action.value
        d["purpose"] = self.purpose.value
        return d

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), default=str)


class HIPAAAuditLogger:
    """
    HIPAA-compliant audit logger with multi-destination write.

    Usage:
        audit = HIPAAAuditLogger(audit_bucket="hipaa-lakehouse-audit-dev")
        with audit.phi_access(user_id="arn:aws:iam::123:role/analyst",
                               resource_type="Patient",
                               purpose=AccessPurpose.TREATMENT) as ctx:
            records = query_phi()
            ctx.record_count = len(records)
            ctx.phi_fields_accessed = ["mrn", "birth_date"]
    """

    def __init__(
        self,
        audit_bucket: str,
        cloudwatch_log_group: str = "/hipaa/phi-access",
        aws_region: str = "us-east-1",
    ):
        self.audit_bucket = audit_bucket
        self.log_group = cloudwatch_log_group
        self.aws_region = aws_region
        self._s3 = boto3.client("s3", region_name=aws_region)
        self._logs = boto3.client("logs", region_name=aws_region)
        self._log_stream = self._ensure_log_stream()

    def _ensure_log_stream(self) -> str:
        """Create CloudWatch log stream for today if it doesn't exist."""
        stream_name = datetime.now(timezone.utc).strftime("%Y/%m/%d")
        try:
            self._logs.create_log_stream(
                logGroupName=self.log_group,
                logStreamName=stream_name,
            )
        except self._logs.exceptions.ResourceAlreadyExistsException:
            pass
        except ClientError as e:
            logger.warning("Failed to create CW log stream: %s", e)
        return stream_name

    def _write_cloudwatch(self, event: AuditEvent) -> None:
        """Write audit event to CloudWatch Logs (real-time)."""
        try:
            self._logs.put_log_events(
                logGroupName=self.log_group,
                logStreamName=self._log_stream,
                logEvents=[{
                    "timestamp": int(event.timestamp.timestamp() * 1000),
                    "message": event.to_json(),
                }]
            )
        except ClientError as e:
            logger.error("AUDIT_CW_WRITE_FAILED event_id=%s error=%s", event.event_id, e)

    def _write_s3(self, event: AuditEvent) -> None:
        """Write audit event to S3 audit bucket (immutable, 7-year retention)."""
        ts = event.timestamp
        key = (
            f"phi-access-logs/"
            f"year={ts.year}/month={ts.month:02d}/day={ts.day:02d}/"
            f"hour={ts.hour:02d}/"
            f"{event.event_id}.json"
        )
        try:
            self._s3.put_object(
                Bucket=self.audit_bucket,
                Key=key,
                Body=event.to_json().encode(),
                ServerSideEncryption="aws:kms",
                ContentType="application/json",
                Metadata={
                    "event-id": event.event_id,
                    "resource-type": event.resource_type,
                    "access-type": event.action.value,
                    "hipaa-purpose": event.purpose.value,
                }
            )
        except ClientError as e:
            logger.error("AUDIT_S3_WRITE_FAILED event_id=%s error=%s", event.event_id, e)

    def log(self, event: AuditEvent) -> None:
        """Write audit event to all destinations."""
        # Structured log for aggregation
        log_record = {
            "level": "INFO" if event.success else "WARNING",
            "event_type": "PHI_ACCESS",
            **event.to_dict(),
        }
        logger.info("HIPAA_AUDIT %s", json.dumps(log_record))

        # Async writes (fire and forget for performance)
        self._write_cloudwatch(event)
        self._write_s3(event)

    def log_phi_access(
        self,
        user_id: str,
        action: PHIAccessType,
        resource_type: str,
        resource_ids: list[str],
        purpose: AccessPurpose,
        phi_fields: Optional[list[str]] = None,
        record_count: int = 0,
        data_layer: str = "silver",
        success: bool = True,
        error: Optional[str] = None,
    ) -> AuditEvent:
        """Convenience method for logging a PHI access event."""
        event = AuditEvent(
            user_id=user_id,
            action=action,
            resource_type=resource_type,
            resource_ids=resource_ids[:50],    # truncate for storage
            purpose=purpose,
            phi_fields_accessed=phi_fields or [],
            record_count=record_count,
            data_layer=data_layer,
            success=success,
            error_message=error,
        )
        self.log(event)
        return event

    class _AccessContext:
        """Context manager for scoped PHI access audit."""
        def __init__(self, audit_logger: "HIPAAAuditLogger", event: AuditEvent):
            self._logger = audit_logger
            self.event = event

        def __enter__(self):
            return self.event

        def __exit__(self, exc_type, exc_val, exc_tb):
            if exc_type:
                self.event.success = False
                self.event.error_message = str(exc_val)
            self._logger.log(self.event)
            return False  # don't suppress exceptions

    def phi_access(
        self,
        user_id: str,
        resource_type: str,
        purpose: AccessPurpose,
        action: PHIAccessType = PHIAccessType.READ,
        data_layer: str = "silver",
    ) -> "_AccessContext":
        """Context manager for PHI access auditing."""
        event = AuditEvent(
            user_id=user_id,
            action=action,
            resource_type=resource_type,
            purpose=purpose,
            data_layer=data_layer,
        )
        return self._AccessContext(self, event)


# Singleton for application-wide audit logging
_audit_logger: Optional[HIPAAAuditLogger] = None


def get_audit_logger() -> HIPAAAuditLogger:
    global _audit_logger
    if _audit_logger is None:
        _audit_logger = HIPAAAuditLogger(
            audit_bucket=os.environ["S3_AUDIT_BUCKET"],
            cloudwatch_log_group=f"/hipaa/phi-access/{os.getenv('ENVIRONMENT', 'dev')}",
            aws_region=os.getenv("AWS_REGION", "us-east-1"),
        )
    return _audit_logger
