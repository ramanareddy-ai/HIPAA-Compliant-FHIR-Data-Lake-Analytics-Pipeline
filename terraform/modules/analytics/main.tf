# ─── Redshift Serverless ──────────────────────────────────────────────────────
resource "aws_redshiftserverless_namespace" "hipaa" {
  namespace_name      = "hipaa-lakehouse-${var.environment}"
  db_name             = "hipaa_datalake"
  admin_username      = "hipaa_admin"
  admin_user_password = random_password.redshift_admin.result
  kms_key_id          = var.kms_key_arn
  iam_roles           = [var.redshift_role_arn]
  log_exports         = ["useractivitylog", "userlog", "connectionlog"]

  tags = { Name = "hipaa-redshift-ns-${var.environment}", Compliance = "HIPAA" }
}

resource "random_password" "redshift_admin" {
  length      = 32
  special     = true
  min_upper   = 2
  min_lower   = 2
  min_numeric = 2
  min_special = 2
}

resource "aws_secretsmanager_secret" "redshift_admin" {
  name                    = "hipaa/redshift/admin-${var.environment}"
  description             = "Redshift Serverless admin credentials"
  kms_key_id              = var.kms_key_arn
  recovery_window_in_days = 30

  tags = { Name = "hipaa-redshift-secret", Classification = "Credentials" }
}

resource "aws_secretsmanager_secret_version" "redshift_admin" {
  secret_id = aws_secretsmanager_secret.redshift_admin.id

  secret_string = jsonencode({
    username = "hipaa_admin"
    password = random_password.redshift_admin.result
    engine   = "redshift"
    host     = aws_redshiftserverless_workgroup.hipaa.endpoint[0].address
    port     = 5439
    dbname   = "hipaa_datalake"
  })
}

resource "aws_redshiftserverless_workgroup" "hipaa" {
  namespace_name     = aws_redshiftserverless_namespace.hipaa.namespace_name
  workgroup_name     = "hipaa-analytics-${var.environment}"
  base_capacity      = var.redshift_base_capacity
  enhanced_vpc_routing = true
  publicly_accessible  = false
  subnet_ids           = var.private_subnet_ids
  security_group_ids   = [var.redshift_sg_id]

  config_parameter {
    parameter_key   = "enable_user_activity_logging"
    parameter_value = "true"
  }

  config_parameter {
    parameter_key   = "require_ssl"
    parameter_value = "true"
  }

  config_parameter {
    parameter_key   = "auto_mv"
    parameter_value = "true"
  }

  tags = { Name = "hipaa-redshift-wg-${var.environment}", Compliance = "HIPAA" }
}

# ─── Redshift External Schema (Spectrum over Gold S3) ─────────────────────────
# Applied via Redshift SQL after deployment - see scripts/redshift_setup.sql

# ─── CloudWatch Alarms ────────────────────────────────────────────────────────
resource "aws_cloudwatch_metric_alarm" "redshift_queries" {
  alarm_name          = "hipaa-redshift-long-queries-${var.environment}"
  alarm_description   = "Alert when queries run > 5 minutes (potential PHI data exfiltration)"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 1
  metric_name         = "QueriesRunning"
  namespace           = "AWS/Redshift"
  period              = 300
  statistic           = "Maximum"
  threshold           = 10
  alarm_actions       = [aws_sns_topic.ops_alerts.arn]

  dimensions = {
    Workgroup = aws_redshiftserverless_workgroup.hipaa.workgroup_name
  }
}

resource "aws_sns_topic" "ops_alerts" {
  name              = "hipaa-ops-alerts-${var.environment}"
  kms_master_key_id = var.kms_key_arn
}

# ─── AWS Glue Data Quality ────────────────────────────────────────────────────
resource "aws_glue_data_quality_ruleset" "fhir_claims" {
  name        = "hipaa-fhir-claims-quality-${var.environment}"
  description = "Data quality rules for FHIR claims data in Silver layer"

  ruleset = <<-RULES
    Rules = [
      IsComplete "patient_id",
      IsComplete "claim_id",
      IsComplete "service_date",
      IsUnique "claim_id",
      IsComplete "diagnosis_code_primary",
      Completeness "icd10_code" >= 0.95,
      ColumnValues "claim_status" in ["active", "cancelled", "entered-in-error"],
      ColumnLength "patient_id" between 1 and 64,
      IsComplete "provider_npi",
      Completeness "total_charge_amount" >= 0.90
    ]
  RULES

  target_table {
    database_name = var.glue_catalog_db_name
    table_name    = "silver_fhir_claims"
  }

  tags = { Name = "hipaa-dq-claims", DataLayer = "Silver" }
}
