# ─── KMS Keys ─────────────────────────────────────────────────────────────────
# Primary PHI encryption key - HIPAA §164.312(a)(2)(iv)
resource "aws_kms_key" "phi" {
  description              = "HIPAA PHI encryption key - FHIR data lake ${var.environment}"
  deletion_window_in_days  = 30
  enable_key_rotation      = true   # NIST 800-111 / HIPAA best practice
  multi_region             = false

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "Enable IAM User Permissions"
        Effect = "Allow"
        Principal = { AWS = "arn:aws:iam::${var.aws_account_id}:root" }
        Action   = "kms:*"
        Resource = "*"
      },
      {
        Sid    = "Allow Glue Service"
        Effect = "Allow"
        Principal = { Service = "glue.amazonaws.com" }
        Action = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = "*"
      },
      {
        Sid    = "Allow Redshift"
        Effect = "Allow"
        Principal = { Service = "redshift.amazonaws.com" }
        Action = ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
        Resource = "*"
      }
    ]
  })

  tags = { Name = "hipaa-phi-key-${var.environment}", Classification = "PHI" }
}

resource "aws_kms_alias" "phi" {
  name          = "alias/hipaa-phi-${var.environment}"
  target_key_id = aws_kms_key.phi.key_id
}

# ─── CloudTrail (Audit Logging) ───────────────────────────────────────────────
# HIPAA §164.312(b) - Audit controls
resource "aws_cloudtrail" "hipaa_audit" {
  name                          = "hipaa-lakehouse-audit-${var.environment}"
  s3_bucket_name                = aws_s3_bucket.audit_trail.bucket
  include_global_service_events = true
  is_multi_region_trail         = true
  enable_log_file_validation    = true
  kms_key_id                    = aws_kms_key.phi.arn

  event_selector {
    read_write_type           = "All"
    include_management_events = true

    data_resource {
      type   = "AWS::S3::Object"
      values = ["arn:aws:s3:::hipaa-lakehouse-bronze-${var.environment}/"]
    }

    data_resource {
      type   = "AWS::S3::Object"
      values = ["arn:aws:s3:::hipaa-lakehouse-silver-${var.environment}/"]
    }

    data_resource {
      type   = "AWS::S3::Object"
      values = ["arn:aws:s3:::hipaa-lakehouse-gold-${var.environment}/"]
    }
  }

  tags = { Name = "hipaa-cloudtrail-${var.environment}", Compliance = "HIPAA-§164.312(b)" }
}

resource "aws_s3_bucket" "audit_trail" {
  bucket        = "hipaa-cloudtrail-${var.aws_account_id}-${var.environment}"
  force_destroy = false

  tags = { Name = "hipaa-audit-trail", Classification = "Audit" }
}

resource "aws_s3_bucket_policy" "audit_trail" {
  bucket = aws_s3_bucket.audit_trail.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid    = "AWSCloudTrailAclCheck"
        Effect = "Allow"
        Principal = { Service = "cloudtrail.amazonaws.com" }
        Action   = "s3:GetBucketAcl"
        Resource = aws_s3_bucket.audit_trail.arn
      },
      {
        Sid    = "AWSCloudTrailWrite"
        Effect = "Allow"
        Principal = { Service = "cloudtrail.amazonaws.com" }
        Action   = "s3:PutObject"
        Resource = "${aws_s3_bucket.audit_trail.arn}/AWSLogs/${var.aws_account_id}/*"
        Condition = {
          StringEquals = { "s3:x-amz-acl" = "bucket-owner-full-control" }
        }
      },
      {
        Sid    = "DenyNonSSL"
        Effect = "Deny"
        Principal = "*"
        Action   = "s3:*"
        Resource = ["${aws_s3_bucket.audit_trail.arn}", "${aws_s3_bucket.audit_trail.arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      }
    ]
  })
}

resource "aws_s3_bucket_versioning" "audit_trail" {
  bucket = aws_s3_bucket.audit_trail.id
  versioning_configuration { status = "Enabled" }
}

# ─── Cognito User Pool (OAuth 2.0) ────────────────────────────────────────────
# HIPAA §164.312(d) - Person or entity authentication
resource "aws_cognito_user_pool" "hipaa" {
  name = "hipaa-lakehouse-${var.environment}"

  password_policy {
    minimum_length                   = 14
    require_lowercase                = true
    require_numbers                  = true
    require_symbols                  = true
    require_uppercase                = true
    temporary_password_validity_days = 1
  }

  mfa_configuration = "ON"

  software_token_mfa_configuration {
    enabled = true
  }

  account_recovery_setting {
    recovery_mechanism {
      name     = "verified_email"
      priority = 1
    }
  }

  admin_create_user_config {
    allow_admin_create_user_only = true  # HIPAA: no self-registration
  }

  user_pool_add_ons {
    advanced_security_mode = "ENFORCED"
  }

  tags = { Name = "hipaa-cognito-${var.environment}", Compliance = "HIPAA-§164.312(d)" }
}

resource "aws_cognito_user_pool_client" "api_client" {
  name         = "hipaa-api-client-${var.environment}"
  user_pool_id = aws_cognito_user_pool.hipaa.id

  allowed_oauth_flows                  = ["client_credentials"]
  allowed_oauth_flows_user_pool_client = true
  allowed_oauth_scopes                 = ["hipaa-lakehouse/read", "hipaa-lakehouse/write"]
  generate_secret                      = true
  access_token_validity                = 1   # hours - short-lived tokens
  refresh_token_validity               = 1   # days
  id_token_validity                    = 1

  token_validity_units {
    access_token  = "hours"
    refresh_token = "days"
    id_token      = "hours"
  }
}

resource "aws_cognito_resource_server" "lakehouse" {
  identifier   = "hipaa-lakehouse"
  name         = "HIPAA Lakehouse API"
  user_pool_id = aws_cognito_user_pool.hipaa.id

  scope {
    scope_name        = "read"
    scope_description = "Read access to analytics data (Gold layer)"
  }

  scope {
    scope_name        = "write"
    scope_description = "Write access for data engineers"
  }
}

# ─── IAM Roles ────────────────────────────────────────────────────────────────
resource "aws_iam_role" "glue" {
  name = "hipaa-glue-role-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "glue.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "glue_service" {
  role       = aws_iam_role.glue.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole"
}

resource "aws_iam_role_policy" "glue_s3_kms" {
  name = "glue-s3-kms-phi"
  role = aws_iam_role.glue.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect = "Allow"
        Action = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"]
        Resource = [
          "arn:aws:s3:::hipaa-lakehouse-bronze-${var.environment}/*",
          "arn:aws:s3:::hipaa-lakehouse-silver-${var.environment}/*",
          "arn:aws:s3:::hipaa-lakehouse-gold-${var.environment}/*"
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey", "kms:DescribeKey"]
        Resource = aws_kms_key.phi.arn
      }
    ]
  })
}

resource "aws_iam_role" "redshift" {
  name = "hipaa-redshift-role-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "redshift.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy" "redshift_s3" {
  name = "redshift-s3-gold"
  role = aws_iam_role.redshift.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:ListBucket"]
        Resource = [
          "arn:aws:s3:::hipaa-lakehouse-gold-${var.environment}",
          "arn:aws:s3:::hipaa-lakehouse-gold-${var.environment}/*"
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:DescribeKey"]
        Resource = aws_kms_key.phi.arn
      }
    ]
  })
}

# ─── Lake Formation (Column-Level RBAC) ──────────────────────────────────────
resource "aws_lakeformation_data_lake_settings" "main" {
  admins = [var.admin_role_arn]
}

resource "aws_lakeformation_permissions" "analyst_gold" {
  principal = aws_iam_role.analyst.arn

  permissions = ["SELECT"]

  table {
    database_name = "hipaa_gold_${var.environment}"
    wildcard      = true
  }
}

resource "aws_lakeformation_permissions" "analyst_phi_column_exclude" {
  principal = aws_iam_role.analyst.arn

  permissions = ["SELECT"]

  table_with_columns {
    database_name = "hipaa_gold_${var.environment}"
    name          = "patient_analytics"
    excluded_column_names = [
      "patient_name", "date_of_birth", "ssn", "address",
      "phone", "email", "mrn", "insurance_id"
    ]
  }
}

resource "aws_iam_role" "analyst" {
  name = "hipaa-analyst-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "redshift.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

# ─── AWS Config (Compliance Monitoring) ───────────────────────────────────────
resource "aws_config_configuration_recorder" "hipaa" {
  name     = "hipaa-config-${var.environment}"
  role_arn = aws_iam_role.config.arn

  recording_group {
    all_supported                 = true
    include_global_resource_types = true
  }
}

resource "aws_iam_role" "config" {
  name = "hipaa-config-role-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "config.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "config_service" {
  role       = aws_iam_role.config.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWS_ConfigRole"
}
