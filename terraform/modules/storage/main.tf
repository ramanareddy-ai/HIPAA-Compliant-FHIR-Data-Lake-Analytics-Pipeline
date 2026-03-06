locals {
  layers = ["bronze", "silver", "gold", "audit"]
}

# ─── S3 Buckets: Bronze / Silver / Gold / Audit ───────────────────────────────
resource "aws_s3_bucket" "layers" {
  for_each = toset(local.layers)

  bucket        = "hipaa-lakehouse-${each.key}-${var.environment}"
  force_destroy = var.environment != "prod"

  tags = {
    Name           = "hipaa-lakehouse-${each.key}"
    DataLayer      = title(each.key)
    Classification = each.key == "gold" ? "Deidentified" : "PHI"
  }
}

# Versioning - required for HIPAA audit trail
resource "aws_s3_bucket_versioning" "layers" {
  for_each = aws_s3_bucket.layers
  bucket   = each.value.id

  versioning_configuration { status = "Enabled" }
}

# Server-side encryption with KMS (HIPAA §164.312(a)(2)(iv))
resource "aws_s3_bucket_server_side_encryption_configuration" "layers" {
  for_each = aws_s3_bucket.layers
  bucket   = each.value.id

  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm     = "aws:kms"
      kms_master_key_id = var.kms_key_arn
    }
    bucket_key_enabled = true  # reduces KMS API costs ~99%
  }
}

# Block ALL public access (HIPAA §164.312(e)(2)(i))
resource "aws_s3_bucket_public_access_block" "layers" {
  for_each = aws_s3_bucket.layers
  bucket   = each.value.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# Enforce TLS-only access
resource "aws_s3_bucket_policy" "enforce_tls" {
  for_each = aws_s3_bucket.layers
  bucket   = each.value.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "DenyNonSSL"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:*"
        Resource  = ["${each.value.arn}", "${each.value.arn}/*"]
        Condition = { Bool = { "aws:SecureTransport" = "false" } }
      },
      {
        Sid       = "DenyUnencryptedObjectUploads"
        Effect    = "Deny"
        Principal = "*"
        Action    = "s3:PutObject"
        Resource  = "${each.value.arn}/*"
        Condition = {
          StringNotEquals = { "s3:x-amz-server-side-encryption" = "aws:kms" }
        }
      }
    ]
  })
}

# Intelligent tiering for cost optimization
resource "aws_s3_bucket_intelligent_tiering_configuration" "bronze" {
  bucket = aws_s3_bucket.layers["bronze"].id
  name   = "bronze-tiering"

  tiering {
    access_tier = "DEEP_ARCHIVE_ACCESS"
    days        = 180
  }
  tiering {
    access_tier = "ARCHIVE_ACCESS"
    days        = 90
  }
}

# Lifecycle rules (HIPAA: 7-year retention minimum)
resource "aws_s3_bucket_lifecycle_configuration" "layers" {
  for_each = aws_s3_bucket.layers
  bucket   = each.value.id

  rule {
    id     = "hipaa-retention"
    status = "Enabled"

    expiration {
      days = 2557  # 7 years
    }

    noncurrent_version_expiration {
      noncurrent_days = 90
    }

    abort_incomplete_multipart_upload {
      days_after_initiation = 7
    }
  }
}

# S3 Event Notifications → SNS for audit events
resource "aws_s3_bucket_notification" "phi_access" {
  for_each = {
    for k, v in aws_s3_bucket.layers : k => v
    if k != "audit"
  }
  bucket = each.value.id

  topic {
    topic_arn     = aws_sns_topic.phi_access_alerts.arn
    events        = ["s3:ObjectRemoved:*", "s3:ObjectAcl:Put"]
    filter_suffix = ".parquet"
  }
}

resource "aws_sns_topic" "phi_access_alerts" {
  name              = "hipaa-phi-access-alerts-${var.environment}"
  kms_master_key_id = var.kms_key_arn

  tags = { Name = "hipaa-phi-alerts", Compliance = "HIPAA-§164.312(b)" }
}

# Access logging for each bucket
resource "aws_s3_bucket_logging" "layers" {
  for_each = {
    for k, v in aws_s3_bucket.layers : k => v
    if k != "audit"
  }
  bucket = each.value.id

  target_bucket = aws_s3_bucket.layers["audit"].id
  target_prefix = "s3-access-logs/${each.key}/"
}
