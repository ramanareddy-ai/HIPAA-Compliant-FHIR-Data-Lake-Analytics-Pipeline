# ─── AWS MSK (Managed Kafka) ──────────────────────────────────────────────────
resource "aws_msk_cluster" "fhir_streaming" {
  cluster_name           = "hipaa-fhir-${var.environment}"
  kafka_version          = var.msk_kafka_version
  number_of_broker_nodes = var.msk_broker_count

  broker_node_group_info {
    instance_type   = var.msk_instance_type
    client_subnets  = slice(var.private_subnet_ids, 0, var.msk_broker_count)
    security_groups = [var.msk_security_group_id]

    storage_info {
      ebs_storage_info {
        volume_size = 100  # GB per broker
        provisioned_throughput {
          enabled           = true
          volume_throughput = 250
        }
      }
    }
  }

  # TLS encryption in transit (HIPAA §164.312(e)(1))
  encryption_info {
    encryption_in_transit {
      client_broker = "TLS"
      in_cluster    = true
    }
    encryption_at_rest {
      data_volume_kms_key_id = var.kms_key_arn
    }
  }

  # SASL/SCRAM authentication
  client_authentication {
    sasl {
      scram = true
    }
    unauthenticated = false
  }

  # Enhanced monitoring
  enhanced_monitoring = "PER_TOPIC_PER_PARTITION"

  open_monitoring {
    prometheus {
      jmx_exporter  { enabled_in_broker = true }
      node_exporter { enabled_in_broker = true }
    }
  }

  logging_info {
    broker_logs {
      cloudwatch_logs {
        enabled   = true
        log_group = aws_cloudwatch_log_group.msk.name
      }
      s3 {
        enabled = true
        bucket  = "hipaa-lakehouse-audit-${var.environment}"
        prefix  = "msk-logs/"
      }
    }
  }

  tags = { Name = "hipaa-msk-${var.environment}" }
}

resource "aws_cloudwatch_log_group" "msk" {
  name              = "/aws/msk/hipaa-${var.environment}"
  retention_in_days = 2557
}

# MSK Topics configuration (via separate resource)
resource "aws_msk_configuration" "fhir" {
  name              = "hipaa-fhir-config-${var.environment}"
  kafka_versions    = [var.msk_kafka_version]
  description       = "HIPAA FHIR streaming configuration"

  server_properties = <<-PROPERTIES
    auto.create.topics.enable=false
    default.replication.factor=2
    min.insync.replicas=2
    num.partitions=6
    log.retention.hours=168
    log.retention.bytes=107374182400
    compression.type=zstd
    message.max.bytes=10485760
  PROPERTIES
}

# ─── AWS Glue ─────────────────────────────────────────────────────────────────
resource "aws_glue_catalog_database" "bronze" {
  name        = "hipaa_bronze_${var.environment}"
  description = "Raw FHIR data - Bronze layer (PHI, restricted access)"

  tags = { DataLayer = "Bronze", Classification = "PHI" }
}

resource "aws_glue_catalog_database" "silver" {
  name        = "hipaa_silver_${var.environment}"
  description = "Conformed FHIR data - Silver layer (PHI, data engineer access)"

  tags = { DataLayer = "Silver", Classification = "PHI" }
}

resource "aws_glue_catalog_database" "gold" {
  name        = "hipaa_gold_${var.environment}"
  description = "Analytics-ready data - Gold layer (de-identified, analyst access)"

  tags = { DataLayer = "Gold", Classification = "Deidentified" }
}

# Glue Crawler - Bronze layer
resource "aws_glue_crawler" "bronze_fhir" {
  database_name = aws_glue_catalog_database.bronze.name
  name          = "hipaa-bronze-crawler-${var.environment}"
  role          = var.glue_role_arn
  description   = "Crawl raw FHIR JSON from S3 Bronze layer"

  s3_target {
    path       = "s3://hipaa-lakehouse-bronze-${var.environment}/fhir/"
    exclusions = ["_delta_log/**"]
  }

  schema_change_policy {
    delete_behavior = "LOG"
    update_behavior = "UPDATE_IN_DATABASE"
  }

  lineage_configuration {
    crawler_lineage_settings = "ENABLE"
  }

  recrawl_policy {
    recrawl_behavior = "CRAWL_NEW_FOLDERS_ONLY"
  }

  configuration = jsonencode({
    Version = 1.0
    CrawlerOutput = {
      Partitions = { AddOrUpdateBehavior = "InheritFromTable" }
    }
    Grouping = { TableGroupingPolicy = "CombineCompatibleSchemas" }
  })

  tags = { Name = "hipaa-bronze-crawler", DataLayer = "Bronze" }
}

# Glue ETL Job - Bronze to Silver transformation
resource "aws_glue_job" "bronze_to_silver" {
  name         = "hipaa-bronze-to-silver-${var.environment}"
  role_arn     = var.glue_role_arn
  description  = "Transform raw FHIR JSON to Parquet with schema validation and PHI tagging"
  glue_version = "4.0"

  command {
    name            = "glueetl"
    script_location = "s3://hipaa-lakehouse-gold-${var.environment}/scripts/bronze_to_silver.py"
    python_version  = "3"
  }

  default_arguments = {
    "--enable-job-bookmarks"              = "enable"
    "--enable-continuous-cloudwatch-log"  = "true"
    "--enable-metrics"                    = "true"
    "--enable-spark-ui"                   = "true"
    "--enable-glue-datacatalog"           = "true"
    "--datalake-formats"                  = "iceberg"
    "--conf"                              = "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    "--TempDir"                           = "s3://hipaa-lakehouse-audit-${var.environment}/glue-temp/"
    "--SOURCE_BUCKET"                     = "hipaa-lakehouse-bronze-${var.environment}"
    "--TARGET_BUCKET"                     = "hipaa-lakehouse-silver-${var.environment}"
    "--KMS_KEY_ARN"                       = var.kms_key_arn
  }

  security_configuration = aws_glue_security_configuration.hipaa.name

  execution_property {
    max_concurrent_runs = 3
  }

  number_of_workers = 4
  worker_type       = "G.1X"

  tags = { Name = "hipaa-bronze-silver-etl", DataLayer = "Silver" }
}

resource "aws_glue_security_configuration" "hipaa" {
  name = "hipaa-security-config-${var.environment}"

  encryption_configuration {
    cloudwatch_encryption {
      cloudwatch_encryption_mode = "SSE-KMS"
      kms_key_arn                = var.kms_key_arn
    }
    job_bookmarks_encryption {
      job_bookmarks_encryption_mode = "CSE-KMS"
      kms_key_arn                   = var.kms_key_arn
    }
    s3_encryptions {
      kms_key_arn        = var.kms_key_arn
      s3_encryption_mode = "SSE-KMS"
    }
  }
}

# ─── MWAA (Managed Airflow) ───────────────────────────────────────────────────
resource "aws_mwaa_environment" "hipaa" {
  name               = "hipaa-lakehouse-${var.environment}"
  airflow_version    = "2.8.1"
  environment_class  = "mw1.small"
  max_workers        = 5
  min_workers        = 1
  schedulers         = 2
  execution_role_arn = aws_iam_role.mwaa.arn

  source_bucket_arn    = "arn:aws:s3:::hipaa-lakehouse-gold-${var.environment}"
  dag_s3_path          = "dags/"
  requirements_s3_path = "requirements.txt"
  plugins_s3_path      = "plugins.zip"

  network_configuration {
    security_group_ids = [var.airflow_security_group_id]
    subnet_ids         = slice(var.private_subnet_ids, 0, 2)
  }

  logging_configuration {
    dag_processing_logs {
      enabled   = true
      log_level = "INFO"
    }
    scheduler_logs {
      enabled   = true
      log_level = "WARNING"
    }
    task_logs {
      enabled   = true
      log_level = "INFO"
    }
    webserver_logs {
      enabled   = true
      log_level = "ERROR"
    }
    worker_logs {
      enabled   = true
      log_level = "INFO"
    }
  }

  airflow_configuration_options = {
    "core.load_examples"              = "false"
    "core.dags_are_paused_at_creation" = "true"
    "core.max_active_runs_per_dag"    = "3"
    "webserver.expose_config"         = "false"
    "secrets.backend"                 = "airflow.providers.amazon.aws.secrets.secrets_manager.SecretsManagerBackend"
    "secrets.backend_kwargs"          = jsonencode({ "connections_prefix" = "airflow/connections", "variables_prefix" = "airflow/variables" })
  }

  tags = { Name = "hipaa-airflow-${var.environment}" }
}

resource "aws_iam_role" "mwaa" {
  name = "hipaa-mwaa-role-${var.environment}"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect    = "Allow"
        Principal = { Service = ["airflow.amazonaws.com", "airflow-env.amazonaws.com"] }
        Action    = "sts:AssumeRole"
      }
    ]
  })
}

resource "aws_iam_role_policy" "mwaa_execution" {
  name = "mwaa-execution"
  role = aws_iam_role.mwaa.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject*", "s3:GetBucket*", "s3:List*"]
        Resource = [
          "arn:aws:s3:::hipaa-lakehouse-gold-${var.environment}",
          "arn:aws:s3:::hipaa-lakehouse-gold-${var.environment}/*"
        ]
      },
      {
        Effect   = "Allow"
        Action   = ["glue:StartJobRun", "glue:GetJobRun", "glue:BatchStopJobRun"]
        Resource = "*"
      },
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogStream", "logs:CreateLogGroup", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:log-group:airflow-hipaa-*"
      },
      {
        Effect   = "Allow"
        Action   = ["secretsmanager:GetSecretValue"]
        Resource = "arn:aws:secretsmanager:*:*:secret:airflow/*"
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = var.kms_key_arn
      }
    ]
  })
}
