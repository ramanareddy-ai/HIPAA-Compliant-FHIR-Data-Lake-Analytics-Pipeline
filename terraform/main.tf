terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.30"
    }
    random = {
      source  = "hashicorp/random"
      version = "~> 3.6"
    }
  }

  backend "s3" {
    bucket         = "hipaa-lakehouse-tfstate"
    key            = "prod/terraform.tfstate"
    region         = "us-east-1"
    encrypt        = true
    dynamodb_table = "hipaa-lakehouse-tflock"
    kms_key_id     = "alias/hipaa-tfstate-key"
  }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "HIPAA-FHIR-Lakehouse"
      Environment = var.environment
      ManagedBy   = "Terraform"
      Compliance  = "HIPAA"
      CostCenter  = "DataEngineering"
    }
  }
}

# ─── Networking ────────────────────────────────────────────────────────────────
module "networking" {
  source      = "./modules/networking"
  environment = var.environment
  aws_region  = var.aws_region
  vpc_cidr    = var.vpc_cidr
}

# ─── Security (KMS, IAM, Lake Formation) ──────────────────────────────────────
module "security" {
  source         = "./modules/security"
  environment    = var.environment
  aws_region     = var.aws_region
  aws_account_id = var.aws_account_id
  admin_role_arn = var.admin_role_arn
}

# ─── Storage (S3 Bronze/Silver/Gold + audit) ──────────────────────────────────
module "storage" {
  source         = "./modules/storage"
  environment    = var.environment
  aws_region     = var.aws_region
  kms_key_arn    = module.security.phi_kms_key_arn
  log_bucket_id  = module.storage.audit_bucket_id
  depends_on     = [module.security]
}

# ─── Compute (MSK Kafka, Glue, Airflow MWAA) ──────────────────────────────────
module "compute" {
  source                    = "./modules/compute"
  environment               = var.environment
  aws_region                = var.aws_region
  vpc_id                    = module.networking.vpc_id
  private_subnet_ids        = module.networking.private_subnet_ids
  msk_security_group_id     = module.networking.msk_sg_id
  airflow_security_group_id = module.networking.airflow_sg_id
  glue_role_arn             = module.security.glue_role_arn
  bronze_bucket_arn         = module.storage.bronze_bucket_arn
  silver_bucket_arn         = module.storage.silver_bucket_arn
  gold_bucket_arn           = module.storage.gold_bucket_arn
  kms_key_arn               = module.security.phi_kms_key_arn
  depends_on                = [module.networking, module.security, module.storage]
}

# ─── Analytics (Redshift Serverless, Glue Catalog, Lake Formation) ────────────
module "analytics" {
  source                = "./modules/analytics"
  environment           = var.environment
  aws_region            = var.aws_region
  vpc_id                = module.networking.vpc_id
  private_subnet_ids    = module.networking.private_subnet_ids
  redshift_sg_id        = module.networking.redshift_sg_id
  kms_key_arn           = module.security.phi_kms_key_arn
  redshift_role_arn     = module.security.redshift_role_arn
  gold_bucket_arn       = module.storage.gold_bucket_arn
  glue_catalog_db_name  = module.compute.glue_catalog_db_name
  depends_on            = [module.compute]
}
