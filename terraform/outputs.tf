output "vpc_id" {
  description = "VPC ID"
  value       = module.networking.vpc_id
}

output "private_subnet_ids" {
  description = "Private subnet IDs"
  value       = module.networking.private_subnet_ids
}

output "bronze_bucket_name" {
  description = "S3 Bronze (raw) layer bucket name"
  value       = module.storage.bronze_bucket_name
}

output "silver_bucket_name" {
  description = "S3 Silver (conformed) layer bucket name"
  value       = module.storage.silver_bucket_name
}

output "gold_bucket_name" {
  description = "S3 Gold (analytics) layer bucket name"
  value       = module.storage.gold_bucket_name
}

output "audit_bucket_name" {
  description = "S3 Audit log bucket name"
  value       = module.storage.audit_bucket_name
}

output "phi_kms_key_arn" {
  description = "KMS key ARN used to encrypt PHI"
  value       = module.security.phi_kms_key_arn
  sensitive   = true
}

output "msk_bootstrap_brokers" {
  description = "MSK Kafka bootstrap broker string (TLS)"
  value       = module.compute.msk_bootstrap_brokers_tls
  sensitive   = true
}

output "glue_catalog_db_name" {
  description = "AWS Glue Data Catalog database name"
  value       = module.compute.glue_catalog_db_name
}

output "redshift_namespace_id" {
  description = "Redshift Serverless namespace ID"
  value       = module.analytics.redshift_namespace_id
}

output "redshift_workgroup_endpoint" {
  description = "Redshift Serverless workgroup endpoint"
  value       = module.analytics.redshift_workgroup_endpoint
  sensitive   = true
}

output "mwaa_webserver_url" {
  description = "MWAA (Managed Airflow) webserver URL"
  value       = module.compute.mwaa_webserver_url
}

output "cognito_user_pool_id" {
  description = "Cognito User Pool ID for OAuth 2.0"
  value       = module.security.cognito_user_pool_id
}

output "cognito_app_client_id" {
  description = "Cognito App Client ID"
  value       = module.security.cognito_app_client_id
  sensitive   = true
}
