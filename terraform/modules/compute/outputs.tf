output "msk_bootstrap_brokers_tls" {
  value     = aws_msk_cluster.fhir_streaming.bootstrap_brokers_sasl_scram
  sensitive = true
}
output "glue_catalog_db_name" { value = aws_glue_catalog_database.bronze.name }
output "glue_job_name"        { value = aws_glue_job.bronze_to_silver.name }
output "mwaa_webserver_url"   { value = aws_mwaa_environment.hipaa.webserver_url }
