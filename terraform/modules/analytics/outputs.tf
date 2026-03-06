output "redshift_namespace_id"      { value = aws_redshiftserverless_namespace.hipaa.id }
output "redshift_workgroup_endpoint" {
  value     = aws_redshiftserverless_workgroup.hipaa.endpoint[0].address
  sensitive = true
}
output "redshift_secret_arn" {
  value     = aws_secretsmanager_secret.redshift_admin.arn
  sensitive = true
}
