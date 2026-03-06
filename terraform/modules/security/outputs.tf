output "phi_kms_key_arn"      { value = aws_kms_key.phi.arn; sensitive = true }
output "phi_kms_key_id"       { value = aws_kms_key.phi.key_id }
output "glue_role_arn"        { value = aws_iam_role.glue.arn }
output "redshift_role_arn"    { value = aws_iam_role.redshift.arn }
output "analyst_role_arn"     { value = aws_iam_role.analyst.arn }
output "cognito_user_pool_id" { value = aws_cognito_user_pool.hipaa.id }
output "cognito_app_client_id" {
  value     = aws_cognito_user_pool_client.api_client.id
  sensitive = true
}
