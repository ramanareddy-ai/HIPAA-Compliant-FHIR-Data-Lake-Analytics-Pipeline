variable "environment"    { type = string }
variable "aws_region"     { type = string }
variable "aws_account_id" { type = string; sensitive = true }
variable "admin_role_arn" { type = string }
