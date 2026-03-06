variable "environment"          { type = string }
variable "aws_region"           { type = string }
variable "vpc_id"               { type = string }
variable "private_subnet_ids"   { type = list(string) }
variable "redshift_sg_id"       { type = string }
variable "kms_key_arn"          { type = string; sensitive = true }
variable "redshift_role_arn"    { type = string }
variable "gold_bucket_arn"      { type = string }
variable "glue_catalog_db_name" { type = string }
variable "redshift_base_capacity" { type = number; default = 8 }
