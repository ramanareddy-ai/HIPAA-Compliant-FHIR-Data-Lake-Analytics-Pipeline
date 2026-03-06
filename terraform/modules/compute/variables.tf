variable "environment"             { type = string }
variable "aws_region"              { type = string }
variable "vpc_id"                  { type = string }
variable "private_subnet_ids"      { type = list(string) }
variable "msk_security_group_id"   { type = string }
variable "airflow_security_group_id" { type = string }
variable "glue_role_arn"           { type = string }
variable "bronze_bucket_arn"       { type = string }
variable "silver_bucket_arn"       { type = string }
variable "gold_bucket_arn"         { type = string }
variable "kms_key_arn"             { type = string; sensitive = true }
variable "msk_kafka_version"       { type = string; default = "3.5.1" }
variable "msk_instance_type"       { type = string; default = "kafka.t3.small" }
variable "msk_broker_count"        { type = number; default = 2 }
