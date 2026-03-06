variable "environment"   { type = string }
variable "aws_region"    { type = string }
variable "kms_key_arn"   { type = string; sensitive = true }
variable "log_bucket_id" { type = string; default = "" }
