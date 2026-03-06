variable "aws_region" {
  description = "AWS region for all resources"
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment (dev | staging | prod)"
  type        = string
  validation {
    condition     = contains(["dev", "staging", "prod"], var.environment)
    error_message = "Environment must be dev, staging, or prod."
  }
}

variable "aws_account_id" {
  description = "AWS Account ID"
  type        = string
  sensitive   = true
}

variable "vpc_cidr" {
  description = "CIDR block for the VPC"
  type        = string
  default     = "10.0.0.0/16"
}

variable "admin_role_arn" {
  description = "ARN of the IAM role that should have admin access to Lake Formation"
  type        = string
}

variable "redshift_admin_password" {
  description = "Redshift admin password (stored in Secrets Manager)"
  type        = string
  sensitive   = true
  default     = null
}

variable "msk_instance_type" {
  description = "MSK broker instance type"
  type        = string
  default     = "kafka.t3.small"
}

variable "msk_kafka_version" {
  description = "Apache Kafka version for MSK"
  type        = string
  default     = "3.5.1"
}

variable "msk_broker_count" {
  description = "Number of MSK broker nodes"
  type        = number
  default     = 2
}

variable "redshift_base_capacity" {
  description = "Redshift Serverless base capacity in RPUs"
  type        = number
  default     = 8
}

variable "tags" {
  description = "Additional resource tags"
  type        = map(string)
  default     = {}
}
