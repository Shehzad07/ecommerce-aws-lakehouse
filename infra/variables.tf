variable "aws_region" {
  description = "AWS region for S3 data lake"
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Project prefix for AWS resources"
  type        = string
  default     = "ecommerce-lakehouse"
}

variable "environment" {
  description = "Deployment environment"
  type        = string
  default     = "dev"
}