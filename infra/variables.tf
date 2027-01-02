variable "aws_region" {
  description = "AWS region for S3 data lake"
  type        = string
  default     = "ap-southeast-2"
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