variable "aws_region" {
  description = "AWS region for the primary deployment"
  type        = string
  default     = "us-east-1"
}

variable "project_name" {
  description = "Project name used as a prefix for all resource names"
  type        = string
  default     = "flash-sale"
}

variable "environment" {
  description = "Deployment environment (staging, production)"
  type        = string
  validation {
    condition     = contains(["staging", "production"], var.environment)
    error_message = "environment must be 'staging' or 'production'"
  }
}

variable "vpc_id" {
  description = "ID of the existing VPC to deploy into"
  type        = string
}

variable "app_security_group_id" {
  description = "Security group of the application tier (EKS nodes); the only source allowed to reach Redis, Kafka and Postgres"
  type        = string
}
