variable "project" {
  description = "Name prefix for all resources"
  type        = string
  default     = "transit-reliability"
}

variable "region" {
  description = "AWS region of the project"
  type        = string
  default     = "us-east-2"
}

variable "aws_profile" {
  description = "AWS CLI profile Terraform uses (created with `aws login --profile ...`)"
  type        = string
  default     = "transit-admin"
}

variable "alert_email" {
  description = "Email address for budget alerts"
  type        = string
}

variable "monthly_budget_usd" {
  description = "Monthly cost budget in USD"
  type        = string
  default     = "5"
}