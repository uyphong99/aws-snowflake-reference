# =============================================================================
# Mochi Data Platform — production environment root module.
# Wires the AWS ingestion plane and the Snowflake core together. State is remote.
# =============================================================================

terraform {
  required_version = ">= 1.5.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.30"
    }
    snowflake = {
      source  = "Snowflake-Labs/snowflake"
      version = "~> 0.94"
    }
  }

  # WHY remote state + DynamoDB locking: concurrent `terraform apply` from CI and
  # local machines corrupts local state files. S3 gives a single source of truth and
  # the DynamoDB table serializes writes (state lock) so two applies can't race.
  # The table/bucket are bootstrapped out-of-band (infra/terraform/bootstrap) to avoid
  # a chicken-and-egg dependency: the backend can't create the bucket it depends on.
  backend "s3" {
    bucket         = "mochi-tfstate-prod"
    key            = "prod/terraform.tfstate"
    region         = "ap-southeast-1" # ICT (UTC+7) -> Singapore region
    dynamodb_table = "mochi-tfstate-locks"
    encrypt        = true
  }
}

provider "aws" {
  region = var.aws_region
  default_tags { tags = local.common_tags }
}

provider "snowflake" {
  account = var.snowflake_account # account locator, e.g. "mochi-prod"
  user    = var.snowflake_user    # service account: TERRAFORM (key-pair auth)
  role    = "SYSADMIN"
  # private_key_path = var.snowflake_private_key  # key-pair auth; no password in CI
}

locals {
  env = "prod"
  common_tags = {
    env         = "prod"
    platform    = "mochi-data"
    managed_by  = "terraform"
    cost_center = "data-platform"
  }
}

# -----------------------------------------------------------------------------
# Module wiring. Secrets (RDS password, Snowflake key) are referenced by ARN from
# Secrets Manager / SSM — no plaintext credentials land in tfvars or state.
# -----------------------------------------------------------------------------
module "aws_ingestion" {
  source = "../../modules/aws_ingestion"
  env    = local.env
  tags   = local.common_tags

  aws_region                = var.aws_region
  rds_server_name           = var.rds_server_name
  rds_database_name         = var.rds_database_name
  rds_username              = var.rds_username
  rds_password_secret_arn   = var.rds_password_secret_arn
  dms_security_group_id     = var.dms_security_group_id
  dms_service_role_arn      = var.dms_service_role_arn
  glue_service_role_arn     = var.glue_service_role_arn
  firehose_service_role_arn = var.firehose_service_role_arn
  transform_lambda_arn      = var.transform_lambda_arn
}

module "snowflake_core" {
  source = "../../modules/snowflake_core"
}

# Values defined in variables.tf / *.auto.tfvars (gitignored); CI injects via
# TF_VAR_* + OIDC. Declared here so `terraform validate` is meaningful for reviewers.
variable "aws_region" { type = string }
variable "snowflake_account" { type = string }
variable "snowflake_user" { type = string }
variable "rds_server_name" { type = string }
variable "rds_database_name" { type = string }
variable "rds_username" { type = string }
variable "rds_password_secret_arn" { type = string }
variable "dms_security_group_id" { type = string }
variable "dms_service_role_arn" { type = string }
variable "glue_service_role_arn" { type = string }
variable "firehose_service_role_arn" { type = string }
variable "transform_lambda_arn" { type = string }
