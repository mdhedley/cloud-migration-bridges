terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.60.0"
    }
  }
}

variable "aws_region" {
  type        = string
  default     = "us-east-1"
  description = "AWS region for ephemeral weekly golden vector recording."
}

variable "github_repo" {
  type        = string
  default     = "mdhedley/cloud-migration-bridges"
  description = "GitHub owner/repo allowed to assume the golden vector recorder role."
}

variable "github_sub_prefix" {
  type        = string
  default     = "repo:mdhedley@4700683/cloud-migration-bridges@1474715489"
  description = "GitHub Actions OIDC sub_claim_prefix (supports GitHub 2026 immutable subjects owner@id/repo@id)."
}

variable "alert_email" {
  type        = string
  description = "Email address to receive the $10/month AWS Budget alert."
}

variable "create_kms_key" {
  type        = bool
  default     = false
  description = "Whether to create a persistent $1/mo customer-managed KMS key (false respects AWS Free Tier SCPs at $0/mo)."
}

provider "aws" {
  region = var.aws_region
}

# 1. Keyless GitHub Actions OIDC Provider in AWS IAM
resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
  thumbprint_list = [
    "6938fd4d98bab03faadb97b34396831e3780aea1",
    "ab9d0263244dd0326eb67015705a667e79cfe998",
    "cbcfd09ce3cd22d99d94e58f92e9898fbee51a5e",
  ]
}

data "aws_iam_policy_document" "github_assume_role" {
  statement {
    effect  = "Allow"
    actions = ["sts:AssumeRoleWithWebIdentity", "sts:TagSession"]
    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values = distinct([
        "${var.github_sub_prefix}:environment:golden-vector-capture",
        "repo:${var.github_repo}:environment:golden-vector-capture",
      ])
    }
  }
}

resource "aws_iam_role" "vector_recorder" {
  name                 = "GcpBridgeGoldenVectorRecorder"
  assume_role_policy   = data.aws_iam_policy_document.github_assume_role.json
  max_session_duration = 3600
}

# 2. Strictly Prefix-Scoped Permissions (gcp-bridge-vec-* ONLY — Zero Production Blast Radius)
data "aws_caller_identity" "current" {}

data "aws_iam_policy_document" "vector_scoped_perms" {
  statement {
    sid    = "ScopedVectorCaptureResources"
    effect = "Allow"
    actions = [
      "dynamodb:*",
      "sqs:*",
      "sns:*",
      "s3:*",
      "events:*",
      "kinesis:*",
      "secretsmanager:*",
      "ssm:*"
    ]
    resources = [
      "arn:aws:dynamodb:${var.aws_region}:${data.aws_caller_identity.current.account_id}:table/gcp-bridge-vec-*",
      "arn:aws:sqs:${var.aws_region}:${data.aws_caller_identity.current.account_id}:gcp-bridge-vec-*",
      "arn:aws:sns:${var.aws_region}:${data.aws_caller_identity.current.account_id}:gcp-bridge-vec-*",
      "arn:aws:s3:::gcp-bridge-vec-*",
      "arn:aws:s3:::gcp-bridge-vec-*/*",
      "arn:aws:events:${var.aws_region}:${data.aws_caller_identity.current.account_id}:event-bus/gcp-bridge-vec-*",
      "arn:aws:events:${var.aws_region}:${data.aws_caller_identity.current.account_id}:rule/gcp-bridge-vec-*",
      "arn:aws:kinesis:${var.aws_region}:${data.aws_caller_identity.current.account_id}:stream/gcp-bridge-vec-*",
      "arn:aws:secretsmanager:${var.aws_region}:${data.aws_caller_identity.current.account_id}:secret:gcp-bridge-vec-*",
      "arn:aws:ssm:${var.aws_region}:${data.aws_caller_identity.current.account_id}:parameter/gcp-bridge-vec/*"
    ]
  }

  dynamic "statement" {
    for_each = var.create_kms_key ? [1] : []
    content {
      sid       = "PersistentSingleVectorKmsKey"
      effect    = "Allow"
      actions   = ["kms:Encrypt", "kms:Decrypt", "kms:GenerateDataKey*", "kms:DescribeKey", "kms:Sign", "kms:Verify", "kms:GetPublicKey"]
      resources = [aws_kms_key.vector_capture[0].arn]
    }
  }
}

resource "aws_kms_key" "vector_capture" {
  count                   = var.create_kms_key ? 1 : 0
  description             = "Persistent KMS key for cloud-migration-bridges weekly golden vector capture"
  deletion_window_in_days = 7
}

resource "aws_kms_alias" "vector_capture" {
  count         = var.create_kms_key ? 1 : 0
  name          = "alias/gcp-bridge-vec-key"
  target_key_id = aws_kms_key.vector_capture[0].key_id
}

resource "aws_iam_role_policy" "vector_recorder" {
  name   = "GcpBridgeVectorScopedPolicy"
  role   = aws_iam_role.vector_recorder.id
  policy = data.aws_iam_policy_document.vector_scoped_perms.json
}

# 3. $10/Month AWS Cost Budget Guardrail
resource "aws_budgets_budget" "vector_cap" {
  name         = "gcp-bridge-vector-monthly-10usd"
  budget_type  = "COST"
  limit_amount = "10.0"
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.alert_email]
  }
}

output "aws_vector_role_arn" {
  value = aws_iam_role.vector_recorder.arn
}

output "aws_vector_kms_key_arn" {
  value = var.create_kms_key ? aws_kms_key.vector_capture[0].arn : ""
}
