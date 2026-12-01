terraform {
  required_version = ">= 1.7.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = ">= 4.0.0"
    }
    azuread = {
      source  = "hashicorp/azuread"
      version = ">= 3.0.0"
    }
  }
}

variable "subscription_id" {
  type        = string
  default     = ""
  description = "Optional Azure Subscription ID. Leave empty ('') for $0 Entra-ID-only OIDC federation mode!"
}

variable "location" {
  type        = string
  default     = "eastus"
  description = "Azure region for ephemeral golden vector recording (when subscription_id is provided)."
}

variable "github_repo" {
  type        = string
  default     = "mdhedley/cloud-migration-bridges"
  description = "GitHub owner/repo allowed to federate via OIDC."
}

variable "github_sub_prefix" {
  type        = string
  default     = "repo:mdhedley@4700683/cloud-migration-bridges@1474715489"
  description = "GitHub Actions OIDC sub_claim_prefix (supports GitHub 2026 immutable subjects owner@id/repo@id)."
}

variable "alert_email" {
  type        = string
  default     = ""
  description = "Email address for the $10/month Azure Consumption Budget alert (when subscription_id is provided)."
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = true
    }
  }
  subscription_id                 = var.subscription_id != "" ? var.subscription_id : null
  resource_provider_registrations = "none"
}

provider "azuread" {}

data "azuread_client_config" "current" {}

# 1. Entra ID Resource App ($0 Free Tier — Works WITHOUT an Azure Subscription!)
resource "azuread_application" "bridge_resource" {
  display_name     = "cloud-migration-bridges-resource"
  identifier_uris  = ["api://${data.azuread_client_config.current.tenant_id}/gcp-migration-bridges-ci"]
  sign_in_audience = "AzureADMyOrg"

  api {
    requested_access_token_version = 2
  }
}

resource "azuread_service_principal" "bridge_resource" {
  client_id = azuread_application.bridge_resource.client_id
}

# 2. Entra ID CI Client App + Keyless GitHub OIDC Federated Credentials ($0 Free Tier)
resource "azuread_application" "ci_client" {
  display_name = "gcp-migration-bridges-ci-client"
}

resource "azuread_service_principal" "ci_client" {
  client_id = azuread_application.ci_client.client_id
}

resource "azuread_application_federated_identity_credential" "github_vectors" {
  application_id = azuread_application.ci_client.id
  display_name   = "github-golden-vector-capture"
  description    = "Keyless OIDC for weekly Azure golden vector capture"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = "https://token.actions.githubusercontent.com"
  subject        = "${var.github_sub_prefix}:environment:golden-vector-capture"
}

resource "azuread_application_federated_identity_credential" "github_layer3_train" {
  application_id = azuread_application.ci_client.id
  display_name   = "github-layer3-train-jwt-minter"
  description    = "Keyless OIDC for minting Entra JWTs during GCP Layer 3 FEDERATED_PRINCIPAL tests"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = "https://token.actions.githubusercontent.com"
  subject        = "${var.github_sub_prefix}:environment:gcp-live-train"
}

# 3. Optional Resource Group, RBAC & $10 Budget (Only created when subscription_id != "")
resource "azurerm_resource_group" "vectors" {
  count    = var.subscription_id != "" ? 1 : 0
  name     = "rg-gcp-bridge-vectors"
  location = var.location
  tags = {
    purpose = "cloud-migration-bridges-weekly-golden-vectors"
  }
}

resource "azurerm_role_assignment" "vectors_rg_contributor" {
  count                = var.subscription_id != "" ? 1 : 0
  scope                = azurerm_resource_group.vectors[0].id
  role_definition_name = "Contributor"
  principal_id         = azuread_service_principal.ci_client.object_id
}

locals {
  data_plane_roles = var.subscription_id != "" ? toset([
    "Storage Blob Data Contributor",
    "Storage Queue Data Contributor",
    "Storage Table Data Contributor",
    "Azure Service Bus Data Owner",
    "Azure Event Hubs Data Owner",
    "EventGrid Data Sender",
    "App Configuration Data Owner",
    "Key Vault Administrator",
  ]) : toset([])
}

resource "azurerm_role_assignment" "vectors_data_plane" {
  for_each             = local.data_plane_roles
  scope                = azurerm_resource_group.vectors[0].id
  role_definition_name = each.value
  principal_id         = azuread_service_principal.ci_client.object_id
}

resource "azurerm_consumption_budget_resource_group" "vector_cap" {
  count             = var.subscription_id != "" && var.alert_email != "" ? 1 : 0
  name              = "gcp-bridge-vectors-10usd"
  resource_group_id = azurerm_resource_group.vectors[0].id
  amount            = 10.0
  time_grain        = "Monthly"

  time_period {
    start_date = formatdate("YYYY-MM-01'T'00:00:00Z", timestamp())
  }

  lifecycle {
    ignore_changes = [time_period]
  }

  notification {
    enabled        = true
    threshold      = 80.0
    operator       = "GreaterThan"
    contact_emails = [var.alert_email]
  }
}

output "azure_tenant_id" {
  value = data.azuread_client_config.current.tenant_id
}

output "azure_subscription_id" {
  value = var.subscription_id
}

output "azure_client_id" {
  value = azuread_application.ci_client.client_id
}

output "azure_resource_group" {
  value = var.subscription_id != "" ? azurerm_resource_group.vectors[0].name : ""
}
