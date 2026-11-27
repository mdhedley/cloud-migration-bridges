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
  description = "Azure Subscription ID for ephemeral weekly golden vector recording."
}

variable "location" {
  type        = string
  default     = "eastus"
  description = "Azure region for ephemeral golden vector recording."
}

variable "github_repo" {
  type        = string
  default     = "mdhedley/gcp-migration-bridges"
  description = "GitHub owner/repo allowed to federate via OIDC."
}

variable "alert_email" {
  type        = string
  description = "Email address for the $10/month Azure Consumption Budget alert."
}

provider "azurerm" {
  features {
    key_vault {
      purge_soft_delete_on_destroy = true
    }
  }
  subscription_id = var.subscription_id
}

provider "azuread" {}

data "azuread_client_config" "current" {}

# 1. Dedicated Isolated Resource Group for Weekly Ephemeral Vector Recording
resource "azurerm_resource_group" "vectors" {
  name     = "rg-gcp-bridge-vectors"
  location = var.location
  tags = {
    purpose = "gcp-migration-bridges-weekly-golden-vectors"
  }
}

# 2. Entra ID Resource App (Defines Audience URI for Layer 3 FEDERATED_PRINCIPAL Tests)
resource "azuread_application" "bridge_resource" {
  display_name     = "gcp-migration-bridges-resource"
  identifier_uris  = ["api://gcp-migration-bridges-ci"]
  sign_in_audience = "AzureADMyOrg"
}

resource "azuread_service_principal" "bridge_resource" {
  client_id = azuread_application.bridge_resource.client_id
}

# 3. Entra ID CI Client App + Keyless GitHub OIDC Federated Credentials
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
  subject        = "repo:${var.github_repo}:environment:golden-vector-capture"
}

resource "azuread_application_federated_identity_credential" "github_layer3_train" {
  application_id = azuread_application.ci_client.id
  display_name   = "github-layer3-train-jwt-minter"
  description    = "Keyless OIDC for minting Entra JWTs during GCP Layer 3 FEDERATED_PRINCIPAL tests"
  audiences      = ["api://AzureADTokenExchange"]
  issuer         = "https://token.actions.githubusercontent.com"
  subject        = "repo:${var.github_repo}:environment:gcp-live-train"
}

# 4. Least-Privilege RBAC Scoped Strictly to rg-gcp-bridge-vectors
resource "azurerm_role_assignment" "vectors_rg_contributor" {
  scope                = azurerm_resource_group.vectors.id
  role_definition_name = "Contributor"
  principal_id         = azuread_service_principal.ci_client.object_id
}

locals {
  data_plane_roles = toset([
    "Storage Blob Data Contributor",
    "Storage Queue Data Contributor",
    "Storage Table Data Contributor",
    "Azure Service Bus Data Owner",
    "Azure Event Hubs Data Owner",
    "EventGrid Data Sender",
    "App Configuration Data Owner",
    "Key Vault Administrator",
  ])
}

resource "azurerm_role_assignment" "vectors_data_plane" {
  for_each             = local.data_plane_roles
  scope                = azurerm_resource_group.vectors.id
  role_definition_name = each.value
  principal_id         = azuread_service_principal.ci_client.object_id
}

# 5. $10/Month Azure Consumption Budget Alert
resource "azurerm_consumption_budget_resource_group" "vector_cap" {
  name              = "gcp-bridge-vectors-10usd"
  resource_group_id = azurerm_resource_group.vectors.id
  amount            = 10.0
  time_grain        = "Monthly"

  time_period {
    start_date = "2026-11-01T00:00:00Z"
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
  value = azurerm_resource_group.vectors.name
}
