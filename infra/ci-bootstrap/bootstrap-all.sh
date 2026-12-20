#!/usr/bin/env bash
# ==============================================================================
# One-Command Multi-Cloud CI & Golden-Vector Bootstrap Orchestrator
# Provisions keyless GitHub OIDC federation, budget guardrails, TTL reapers,
# and GitHub Repository Variables/Environments across Azure, AWS, GCP & GitHub.
# ==============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BOOTSTRAP_DIR="${ROOT_DIR}/infra/ci-bootstrap"

GITHUB_REPO="${GITHUB_REPO:-mdhedley/cloud-migration-bridges}"
GCP_PROJECT_ID="${GCP_PROJECT_ID:?Set GCP_PROJECT_ID (e.g. export GCP_PROJECT_ID=gcp-migration-bridges-ci)}"
GCP_BILLING_ACCOUNT="${GCP_BILLING_ACCOUNT:?Set GCP_BILLING_ACCOUNT (e.g. export GCP_BILLING_ACCOUNT=012345-6789AB-CDEF01)}"
AZURE_SUBSCRIPTION_ID="${AZURE_SUBSCRIPTION_ID:-}"
ALERT_EMAIL="${ALERT_EMAIL:-}"
SKIP_AWS="${SKIP_AWS:-false}"
GCP_REGION="${GCP_REGION:-us-central1}"
AWS_REGION="${AWS_REGION:-us-east-2}"
AZURE_LOCATION="${AZURE_LOCATION:-eastus}"

GITHUB_SUB_PREFIX="$(gh api "repos/${GITHUB_REPO}/actions/oidc/customization/sub" --jq '.sub_claim_prefix // empty' 2>/dev/null || true)"
GITHUB_SUB_PREFIX="${GITHUB_SUB_PREFIX:-repo:${GITHUB_REPO}}"

echo "==> [1/4] Bootstrapping Azure Entra ID OIDC (+ Isolated Vector Resource Group if subscription set)..."
terraform -chdir="${BOOTSTRAP_DIR}/azure" init
terraform -chdir="${BOOTSTRAP_DIR}/azure" apply -auto-approve \
  -var="subscription_id=${AZURE_SUBSCRIPTION_ID}" \
  -var="location=${AZURE_LOCATION}" \
  -var="github_repo=${GITHUB_REPO}" \
  -var="github_sub_prefix=${GITHUB_SUB_PREFIX}" \
  -var="alert_email=${ALERT_EMAIL}"

AZURE_TENANT_ID="$(terraform -chdir="${BOOTSTRAP_DIR}/azure" output -raw azure_tenant_id)"
AZURE_CLIENT_ID="$(terraform -chdir="${BOOTSTRAP_DIR}/azure" output -raw azure_client_id)"
AZURE_RG="$(terraform -chdir="${BOOTSTRAP_DIR}/azure" output -raw azure_resource_group)"

if [[ "${SKIP_AWS}" != "true" ]]; then
  : "${ALERT_EMAIL:?Set ALERT_EMAIL for AWS $10 budget notifications (or set SKIP_AWS=true)}"
  echo "==> [2/4] Bootstrapping AWS IAM GitHub OIDC + Scoped Vector Recorder Role..."
  terraform -chdir="${BOOTSTRAP_DIR}/aws" init
  terraform -chdir="${BOOTSTRAP_DIR}/aws" apply -auto-approve \
    -var="aws_region=${AWS_REGION}" \
    -var="github_repo=${GITHUB_REPO}" \
    -var="github_sub_prefix=${GITHUB_SUB_PREFIX}" \
    -var="alert_email=${ALERT_EMAIL}"

  AWS_VECTOR_ROLE_ARN="$(terraform -chdir="${BOOTSTRAP_DIR}/aws" output -raw aws_vector_role_arn)"
  AWS_VECTOR_KMS_KEY_ARN="$(terraform -chdir="${BOOTSTRAP_DIR}/aws" output -raw aws_vector_kms_key_arn)"
else
  echo "==> [2/4] Skipping AWS bootstrap (SKIP_AWS=true)..."
  AWS_VECTOR_ROLE_ARN=""
  AWS_VECTOR_KMS_KEY_ARN=""
fi

echo "==> [3/4] Bootstrapping GCP CI Sandbox (WIF, Persistent KMS, 30m Reaper, \$25 Kill-Switch)..."
GITHUB_REPO_OWNER_ID="$(gh api "repos/${GITHUB_REPO}" --jq '.owner.id')"
if [[ ! "${GITHUB_REPO_OWNER_ID}" =~ ^[0-9]+$ ]]; then
  echo "ERROR: Failed to resolve numeric owner ID for ${GITHUB_REPO}." >&2
  exit 1
fi
export TF_VAR_github_repo_owner_id="${GITHUB_REPO_OWNER_ID}"
export USER_PROJECT_OVERRIDE=true
export GOOGLE_BILLING_PROJECT="${GCP_PROJECT_ID}"
terraform -chdir="${BOOTSTRAP_DIR}/gcp" init
terraform -chdir="${BOOTSTRAP_DIR}/gcp" apply -auto-approve \
  -var="project_id=${GCP_PROJECT_ID}" \
  -var="billing_account_id=${GCP_BILLING_ACCOUNT}" \
  -var="region=${GCP_REGION}" \
  -var="github_repo=${GITHUB_REPO}" \
  -var="github_repo_owner_id=${GITHUB_REPO_OWNER_ID}" \
  -var="entra_tenant_id=${AZURE_TENANT_ID}"

GCP_WIF_PROVIDER="$(terraform -chdir="${BOOTSTRAP_DIR}/gcp" output -raw gcp_wif_provider)"
GCP_CI_TRAIN_SA="$(terraform -chdir="${BOOTSTRAP_DIR}/gcp" output -raw gcp_ci_train_sa)"
GCP_STS_KMS_KEY_ID="$(terraform -chdir="${BOOTSTRAP_DIR}/gcp" output -raw gcp_sts_kms_key_id)"
GCP_FEDERATED_POOL="$(terraform -chdir="${BOOTSTRAP_DIR}/gcp" output -raw gcp_federated_test_pool)"

echo "==> [4/4] Configuring GitHub Labels, Protected Environments & Keyless OIDC Variables..."
GH_USER_ID="$(gh api user --jq '.id')"

# Create standard CI / drift tracking labels idempotently
gh label create "golden-vector-drift" --repo "${GITHUB_REPO}" --color "D93F0B" --description "Live AWS/Azure wire response diverged from committed golden vectors" --force
gh label create "upstream-api-drift"  --repo "${GITHUB_REPO}" --color "FBCA04" --description "Upstream Botocore/Smithy or Azure OpenAPI spec changed" --force
gh label create "live-gcp-canary"     --repo "${GITHUB_REPO}" --color "0E8A16" --description "Maintainer trigger for targeted Layer 3 live-GCP canary" --force
gh label create "train-regression"    --repo "${GITHUB_REPO}" --color "B60205" --description "Failure detected in Weekly Layer 3 Live-GCP Test Train" --force

# Create Protected Environments (fail closed if required reviewer protection cannot be applied).
if ! gh api --method PUT "repos/${GITHUB_REPO}/environments/gcp-live-train" \
  --input - <<EOF >/dev/null
{
  "reviewers": [{"type": "User", "id": ${GH_USER_ID}}],
  "deployment_branch_policy": null
}
EOF
then
  echo "ERROR: Failed to configure required reviewers on 'gcp-live-train' environment for ${GITHUB_REPO}." >&2
  exit 1
fi

gh api --method PUT "repos/${GITHUB_REPO}/environments/golden-vector-capture" \
  --input - <<EOF >/dev/null
{
  "deployment_branch_policy": {
    "protected_branches": false,
    "custom_branch_policies": true
  }
}
EOF
gh api --method POST "repos/${GITHUB_REPO}/environments/golden-vector-capture/deployment-branch-policies" \
  -f name="main" -f type="branch" >/dev/null 2>&1 || true

# Populate non-secret Repository Variables (Zero long-lived cloud secrets stored in GitHub!)
gh variable set GCP_CI_PROJECT_ID       --repo "${GITHUB_REPO}" --body "${GCP_PROJECT_ID}"
gh variable set GCP_CI_REGION           --repo "${GITHUB_REPO}" --body "${GCP_REGION}"
gh variable set GCP_WIF_PROVIDER        --repo "${GITHUB_REPO}" --body "${GCP_WIF_PROVIDER}"
gh variable set GCP_CI_TRAIN_SA         --repo "${GITHUB_REPO}" --body "${GCP_CI_TRAIN_SA}"
gh variable set GCP_STS_KMS_KEY_ID      --repo "${GITHUB_REPO}" --body "${GCP_STS_KMS_KEY_ID}"
gh variable set GCP_FEDERATED_TEST_POOL --repo "${GITHUB_REPO}" --body "${GCP_FEDERATED_POOL}"

if [[ -n "${AWS_VECTOR_ROLE_ARN}" ]]; then
  gh variable set AWS_VECTOR_REGION       --repo "${GITHUB_REPO}" --body "${AWS_REGION}"
  gh variable set AWS_VECTOR_ROLE_ARN     --repo "${GITHUB_REPO}" --body "${AWS_VECTOR_ROLE_ARN}"
  if [[ -n "${AWS_VECTOR_KMS_KEY_ARN}" ]]; then
    gh variable set AWS_VECTOR_KMS_KEY_ARN --repo "${GITHUB_REPO}" --body "${AWS_VECTOR_KMS_KEY_ARN}"
  fi
fi

gh variable set AZURE_TENANT_ID         --repo "${GITHUB_REPO}" --body "${AZURE_TENANT_ID}"
gh variable set AZURE_CLIENT_ID         --repo "${GITHUB_REPO}" --body "${AZURE_CLIENT_ID}"
if [[ -n "${AZURE_SUBSCRIPTION_ID}" ]]; then
  gh variable set AZURE_SUBSCRIPTION_ID --repo "${GITHUB_REPO}" --body "${AZURE_SUBSCRIPTION_ID}"
  gh variable set AZURE_VECTOR_RG       --repo "${GITHUB_REPO}" --body "${AZURE_RG}"
  gh variable set AZURE_VECTOR_LOCATION --repo "${GITHUB_REPO}" --body "${AZURE_LOCATION}"
fi

echo ""
echo "✅ Bootstrap complete! Zero static cloud keys created."
echo "   Trigger initial golden vector seeding anytime with:"
echo "   gh workflow run weekly-golden-vectors.yml --repo ${GITHUB_REPO} -f mode=seed_pr"
