#!/usr/bin/env bash
# ==============================================================================
# Stateless, Idempotent Live OIDC Trust Updater (Zero .tfstate Required)
# Updates GitHub Actions OIDC trust conditions/subjects across GCP, Azure, and
# AWS after a repository rename or sub_claim_prefix update.
# ==============================================================================
set -euo pipefail

if [[ -d "${HOME}/.local/bin" ]]; then
  export PATH="${HOME}/.local/bin:${PATH}"
fi

GITHUB_REPO="${GITHUB_REPO:-mdhedley/cloud-migration-bridges}"
OLD_GITHUB_REPO="${OLD_GITHUB_REPO:-mdhedley/cloud-migration-bridges}"

GCP_ACCOUNT="${GCP_ACCOUNT:-}"
GCP_PROJECT_ID="${GCP_PROJECT_ID:-gcp-migration-bridges-ci}"
GCP_WIF_POOL="${GCP_WIF_POOL:-github-actions-ci-pool}"
GCP_WIF_PROVIDER="${GCP_WIF_PROVIDER:-github-oidc}"
GCP_TRAIN_SA="${GCP_TRAIN_SA:-ci-train-runner@gcp-migration-bridges-ci.iam.gserviceaccount.com}"

AZURE_APP_ID="${AZURE_APP_ID:-}"
SKIP_AZURE="${SKIP_AZURE:-false}"

AWS_ROLE_NAME="${AWS_ROLE_NAME:-GcpBridgeGoldenVectorRecorder}"
AWS_ACCOUNT_ID="${AWS_ACCOUNT_ID:-}"
AWS_REGION="${AWS_REGION:-us-east-2}"
REQUIRE_AWS="${REQUIRE_AWS:-false}"

GCLOUD_ARGS=(--project="${GCP_PROJECT_ID}")
if [[ -n "${GCP_ACCOUNT}" ]]; then
  GCLOUD_ARGS+=(--account="${GCP_ACCOUNT}")
fi

if ! command -v gh >/dev/null 2>&1; then
  echo "ERROR: 'gh' CLI is required to query GitHub OIDC customization." >&2
  exit 1
fi

SUB_PREFIX="$(gh api "repos/${GITHUB_REPO}/actions/oidc/customization/sub" --jq '.sub_claim_prefix // empty')"
if [[ -z "${SUB_PREFIX}" ]]; then
  echo "ERROR: Empty sub_claim_prefix from gh api repos/${GITHUB_REPO}/actions/oidc/customization/sub" >&2
  exit 1
fi

GITHUB_REPO_OWNER_ID="$(gh api "repos/${GITHUB_REPO}" --jq '.owner.id')"
if [[ ! "${GITHUB_REPO_OWNER_ID}" =~ ^[0-9]+$ ]]; then
  echo "ERROR: Failed to resolve numeric owner ID for ${GITHUB_REPO}." >&2
  exit 1
fi

echo "==> Resolved GitHub OIDC config:"
echo "    GITHUB_REPO=${GITHUB_REPO}"
echo "    GITHUB_REPO_OWNER_ID=${GITHUB_REPO_OWNER_ID}"
echo "    SUB_PREFIX=${SUB_PREFIX}"

# ------------------------------------------------------------------------------
# 1. GCP Workload Identity Federation + Service Account IAM Binding
#    (Passes --account only when GCP_ACCOUNT is explicitly set.)
# ------------------------------------------------------------------------------
echo "==> [1/3] Updating GCP WIF provider & Workload Identity User IAM binding..."
GCP_PROJECT_NUMBER="$(gcloud "${GCLOUD_ARGS[@]}" \
  projects describe "${GCP_PROJECT_ID}" --format='value(projectNumber)')"

gcloud "${GCLOUD_ARGS[@]}" \
  iam workload-identity-pools providers update-oidc "${GCP_WIF_PROVIDER}" \
  --workload-identity-pool="${GCP_WIF_POOL}" \
  --location="global" \
  --attribute-mapping="google.subject=assertion.sub,attribute.actor=assertion.actor,attribute.repository=assertion.repository,attribute.repository_owner_id=assertion.repository_owner_id,attribute.job_workflow_ref=assertion.job_workflow_ref,attribute.environment=assertion.environment,attribute.ref=assertion.ref" \
  --attribute-condition="assertion.repository == '${GITHUB_REPO}' && assertion.repository_owner_id == '${GITHUB_REPO_OWNER_ID}' && assertion.environment == 'gcp-live-train' && (assertion.job_workflow_ref == '${GITHUB_REPO}/.github/workflows/weekly-layer3-train.yml@refs/heads/main' || assertion.job_workflow_ref == '${GITHUB_REPO}/.github/workflows/weekly-layer3-train.yml@refs/heads/staging')" >/dev/null

NEW_PRINCIPAL_SET="principalSet://iam.googleapis.com/projects/${GCP_PROJECT_NUMBER}/locations/global/workloadIdentityPools/${GCP_WIF_POOL}/attribute.repository/${GITHUB_REPO}"
OLD_PRINCIPAL_SET="principalSet://iam.googleapis.com/projects/${GCP_PROJECT_NUMBER}/locations/global/workloadIdentityPools/${GCP_WIF_POOL}/attribute.repository/${OLD_GITHUB_REPO}"

gcloud "${GCLOUD_ARGS[@]}" \
  iam service-accounts add-iam-policy-binding "${GCP_TRAIN_SA}" \
  --role="roles/iam.workloadIdentityUser" \
  --member="${NEW_PRINCIPAL_SET}" >/dev/null

if [[ "${OLD_GITHUB_REPO}" != "${GITHUB_REPO}" ]]; then
  CURRENT_POLICY="$(gcloud "${GCLOUD_ARGS[@]}" \
    iam service-accounts get-iam-policy "${GCP_TRAIN_SA}" --format=json)"
  if printf '%s' "${CURRENT_POLICY}" | grep -Fq "${OLD_PRINCIPAL_SET}"; then
    gcloud "${GCLOUD_ARGS[@]}" \
      iam service-accounts remove-iam-policy-binding "${GCP_TRAIN_SA}" \
      --role="roles/iam.workloadIdentityUser" \
      --member="${OLD_PRINCIPAL_SET}" >/dev/null
    echo "    Removed stale GCP WIF binding: ${OLD_PRINCIPAL_SET}"
  fi
fi
echo "    Updated GCP WIF provider '${GCP_WIF_PROVIDER}' and SA '${GCP_TRAIN_SA}'."

# ------------------------------------------------------------------------------
# 2. Azure Entra ID App Federated Identity Credentials
# ------------------------------------------------------------------------------
echo "==> [2/3] Updating Azure Entra ID federated identity credentials..."
AZURE_STATUS="updated"
update_azure_fic() {
  local cred_name="$1"
  local env_name="$2"
  local cred_id
  cred_id="$(az ad app federated-credential list --id "${AZURE_APP_ID}" \
    --query "[?name=='${cred_name}'].id | [0]" -o tsv)"
  if [[ -z "${cred_id}" ]]; then
    echo "ERROR: Azure federated credential '${cred_name}' not found on app ${AZURE_APP_ID}" >&2
    exit 1
  fi
  local target_subject="${SUB_PREFIX}:environment:${env_name}"
  az ad app federated-credential update \
    --id "${AZURE_APP_ID}" \
    --federated-credential-id "${cred_id}" \
    --parameters "{\"subject\":\"${target_subject}\"}" >/dev/null
  echo "    Updated Azure FIC '${cred_name}' (${cred_id}) -> ${target_subject}"
}

if [[ "${SKIP_AZURE}" == "true" ]]; then
  AZURE_STATUS="skipped"
  echo "    Skipped Azure Entra ID update (SKIP_AZURE=true)."
else
  if [[ -z "${AZURE_APP_ID}" ]]; then
    echo "ERROR: AZURE_APP_ID is required unless SKIP_AZURE=true." >&2
    echo "       Example: export AZURE_APP_ID=00000000-0000-0000-0000-000000000000" >&2
    echo "       Example: export GCP_ACCOUNT=ci-maintainer@example.com" >&2
    exit 1
  fi
  update_azure_fic "github-golden-vector-capture" "golden-vector-capture"
  update_azure_fic "github-layer3-train-jwt-minter" "gcp-live-train"
fi

# ------------------------------------------------------------------------------
# 3. AWS IAM Role Assume-Role Policy (non-fatal unless REQUIRE_AWS=true)
# ------------------------------------------------------------------------------
echo "==> [3/3] Updating AWS IAM role '${AWS_ROLE_NAME}' trust policy (region=${AWS_REGION})..."
AWS_STATUS="updated"
if aws sts get-caller-identity --region "${AWS_REGION}" >/dev/null 2>&1; then
  if [[ -z "${AWS_ACCOUNT_ID}" ]]; then
    AWS_ACCOUNT_ID="$(aws sts get-caller-identity --region "${AWS_REGION}" --query Account --output text)"
  fi
  if [[ -z "${AWS_ACCOUNT_ID}" ]]; then
    echo "ERROR: Unable to resolve AWS_ACCOUNT_ID; set export AWS_ACCOUNT_ID=000000000000." >&2
    exit 1
  fi
  SUB_PRIMARY="${SUB_PREFIX}:environment:golden-vector-capture"
  SUB_LEGACY="repo:${GITHUB_REPO}:environment:golden-vector-capture"
  if [[ "${SUB_PRIMARY}" == "${SUB_LEGACY}" ]]; then
    SUB_CLAIMS_JSON="\"${SUB_PRIMARY}\""
  else
    SUB_CLAIMS_JSON="\"${SUB_PRIMARY}\",
            \"${SUB_LEGACY}\""
  fi
  TRUST_DOC="$(cat <<EOF
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::${AWS_ACCOUNT_ID}:oidc-provider/token.actions.githubusercontent.com"
      },
      "Action": [
        "sts:AssumeRoleWithWebIdentity",
        "sts:TagSession"
      ],
      "Condition": {
        "StringEquals": {
          "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
          "token.actions.githubusercontent.com:sub": [
            ${SUB_CLAIMS_JSON}
          ]
        }
      }
    }
  ]
}
EOF
)"
  aws iam update-assume-role-policy \
    --region "${AWS_REGION}" \
    --role-name "${AWS_ROLE_NAME}" \
    --policy-document "${TRUST_DOC}"
  echo "    Updated AWS IAM role '${AWS_ROLE_NAME}' (account ${AWS_ACCOUNT_ID}, region ${AWS_REGION}, subjects=${SUB_PRIMARY}${SUB_LEGACY:+,${SUB_LEGACY}})."
else
  AWS_STATUS="skipped_session_expired"
  echo "WARN: AWS CLI session is expired or not authenticated; skipping AWS IAM trust policy update." >&2
  echo "      Refresh your AWS CLI session manually and re-run:" >&2
  echo "        aws login   # or: aws sso login" >&2
  echo "        aws sts get-caller-identity --region ${AWS_REGION}" >&2
  echo "        GCP_ACCOUNT=ci-maintainer@example.com AZURE_APP_ID=00000000-0000-0000-0000-000000000000 AWS_ACCOUNT_ID=000000000000 AWS_REGION=${AWS_REGION} REQUIRE_AWS=true ./infra/ci-bootstrap/update-oidc-repo.sh" >&2
  if [[ "${REQUIRE_AWS}" == "true" ]]; then
    echo "ERROR: REQUIRE_AWS=true and AWS CLI session is not active." >&2
    exit 1
  fi
fi

echo ""
echo "==> OIDC update summary: GCP=updated Azure=${AZURE_STATUS} AWS=${AWS_STATUS}"
