# Multi-Cloud CI & Golden Vector Bootstrap (`infra/ci-bootstrap/`)

This directory automates the one-time setup and stateless OIDC trust maintenance across **GCP**, **AWS**, **Azure**, and **GitHub** for `mdhedley/cloud-migration-bridges` using **100% keyless OIDC federation** and hard FinOps budget guardrails:

- [`gcp/main.tf`](gcp/main.tf) — Enables required GCP APIs on `gcp-migration-bridges-ci`, creates the GitHub Actions WIF Pool (`github-actions-ci-pool` / `github-oidc`), Bridge Federated Test Pool, persistent `SOFTWARE` KMS KeyRing, 3-day Artifact Registry repo, Data Access Audit Logs (`1-day` CI retention), `100-PU` Spanner quota cap, 30-minute [`janitor/reap.sh`](gcp/janitor/reap.sh) TTL Reaper, and [`killswitch/main.py`](gcp/killswitch/main.py) **\$25/month** hard billing circuit breaker.
- [`aws/main.tf`](aws/main.tf) — Creates the AWS GitHub OIDC Provider, `GcpBridgeGoldenVectorRecorder` IAM role locked strictly to `gcp-bridge-vec-*` resources, an optional single persistent KMS test key, and a **\$10/month** AWS Budget alert.
- [`azure/main.tf`](azure/main.tf) — Creates `rg-gcp-bridge-vectors`, Entra ID Resource & CI Client App Registrations with GitHub OIDC Federated Credentials, least-privilege resource-group RBAC, and a **\$10/month** Azure Consumption Budget alert.
- [`bootstrap-all.sh`](bootstrap-all.sh) — Runs all three Terraform stacks in sequence for `mdhedley/cloud-migration-bridges` and wires GitHub Environments, Reviewer Gates, Labels, and Repository Variables automatically via `gh`.
- [`update-oidc-repo.sh`](update-oidc-repo.sh) — Stateless, idempotent OIDC trust updater (no `.tfstate` required) that queries `gh api repos/<owner>/<repo>/actions/oidc/customization/sub` and updates live GCP WIF provider/SA bindings (`--account=ci-maintainer@example.com --project=gcp-migration-bridges-ci`), Azure Entra federated credentials, and AWS IAM role assume-role policy.

## Manual AWS CLI Session Refresh & OIDC Resync

If the weekly golden vector probe reports an AWS OIDC failure or `update-oidc-repo.sh` reports an expired AWS CLI session, refresh your local AWS session manually and resync the IAM role trust policy:

```bash
aws login   # or: aws sso login
aws sts get-caller-identity --region us-east-2

GCP_ACCOUNT=ci-maintainer@example.com \
AZURE_APP_ID=00000000-0000-0000-0000-000000000000 \
AWS_ACCOUNT_ID=000000000000 \
AWS_REGION=us-east-2 \
REQUIRE_AWS=true \
  ./infra/ci-bootstrap/update-oidc-repo.sh
```

Set `SKIP_AZURE=true` if only resyncing GCP and AWS, or omit `GCP_ACCOUNT` / `AWS_ACCOUNT_ID` to use your active `gcloud` account and resolved `aws sts get-caller-identity` account ID.

## Post-Public Maintainer Checklist

Complete the following repository settings in GitHub immediately after flipping `mdhedley/cloud-migration-bridges` from `PRIVATE` to `PUBLIC`:

1. **Required Reviewer on GitHub Environment `gcp-live-train`**: Under **Settings -> Environments -> `gcp-live-train`**, add `@mdhedley` as a Required Reviewer so `pull_request_target` canary runs gated by `live-gcp-canary` require explicit maintainer approval before obtaining GCP WIF credentials.
2. **Branch Rulesets on `main` and `staging`**: Enforce PR-only updates with required status checks (including `layer3-live-certified` on `main` for `staging -> main` `--merge` promotions).
3. **Private Vulnerability Reporting**: Enable under **Settings -> Code security -> Private vulnerability reporting**.
4. **Secret Scanning & Push Protection**: Enable both **Secret scanning** and **Push protection** under **Settings -> Code security**.
5. **Dependabot Alerts & Security Updates**: Enable **Dependabot alerts** and **Dependabot security updates** under **Settings -> Code security**.
