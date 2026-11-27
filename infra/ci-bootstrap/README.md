# Multi-Cloud CI & Golden Vector Bootstrap (`infra/ci-bootstrap/`)

This directory automates the entire one-time setup across **GCP**, **AWS**, **Azure**, and **GitHub** using **100% keyless OIDC federation** and hard FinOps budget guardrails:

- [`gcp/main.tf`](gcp/main.tf) — Enables all 23 GCP APIs, creates the GitHub Actions WIF Pool, Bridge Federated Test Pool, persistent `SOFTWARE` KMS KeyRing, 3-day Artifact Registry repo, Data Access Audit Logs (`1-day` CI retention), `100-PU` Spanner quota cap, 30-minute [`janitor/reap.sh`](gcp/janitor/reap.sh) TTL Reaper, and [`killswitch/main.py`](gcp/killswitch/main.py) **\$25/month** hard billing circuit breaker.
- [`aws/main.tf`](aws/main.tf) — Creates the AWS GitHub OIDC Provider, `GcpBridgeGoldenVectorRecorder` IAM role locked strictly to `gcp-bridge-vec-*` resources, a single persistent KMS test key, and a **\$10/month** AWS Budget alert.
- [`azure/main.tf`](azure/main.tf) — Creates `rg-gcp-bridge-vectors`, Entra ID Resource & CI Client App Registrations with GitHub OIDC Federated Credentials, least-privilege resource-group RBAC, and a **\$10/month** Azure Consumption Budget alert.
- [`bootstrap-all.sh`](bootstrap-all.sh) — Runs all three Terraform stacks in sequence and wires GitHub Environments, Reviewer Gates, Labels, and Repository Variables automatically via `gh`.
