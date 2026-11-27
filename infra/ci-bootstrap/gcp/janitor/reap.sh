#!/usr/bin/env bash
set -euo pipefail

NOW=$(date +%s)
echo "[ci-ttl-reaper] Starting sweep at epoch=${NOW} in project=${GCP_PROJECT_ID}"

# 1. Reap expired Cloud Spanner instances labeled ci_ephemeral=true
for inst in $(gcloud spanner instances list --project="${GCP_PROJECT_ID}" \
  --filter="labels.ci_ephemeral=true" --format="value(name,labels.expires_epoch)" | awk -v now="${NOW}" '$2 != "" && $2 < now {print $1}'); do
  echo "[ci-ttl-reaper] Deleting expired Spanner instance: ${inst}"
  gcloud spanner instances delete "${inst}" --project="${GCP_PROJECT_ID}" --quiet || true
done

# 2. Reap expired Cloud Bigtable instances labeled ci_ephemeral=true
for bt in $(gcloud bigtable instances list --project="${GCP_PROJECT_ID}" \
  --filter="labels.ci_ephemeral=true" --format="value(name,labels.expires_epoch)" | awk -v now="${NOW}" '$2 != "" && $2 < now {print $1}'); do
  echo "[ci-ttl-reaper] Deleting expired Bigtable instance: ${bt}"
  gcloud bigtable instances delete "${bt}" --project="${GCP_PROJECT_ID}" --quiet || true
done

# 3. Reap expired Cloud Run services labeled ci_ephemeral=true
for svc in $(gcloud run services list --project="${GCP_PROJECT_ID}" --region="${GCP_REGION}" \
  --filter="metadata.labels.ci_ephemeral=true" --format="value(metadata.name,metadata.labels.expires_epoch)" | awk -v now="${NOW}" '$2 != "" && $2 < now {print $1}'); do
  echo "[ci-ttl-reaper] Deleting expired Cloud Run service: ${svc}"
  gcloud run services delete "${svc}" --project="${GCP_PROJECT_ID}" --region="${GCP_REGION}" --quiet || true
done

echo "[ci-ttl-reaper] Sweep complete."
