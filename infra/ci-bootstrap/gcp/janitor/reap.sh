#!/usr/bin/env bash
set -euo pipefail

NOW=$(date +%s)
echo "[ci-ttl-reaper] Starting sweep at epoch=${NOW} in project=${GCP_PROJECT_ID}"

declare -A EXPIRED_RUNS=()

record_run_id() {
  local rid="$1"
  if [ -n "${rid}" ]; then
    EXPIRED_RUNS["${rid}"]=1
  fi
}

# 1. Reap expired Eventarc triggers -> channels -> message-buses (triggers & channels before buses)
for subcmd in triggers channels message-buses; do
  while IFS=$'\t' read -r full_name rid; do
    [ -z "${full_name}" ] && continue
    res="${full_name##*/}"
    record_run_id "${rid}"
    echo "[ci-ttl-reaper] Deleting expired Eventarc ${subcmd}: ${res}"
    gcloud eventarc "${subcmd}" delete "${res}" --project="${GCP_PROJECT_ID}" --location="${GCP_REGION}" --quiet || true
  done < <( (gcloud eventarc "${subcmd}" list --project="${GCP_PROJECT_ID}" --location="${GCP_REGION}" \
    --filter="labels.ci_ephemeral=true" --format="value(name,labels.expires_epoch,labels.run_id)" 2>/dev/null || true) \
    | awk -F'\t' -v now="${NOW}" '$2 ~ /^[0-9]+$/ && ($2 + 0) < (now + 0) {print $1 "\t" $3}' )
done

# 2. Reap expired Cloud Run services labeled ci_ephemeral=true
while IFS=$'\t' read -r svc rid; do
  [ -z "${svc}" ] && continue
  svc="${svc##*/}"
  record_run_id "${rid}"
  echo "[ci-ttl-reaper] Deleting expired Cloud Run service: ${svc}"
  gcloud run services delete "${svc}" --project="${GCP_PROJECT_ID}" --region="${GCP_REGION}" --quiet || true
done < <( (gcloud run services list --project="${GCP_PROJECT_ID}" --region="${GCP_REGION}" \
  --filter="metadata.labels.ci_ephemeral=true" --format="value(metadata.name,metadata.labels.expires_epoch,metadata.labels.run_id)" 2>/dev/null || true) \
  | awk -F'\t' -v now="${NOW}" '$2 ~ /^[0-9]+$/ && ($2 + 0) < (now + 0) {print $1 "\t" $3}' )

# 3. Reap expired Pub/Sub subscriptions (before topics)
while IFS=$'\t' read -r sub rid; do
  [ -z "${sub}" ] && continue
  sub="${sub##*/}"
  record_run_id "${rid}"
  echo "[ci-ttl-reaper] Deleting expired Pub/Sub subscription: ${sub}"
  gcloud pubsub subscriptions delete "${sub}" --project="${GCP_PROJECT_ID}" --quiet || true
done < <( (gcloud pubsub subscriptions list --project="${GCP_PROJECT_ID}" \
  --filter="labels.ci_ephemeral=true" --format="value(name,labels.expires_epoch,labels.run_id)" 2>/dev/null || true) \
  | awk -F'\t' -v now="${NOW}" '$2 ~ /^[0-9]+$/ && ($2 + 0) < (now + 0) {print $1 "\t" $3}' )

# 4. Reap expired Pub/Sub topics
while IFS=$'\t' read -r top rid; do
  [ -z "${top}" ] && continue
  top="${top##*/}"
  record_run_id "${rid}"
  echo "[ci-ttl-reaper] Deleting expired Pub/Sub topic: ${top}"
  gcloud pubsub topics delete "${top}" --project="${GCP_PROJECT_ID}" --quiet || true
done < <( (gcloud pubsub topics list --project="${GCP_PROJECT_ID}" \
  --filter="labels.ci_ephemeral=true" --format="value(name,labels.expires_epoch,labels.run_id)" 2>/dev/null || true) \
  | awk -F'\t' -v now="${NOW}" '$2 ~ /^[0-9]+$/ && ($2 + 0) < (now + 0) {print $1 "\t" $3}' )

# 5. Reap expired Cloud Spanner instances labeled ci_ephemeral=true
while IFS=$'\t' read -r inst rid; do
  [ -z "${inst}" ] && continue
  inst="${inst##*/}"
  record_run_id "${rid}"
  echo "[ci-ttl-reaper] Deleting expired Spanner instance: ${inst}"
  gcloud spanner instances delete "${inst}" --project="${GCP_PROJECT_ID}" --quiet || true
done < <( (gcloud spanner instances list --project="${GCP_PROJECT_ID}" \
  --filter="labels.ci_ephemeral=true" --format="value(name,labels.expires_epoch,labels.run_id)" 2>/dev/null || true) \
  | awk -F'\t' -v now="${NOW}" '$2 ~ /^[0-9]+$/ && ($2 + 0) < (now + 0) {print $1 "\t" $3}' )

# 6. Reap expired Cloud Bigtable instances labeled ci_ephemeral=true
while IFS=$'\t' read -r bt rid; do
  [ -z "${bt}" ] && continue
  bt="${bt##*/}"
  record_run_id "${rid}"
  echo "[ci-ttl-reaper] Deleting expired Bigtable instance: ${bt}"
  gcloud bigtable instances delete "${bt}" --project="${GCP_PROJECT_ID}" --quiet || true
done < <( (gcloud bigtable instances list --project="${GCP_PROJECT_ID}" \
  --filter="labels.ci_ephemeral=true" --format="value(name,labels.expires_epoch,labels.run_id)" 2>/dev/null || true) \
  | awk -F'\t' -v now="${NOW}" '$2 ~ /^[0-9]+$/ && ($2 + 0) < (now + 0) {print $1 "\t" $3}' )

# 7. Reap expired GCS buckets labeled ci_ephemeral=true (never touch -tfstate)
while IFS=$'\t' read -r bkt rid; do
  [ -z "${bkt}" ] && continue
  bkt="${bkt#gs://}"
  bkt="${bkt%/}"
  case "${bkt}" in
    *-tfstate) continue ;;
  esac
  record_run_id "${rid}"
  echo "[ci-ttl-reaper] Deleting expired GCS bucket: gs://${bkt}"
  gcloud storage rm -r "gs://${bkt}" --quiet || true
done < <( (gcloud storage buckets list --project="${GCP_PROJECT_ID}" \
  --filter="labels.ci_ephemeral=true" --format="value(name,labels.expires_epoch,labels.run_id)" 2>/dev/null || true) \
  | awk -F'\t' -v now="${NOW}" '$2 ~ /^[0-9]+$/ && ($2 + 0) < (now + 0) {print $1 "\t" $3}' )

# 8. Reap expired Secret Manager secrets labeled ci_ephemeral=true
while IFS=$'\t' read -r sec rid; do
  [ -z "${sec}" ] && continue
  sec="${sec##*/}"
  record_run_id "${rid}"
  echo "[ci-ttl-reaper] Deleting expired Secret Manager secret: ${sec}"
  gcloud secrets delete "${sec}" --project="${GCP_PROJECT_ID}" --quiet || true
done < <( (gcloud secrets list --project="${GCP_PROJECT_ID}" \
  --filter="labels.ci_ephemeral=true" --format="value(name,labels.expires_epoch,labels.run_id)" 2>/dev/null || true) \
  | awk -F'\t' -v now="${NOW}" '$2 ~ /^[0-9]+$/ && ($2 + 0) < (now + 0) {print $1 "\t" $3}' )

# 9. Reap label-less Firestore databases matching expired runs or aged cohort-* (> 1h), never (default)
while IFS=$'\t' read -r db_raw create_ts; do
  [ -z "${db_raw}" ] && continue
  db="${db_raw##*/}"
  [ "${db}" = "(default)" ] && continue
  should_del=0
  if [[ "${db}" =~ ^cohort-(.+)$ ]] && [ -n "${EXPIRED_RUNS[${BASH_REMATCH[1]}]:-}" ]; then
    should_del=1
  elif [[ "${db}" == cohort-* ]] && [ -n "${create_ts}" ]; then
    create_ep=$(date -d "${create_ts}" +%s 2>/dev/null || echo "")
    if [ -n "${create_ep}" ] && [ "${create_ep}" -lt "$(( NOW - 3600 ))" ]; then
      should_del=1
    fi
  fi
  if [ "${should_del}" -eq 1 ]; then
    echo "[ci-ttl-reaper] Deleting expired/aged Firestore database: ${db}"
    gcloud firestore databases delete --database="${db}" --project="${GCP_PROJECT_ID}" --quiet || true
  fi
done < <(gcloud firestore databases list --project="${GCP_PROJECT_ID}" --format="value(name,createTime)" 2>/dev/null || true)

# 10. Reap label-less Cloud Tasks queues matching expired runs (cohort-<run_id>-tasks)
while IFS= read -r q_raw; do
  [ -z "${q_raw}" ] && continue
  q="${q_raw##*/}"
  if [[ "${q}" =~ ^cohort-(.+)-tasks$ ]] && [ -n "${EXPIRED_RUNS[${BASH_REMATCH[1]}]:-}" ]; then
    echo "[ci-ttl-reaper] Deleting expired Cloud Tasks queue: ${q}"
    gcloud tasks queues delete "${q}" --project="${GCP_PROJECT_ID}" --location="${GCP_REGION}" --quiet || true
  fi
done < <(gcloud tasks queues list --project="${GCP_PROJECT_ID}" --location="${GCP_REGION}" --format="value(name)" 2>/dev/null || true)

# 11. Reap label-less Cloud Workflows matching expired runs or aged cohort-*-c11-* (> 1h)
while IFS=$'\t' read -r wf_raw create_ts; do
  [ -z "${wf_raw}" ] && continue
  wf="${wf_raw##*/}"
  should_del=0
  if [[ "${wf}" =~ ^cohort-(.+)-c11- ]] && [ -n "${EXPIRED_RUNS[${BASH_REMATCH[1]}]:-}" ]; then
    should_del=1
  elif [[ "${wf}" == cohort-*-c11-* ]] && [ -n "${create_ts}" ]; then
    create_ep=$(date -d "${create_ts}" +%s 2>/dev/null || echo "")
    if [ -n "${create_ep}" ] && [ "${create_ep}" -lt "$(( NOW - 3600 ))" ]; then
      should_del=1
    fi
  fi
  if [ "${should_del}" -eq 1 ]; then
    echo "[ci-ttl-reaper] Deleting expired/aged Cloud Workflow: ${wf}"
    gcloud workflows delete "${wf}" --project="${GCP_PROJECT_ID}" --location="${GCP_REGION}" --quiet || true
  fi
done < <(gcloud workflows list --project="${GCP_PROJECT_ID}" --location="${GCP_REGION}" --format="value(name,createTime)" 2>/dev/null || true)

echo "[ci-ttl-reaper] Sweep complete."
