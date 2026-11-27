import base64
import json
import logging
import os
import functions_framework
from google.cloud import billing_v1
from google.cloud import iam_v1
import google.auth
from google.auth.transport.requests import Request
import urllib.request

logging.basicConfig(level=logging.INFO)


@functions_framework.cloud_event
def enforce_budget_cap(cloud_event):
    """Triggered by Cloud Billing Budget Pub/Sub alerts.
    If costAmount >= budgetAmount, immediately disables the GitHub OIDC WIF provider
    and detaches billing from the dedicated CI sandbox project.
    """
    raw_data = base64.b64decode(cloud_event.data["message"]["data"]).decode("utf-8")
    payload = json.loads(raw_data)

    cost_amount = float(payload.get("costAmount", 0.0))
    budget_amount = float(payload.get("budgetAmount", 25.0))
    project_id = os.environ["GCP_PROJECT_ID"]
    pool_id = os.environ["WIF_POOL_ID"]
    provider_id = os.environ["WIF_PROVIDER_ID"]

    logging.info("Budget check for %s: cost=$%.2f / cap=$%.2f", project_id, cost_amount, budget_amount)
    if cost_amount < budget_amount:
        return

    logging.critical("BUDGET CAP BREACHED ($%.2f >= $%.2f)! Engaging kill-switch.", cost_amount, budget_amount)

    # 1. Disable GitHub Actions Workload Identity Pool Provider via IAM REST API
    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    creds.refresh(Request())
    provider_url = (
        f"https://iam.googleapis.com/v1/projects/{project_id}/locations/global/"
        f"workloadIdentityPools/{pool_id}/providers/{provider_id}?updateMask=disabled"
    )
    req = urllib.request.Request(
        provider_url,
        data=json.dumps({"disabled": True}).encode("utf-8"),
        headers={
            "Authorization": f"Bearer {creds.token}",
            "Content-Type": "application/json",
        },
        method="PATCH",
    )
    with urllib.request.urlopen(req, timeout=15) as resp:
        logging.critical("Disabled WIF provider (%s): HTTP %s", provider_id, resp.status)

    # 2. Detach Billing Account from the isolated CI sandbox project
    billing_client = billing_v1.CloudBillingClient()
    billing_client.update_project_billing_info(
        name=f"projects/{project_id}",
        project_billing_info=billing_v1.ProjectBillingInfo(billing_account_name=""),
    )
    logging.critical("Detached billing from project %s.", project_id)
