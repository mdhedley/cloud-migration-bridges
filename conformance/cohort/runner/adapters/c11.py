"""C-11 Adapter: Tier-2 Live Suite (genai-bedrock-aoai, workflows-stepfunctions, identity-cognito-entra)."""

from __future__ import annotations

import json
import logging
import uuid
from typing import Any

from .base import AdapterContext, AdapterResult, HttpReply, run_adapter

_LOG = logging.getLogger(__name__)


def _assert_third_party_model_or_quota_429(
    ctx: AdapterContext,
    reply: HttpReply,
    label: str,
    checks: list[str],
    skip_check: str,
) -> bool:
    """Assert HTTP 200 for a third-party Model Garden publisher, soft-warning only on upstream GCP 429 quota."""
    if reply.status == 200:
        return True
    origin = reply.headers.get("x-bridge-error-origin", "").lower()
    if reply.status == 429 and origin == "gcp-quota":
        _LOG.warning(
            "%s hit external Vertex AI quota cap (HTTP 429, X-Bridge-Error-Origin=%s); skipping third-party publisher assertion: %s",
            label,
            origin,
            reply.text()[:300],
        )
        checks.append(skip_check)
        return False
    ctx.assert_status(reply, 200, label)
    return True


def _execute(ctx: AdapterContext, checks: list[str]) -> dict[str, Any]:
    primary = ctx.checkout.primary_dir
    assert any(primary.rglob("*.json")), "C-11 aws-stepfunctions-examples missing ASL JSON"
    for c_url, c_dir in ctx.checkout.companion_dirs.items():
        if "openai-python" in c_url:
            assert (c_dir / "src" / "openai").is_dir()
        if "microsoft-authentication-library" in c_url:
            assert (c_dir / "package.json").is_file() or (c_dir / "lib").is_dir()
    checks.append("tier2_pinned_repos_verified")

    tag = uuid.uuid4().hex[:8]
    actor = f"c11-{ctx.run_id}-{tag}@corp.com"
    oid = str(uuid.uuid5(uuid.NAMESPACE_DNS, actor))
    tok = ctx.mint_jwt(actor, oid=oid)
    audit_hdrs = ctx.audit_headers("C11.Tier2Live", actor=actor)
    ctx.evidence.record_audit_marker(
        cohort_id="C-11",
        request_reason=audit_hdrs["X-Goog-Request-Reason"],
        custom_actor=actor,
        federated_subject=actor,
    )
    auth = {"Authorization": f"Bearer {tok}", **audit_hdrs}

    # 1. genai-bedrock-aoai (F48 strict 4-tier zero-forced-migration live checks)
    # 1a. Anthropic same-family on Bedrock (:rawPredict on global)
    bedrock_reply = ctx.http_request(
        "genai-bedrock-aoai",
        "POST",
        "/model/global.anthropic.claude-sonnet-4-6/converse",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps(
            {
                "messages": [
                    {"role": "user", "content": [{"text": f"Acknowledge C-11 {tag}"}]}
                ]
            }
        ),
        timeout=60.0,
    )
    _assert_third_party_model_or_quota_429(
        ctx,
        bedrock_reply,
        "C-11 Bedrock Anthropic /converse (claude-sonnet-4-6)",
        checks,
        "genai_bedrock_anthropic_quota_429_skipped",
    )

    # 1b. OpenAI same-family on AOAI (/chat/completions -> gpt-6-luna + native /openai/v1/responses)
    aoai_reply = ctx.http_request(
        "genai-bedrock-aoai",
        "POST",
        "/openai/deployments/gpt-6-luna/chat/completions?api-version=2024-10-21",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps(
            {
                "messages": [{"role": "user", "content": f"Reply with pong-{tag}"}],
                "max_tokens": 32,
            }
        ),
        timeout=60.0,
    )
    _assert_third_party_model_or_quota_429(
        ctx,
        aoai_reply,
        "C-11 AOAI gpt-6-luna chat/completions -> OpenAI Publisher",
        checks,
        "genai_aoai_openai_chat_quota_429_skipped",
    )

    responses_reply = ctx.http_request(
        "genai-bedrock-aoai",
        "POST",
        "/openai/v1/responses",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps(
            {
                "model": "gpt-6-luna",
                "input": f"Reply with pong-{tag}",
                "max_output_tokens": 32,
            }
        ),
        timeout=60.0,
    )
    _assert_third_party_model_or_quota_429(
        ctx,
        responses_reply,
        "C-11 AOAI native /openai/v1/responses (gpt-6-luna)",
        checks,
        "genai_aoai_openai_responses_quota_429_skipped",
    )

    # 1c. Explicit Gemini 4 pass-through on AOAI SDK (zero SDK rewrite; max_tokens=256 for dynamic thinking)
    gemini4_reply = ctx.http_request(
        "genai-bedrock-aoai",
        "POST",
        "/openai/deployments/gemini-4-hydrogen/chat/completions?api-version=2024-10-21",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps(
            {
                "messages": [{"role": "user", "content": f"Reply with gemini4-{tag}"}],
                "max_tokens": 256,
            }
        ),
        timeout=60.0,
    )
    ctx.assert_status(gemini4_reply, 200, "C-11 AOAI direct Gemini 4 pass-through (gemini-4-hydrogen)")

    # 1d. Fail-closed unsupported checks (zero silent model swaps)
    nova_reply = ctx.http_request(
        "genai-bedrock-aoai",
        "POST",
        "/model/amazon.nova-pro-v1:0/converse",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps(
            {
                "messages": [
                    {"role": "user", "content": [{"text": f"Reject C-11 {tag}"}]}
                ]
            }
        ),
        timeout=30.0,
    )
    ctx.assert_status(nova_reply, 400, "C-11 Bedrock unmapped amazon.nova-pro-v1:0 fail-closed 400")
    if nova_reply.headers.get("x-bridge-error-origin") != "bridge-semantic-strict":
        raise AssertionError(
            f"C-11 Bedrock unmapped expected X-Bridge-Error-Origin=bridge-semantic-strict, got {nova_reply.headers.get('x-bridge-error-origin')!r}"
        )

    unmapped_aoai_reply = ctx.http_request(
        "genai-bedrock-aoai",
        "POST",
        "/openai/deployments/my-unmapped-deployment/chat/completions?api-version=2024-10-21",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps(
            {
                "messages": [{"role": "user", "content": f"Reject C-11 {tag}"}],
            }
        ),
        timeout=30.0,
    )
    ctx.assert_status(unmapped_aoai_reply, 404, "C-11 AOAI unmapped deployment fail-closed 404")
    if unmapped_aoai_reply.headers.get("x-bridge-error-origin") != "bridge-semantic-strict":
        raise AssertionError(
            f"C-11 AOAI unmapped expected X-Bridge-Error-Origin=bridge-semantic-strict, got {unmapped_aoai_reply.headers.get('x-bridge-error-origin')!r}"
        )

    checks.append("genai_bedrock_aoai_live")

    # 2. workflows-stepfunctions (CreateStateMachine / StartExecution / DescribeExecution)
    asl_def = json.dumps(
        {
            "Comment": "C-11 Cohort ASL",
            "StartAt": "Done",
            "States": {"Done": {"Type": "Pass", "Result": {"ok": True}, "End": True}},
        }
    )
    sfn = ctx.make_boto3_client(
        "stepfunctions", "workflows-stepfunctions", audit_op="states.StartExecution", actor=actor
    )
    sm_name = f"cohort-{ctx.run_id}-c11-{tag}"
    sm_res = sfn.create_state_machine(
        name=sm_name,
        definition=asl_def,
        roleArn="arn:aws:iam::000000000000:role/cohort-sfn",
    )
    try:
        exec_res = sfn.start_execution(
            stateMachineArn=sm_res["stateMachineArn"],
            name=f"exec-{tag}",
            input=json.dumps({"cohort": "C-11", "tag": tag}),
        )
        desc = sfn.describe_execution(executionArn=exec_res["executionArn"])
        if desc.get("status") not in ("RUNNING", "SUCCEEDED"):
            raise AssertionError(f"C-11 StepFunctions unexpected execution status: {desc!r}")
        checks.append("workflows_stepfunctions_asl_live")
    finally:
        from botocore.exceptions import BotoCoreError, ClientError

        try:
            sfn.delete_state_machine(stateMachineArn=sm_res["stateMachineArn"])
        except (BotoCoreError, ClientError, OSError) as exc:
            _LOG.warning("C-11 cleanup delete_state_machine failed: %s", exc)

    # 3. identity-cognito-entra (OIDC discovery + beforeSignIn claims_overflow enforcement)
    disc_reply = ctx.http_request(
        "identity-cognito-entra",
        "GET",
        "/contoso.onmicrosoft.com/B2C_1_susi/v2.0/.well-known/openid-configuration",
        headers=audit_hdrs,
    )
    ctx.assert_status(disc_reply, 200, "C-11 OIDC discovery")
    if "jwks_uri" not in disc_reply.text():
        raise AssertionError(f"C-11 OIDC discovery missing jwks_uri: {disc_reply.text()}")

    overflow_reply = ctx.http_request(
        "identity-cognito-entra",
        "POST",
        "/_blocking/beforeSignIn",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps(
            {
                "uid": f"c11-{ctx.run_id}",
                "userRecord": {
                    "uid": f"c11-{ctx.run_id}",
                    "email": f"c11-{ctx.run_id}@example.com",
                },
                "customClaims": {"bulk": "x" * 1500},
            }
        ),
    )
    ctx.assert_status(overflow_reply, 200, "C-11 beforeSignIn claims_overflow")
    if "claims_overflow" not in overflow_reply.text():
        raise AssertionError(f"C-11 expected claims_overflow pointer: {overflow_reply.text()}")
    checks.append("identity_cognito_entra_oidc_and_claims_overflow")

    return {"state_machine_arn": sm_res["stateMachineArn"], "execution_arn": exec_res["executionArn"]}


def run(ctx: AdapterContext) -> AdapterResult:
    return run_adapter("C-11", _execute, ctx)
