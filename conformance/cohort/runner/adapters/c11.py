"""C-11 Adapter: Tier-2 Live Suite (genai-bedrock-aoai, workflows-stepfunctions, identity-cognito-entra)."""

from __future__ import annotations

import json
import uuid
from typing import Any

from .base import AdapterContext, AdapterResult, run_adapter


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

    # 1. genai-bedrock-aoai (AOAI chat completions + Bedrock /converse)
    aoai_reply = ctx.http_request(
        "genai-bedrock-aoai",
        "POST",
        "/openai/deployments/gpt-4o/chat/completions?api-version=2024-10-21",
        headers={**auth, "Content-Type": "application/json"},
        body=json.dumps(
            {
                "messages": [{"role": "user", "content": f"Reply with pong-{tag}"}],
                "max_tokens": 32,
            }
        ),
        timeout=60.0,
    )
    ctx.assert_status(aoai_reply, 200, "C-11 AOAI chat/completions")

    bedrock_reply = ctx.http_request(
        "genai-bedrock-aoai",
        "POST",
        "/model/us.anthropic.claude-sonnet-4/converse",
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
    ctx.assert_status(bedrock_reply, 200, "C-11 Bedrock /converse")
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
        try:
            sfn.delete_state_machine(stateMachineArn=sm_res["stateMachineArn"])
        except Exception:
            pass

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
