from __future__ import annotations

import base64
import json
from typing import Any

import pytest
from gcp_migration_bridges.aws.stepfunctions import StepFunctionsBridgeClient as AwsSfnAlias
from gcp_migration_bridges.core import SchemaMode
from gcp_migration_bridges.workflows_stepfunctions import (
    AccessDeniedException,
    ExecutionAlreadyExists,
    ExecutionDoesNotExist,
    InMemoryWorkflowsTransport,
    InvalidExecutionInput,
    InvalidOutput,
    InvalidToken,
    StateMachineDoesNotExist,
    StepFunctionsBridgeClient,
    TaskTimedOut,
)
from google.cloud.workflows.executions_v1 import ExecutionsClient


def test_native_escape_hatch_schema_mode_and_actor_redaction() -> None:
    assert AwsSfnAlias is StepFunctionsBridgeClient
    tr = InMemoryWorkflowsTransport()
    client = StepFunctionsBridgeClient(project_id="prod-proj", region="us-central1", transport=tr)

    assert isinstance(client.native, ExecutionsClient)
    assert client.schema_mode == SchemaMode.BILINGUAL_NATIVE

    with pytest.raises(ValueError):
        StepFunctionsBridgeClient(schema_mode="BOGUS_MODE", transport=tr)

    scoped = client.for_audit_actor("alice@corp.com", oidc_token="eyJhbGciOiJSUzI1NiJ9.py-secret-jwt")
    assert "py-secret-jwt" not in repr(scoped)
    assert "py-secret-jwt" not in repr(scoped.bound_audit_actor)

    with client.with_audit_actor("bob@corp.com", reason="order-saga", oidc_token="eyJ.bob-py-secret") as act:
        assert "bob-py-secret" not in repr(act.effective_audit_actor())
        res = act.start_execution(
            stateMachineArn="arn:aws:states:us-east-1:123456789012:stateMachine:orders",
            name="exec-audit-1",
            input='{"orderId":"ord-9"}',
        )
        assert res["executionArn"].endswith(":execution:orders:exec-1")

    call = [c for c in tr.calls if c["op"] == "createExecution"][-1]
    assert "bob@corp.com" in call["headers"]["X-Goog-Request-Reason"]
    assert "src=sfn.StartExecution" in call["headers"]["X-Goog-Request-Reason"]
    assert call["headers"]["Authorization"] == "Bearer eyJ.bob-py-secret"
    assert call["headers"]["X-Bridge-Schema-Mode"] == "BILINGUAL_NATIVE"


def test_start_execution_idempotency_sync_describe_history_list_stop() -> None:
    tr = InMemoryWorkflowsTransport()
    tr.register_workflow(
        project_id="acme-prod",
        region="us-central1",
        workflow_id="orders",
        source_contents="main:\n  steps:\n    - done:\n        return: ok\n",
    )
    client = StepFunctionsBridgeClient(
        project_id="acme-prod",
        region="us-central1",
        transport=tr,
        schema_mode=SchemaMode.STRICT_ENVELOPE,
    )
    sm_arn = "arn:aws:states:us-east-1:123456789012:stateMachine:orders"

    with pytest.raises(InvalidExecutionInput):
        client.start_execution(stateMachineArn=sm_arn, name="bad-json", input="{bad")

    st1 = client.start_execution(stateMachineArn=sm_arn, name="dup-1", input='{"b":2,"a":1}')
    assert st1["_bridgeMeta"]["schemaMode"] == "STRICT_ENVELOPE"

    # Canonical whitespace/key-order equivalent returns idempotent response without creating another execution
    st2 = client.start_execution(stateMachineArn=sm_arn, name="dup-1", input='{ "a": 1, "b": 2 }')
    assert st2["executionArn"] == st1["executionArn"]
    assert st2["startDate"] == st1["startDate"]
    assert len([c for c in tr.calls if c["op"] == "createExecution"]) == 1

    # Different input on same name -> ExecutionAlreadyExists
    with pytest.raises(ExecutionAlreadyExists):
        client.start_execution(stateMachineArn=sm_arn, name="dup-1", input='{"a":99}')

    # Sync execution
    sync_out = client.start_sync_execution(stateMachineArn=sm_arn, name="sync-1", input='{"fast":true}')
    assert sync_out["status"] == "SUCCEEDED"
    assert json.loads(sync_out["output"])["input"] == {"fast": True}

    # Describe execution & history
    desc = client.describe_execution(executionArn=st1["executionArn"])
    assert desc["status"] == "SUCCEEDED"
    assert desc["_bridgeMeta"]["gcpState"] == "SUCCEEDED"

    hist = client.get_execution_history(executionArn=st1["executionArn"])
    types = [e["type"] for e in hist["events"]]
    assert types[0] == "ExecutionStarted"
    assert "TaskStateEntered" in types
    assert types[-1] == "ExecutionSucceeded"

    rev_hist = client.get_execution_history(executionArn=st1["executionArn"], reverseOrder=True, maxResults=2)
    assert rev_hist["events"][0]["type"] == "ExecutionSucceeded"
    assert len(rev_hist["events"]) == 2

    # List executions filtered
    listed = client.list_executions(stateMachineArn=sm_arn, statusFilter="SUCCEEDED")
    assert len(listed["executions"]) == 2
    assert client.list_executions(stateMachineArn=sm_arn, statusFilter="RUNNING")["executions"] == []

    # Callback execution -> StopExecution -> ABORTED
    cb_exec = client.start_execution(
        stateMachineArn=sm_arn,
        name="cancel-me",
        input='{"waitForCallback":true}',
    )
    assert "taskToken" in cb_exec
    stopped = client.stop_execution(executionArn=cb_exec["executionArn"])
    assert "stopDate" in stopped
    assert client.describe_execution(executionArn=cb_exec["executionArn"])["status"] == "ABORTED"

    # Unknown execution
    with pytest.raises(ExecutionDoesNotExist):
        client.describe_execution(executionArn="arn:aws:states:us-east-1:000000000000:execution:orders:missing")

    # DescribeStateMachine & CreateStateMachine cpguard
    sm = client.describe_state_machine(stateMachineArn=sm_arn)
    assert sm["name"] == "orders"
    assert "main:" in sm["definition"]
    with pytest.raises(AccessDeniedException) as denied:
        client.create_state_machine(name="new-wf", definition='{"StartAt":"A","States":{"A":{"Type":"Pass","End":true}}}', roleArn="arn:aws:iam::0:role/r")
    assert denied.value.error_origin == "bridge-cpguard"


def test_callbacks_padded_unpadded_base64url_failure_heartbeat_and_custom_transport() -> None:
    class _CustomTransport:
        def __init__(self) -> None:
            self.state = "ACTIVE"
            self.result = ""

        def create_execution(self, *, parent: str, argument: str, call_log_level: str, headers: dict[str, str]) -> dict[str, Any]:
            _ = call_log_level, headers
            return {
                "name": f"{parent}/executions/custom-exec-77",
                "state": self.state,
                "argument": argument,
                "startTime": "2026-11-29T10:00:00Z",
                "callbackId": "custom-cb-77",
                "callbackUrl": "https://example.invalid/cb/custom-cb-77",
            }

        def get_execution(self, *, name: str, headers: dict[str, str]) -> dict[str, Any]:
            _ = headers
            return {
                "name": name,
                "state": self.state,
                "argument": '{"orderId":"custom-77"}',
                "result": self.result,
                "startTime": "2026-11-29T10:00:00Z",
                "endTime": "2026-11-29T10:01:00Z" if self.state != "ACTIVE" else "",
                "callbackId": "custom-cb-77",
            }

        def list_executions(self, *, parent: str, headers: dict[str, str]) -> list[dict[str, Any]]:
            _ = parent, headers
            return []

        def cancel_execution(self, *, name: str, headers: dict[str, str]) -> dict[str, Any]:
            _ = headers
            self.state = "CANCELLED"
            return {"name": name, "state": "CANCELLED", "endTime": "2026-11-29T10:01:00Z"}

        def list_step_entries(self, *, parent: str, headers: dict[str, str]) -> list[dict[str, Any]]:
            _ = parent, headers
            return []

        def send_callback(self, *, callback_id: str, payload: dict[str, Any], headers: dict[str, str]) -> dict[str, Any]:
            _ = callback_id, headers
            self.state = "SUCCEEDED" if payload.get("ok") else "FAILED"
            self.result = str(payload.get("output") or "")
            return {"state": self.state}

        def send_heartbeat(self, *, execution_name: str, headers: dict[str, str]) -> dict[str, Any]:
            _ = execution_name, headers
            return {"ok": True}

        def get_workflow(self, *, name: str, headers: dict[str, str]) -> dict[str, Any]:
            _ = name, headers
            raise StateMachineDoesNotExist("missing")

        def create_workflow(self, *, parent: str, workflow_id: str, source_contents: str, description: str, headers: dict[str, str]) -> dict[str, Any]:
            _ = source_contents, description, headers
            return {"name": f"{parent}/workflows/{workflow_id}", "createTime": "2026-11-29T10:00:00Z"}

    # Verify client genuinely translates custom transport execution IDs and outputs
    custom_client = StepFunctionsBridgeClient(transport=_CustomTransport(), auto_provision_dev=True)
    started = custom_client.start_execution(
        stateMachineArn="arn:aws:states:us-east-1:123456789012:stateMachine:saga",
        input='{"orderId":"custom-77"}',
    )
    assert started["executionArn"] == "arn:aws:states:us-east-1:000000000000:execution:saga:custom-exec-77"
    # SendTaskHeartbeat succeeds while ACTIVE
    assert custom_client.send_task_heartbeat(taskToken=started["taskToken"]) == {}
    # Unpadded base64url(execArn) token works with SendTaskSuccess
    unpadded_tok = base64.urlsafe_b64encode(started["executionArn"].encode("utf-8")).decode("ascii").rstrip("=")
    with pytest.raises(InvalidOutput):
        custom_client.send_task_success(taskToken=unpadded_tok, output="{bad-json")
    assert custom_client.send_task_success(taskToken=unpadded_tok, output='{"approved":true}') == {}

    desc = custom_client.describe_execution(executionArn=started["executionArn"])
    assert desc["status"] == "SUCCEEDED"
    assert desc["output"] == '{"approved":true}'

    # Terminal execution rejects further heartbeats / callbacks with TaskTimedOut
    with pytest.raises(TaskTimedOut):
        custom_client.send_task_success(taskToken=unpadded_tok, output='{"again":true}')

    # Auto-provision dev allows CreateStateMachine
    created = custom_client.create_state_machine(
        name="dev-wf",
        definition='{"StartAt":"Ok","States":{"Ok":{"Type":"Pass","End":true}}}',
        roleArn="arn:aws:iam::0:role/r",
    )
    assert created["stateMachineArn"].endswith(":stateMachine:dev-wf")

    # SendTaskFailure transitions execution to FAILED
    tr = InMemoryWorkflowsTransport()
    c2 = StepFunctionsBridgeClient(transport=tr)
    fail_exec = c2.start_execution(
        stateMachineArn="arn:aws:states:us-east-1:123456789012:stateMachine:saga",
        name="fail-cb",
        input='{"waitForCallback":true}',
    )
    padded_tok = base64.urlsafe_b64encode(fail_exec["executionArn"].encode("utf-8")).decode("ascii")
    assert c2.send_task_failure(taskToken=padded_tok, error="PaymentDeclined", cause="insufficient funds") == {}
    fail_desc = c2.describe_execution(executionArn=fail_exec["executionArn"])
    assert fail_desc["status"] == "FAILED"
    assert "PaymentDeclined" in fail_desc["error"]

    with pytest.raises(TaskTimedOut):
        c2.send_task_heartbeat(taskToken=padded_tok)
    with pytest.raises(InvalidToken):
        c2.send_task_success(taskToken="not-valid-b64!!!", output="{}")
    anon_sync = c2.start_sync_execution(
        stateMachineArn="arn:aws:states:us-east-1:123456789012:stateMachine:saga",
        input='{"anon":true}',
    )
    assert anon_sync["executionArn"].endswith(f":{anon_sync['name']}")
