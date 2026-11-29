"""Stage 2 StepFunctionsBridgeClient backed by Google Cloud Workflows ExecutionsClient."""

from __future__ import annotations

import base64
import hashlib
import json
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import grpc
from gcp_migration_bridges.core import AuditActor, BridgeClient, SchemaMode
from google.cloud.workflows.executions_v1 import ExecutionsClient
from google.cloud.workflows.executions_v1.services.executions.transports import (
    ExecutionsGrpcTransport,
)

from .exceptions import (
    AccessDeniedException,
    ExecutionAlreadyExists,
    ExecutionDoesNotExist,
    InvalidExecutionInput,
    InvalidOutput,
    InvalidToken,
    TaskTimedOut,
    ValidationException,
)
from .transport import InMemoryWorkflowsTransport, WorkflowsTransport

_IDEMPOTENCY_TTL = timedelta(days=90)
_VALID_STATUS_FILTERS = {"RUNNING", "SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED"}
_GCP_TO_SFN_STATUS = {
    "ACTIVE": "RUNNING",
    "SUCCEEDED": "SUCCEEDED",
    "FAILED": "FAILED",
    "CANCELLED": "ABORTED",
}


def _make_offline_executions_client() -> ExecutionsClient:
    channel = grpc.insecure_channel("127.0.0.1:1")
    transport = ExecutionsGrpcTransport(channel=channel)
    return ExecutionsClient(transport=transport)


def _parse_iso_epoch(raw: str | None) -> float:
    if not raw:
        return time.time()
    s = raw.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(s).timestamp()
    except ValueError:
        return time.time()


def _canonical_json_hash(raw: str) -> str:
    try:
        parsed = json.loads(raw)
    except json.JSONDecodeError as exc:
        raise InvalidExecutionInput(f"Invalid State Machine Execution Input: {exc}") from exc
    canonical = json.dumps(parsed, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _b64url_encode(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii")


def _b64url_decode(token: str) -> bytes:
    padded = token + "=" * (-len(token) % 4)
    return base64.urlsafe_b64decode(padded.encode("ascii"))


class StepFunctionsBridgeClient(BridgeClient[ExecutionsClient]):
    """Stage 2 AWS Step Functions wrapper exposing `.native` -> `ExecutionsClient`."""

    def __init__(
        self,
        native_client: ExecutionsClient | None = None,
        *,
        project_id: str = "e2e-project",
        region: str = "us-central1",
        aws_region: str = "us-east-1",
        aws_account_id: str = "000000000000",
        auto_provision_dev: bool = False,
        transport: WorkflowsTransport | None = None,
        schema_mode: SchemaMode | str | None = None,
        bound_audit_actor: AuditActor | None = None,
    ) -> None:
        client = native_client if native_client is not None else _make_offline_executions_client()
        super().__init__(client, schema_mode=schema_mode, bound_audit_actor=bound_audit_actor)
        self._project_id = project_id
        self._region = region
        self._aws_region = aws_region
        self._aws_account_id = aws_account_id
        self._auto_provision_dev = auto_provision_dev
        self._transport: WorkflowsTransport = (
            transport if transport is not None else InMemoryWorkflowsTransport()
        )
        self._idem_lock = threading.Lock()
        self._idempotency: dict[tuple[str, str], tuple[str, str, float, datetime]] = {}

    def _clone_with_actor(self, actor: AuditActor) -> StepFunctionsBridgeClient:
        clone = StepFunctionsBridgeClient(
            self._native,
            project_id=self._project_id,
            region=self._region,
            aws_region=self._aws_region,
            aws_account_id=self._aws_account_id,
            auto_provision_dev=self._auto_provision_dev,
            transport=self._transport,
            schema_mode=self._schema_mode,
            bound_audit_actor=actor,
        )
        clone._idempotency = self._idempotency
        clone._idem_lock = self._idem_lock
        return clone

    def _outgoing_headers(self, src_op: str) -> dict[str, str]:
        audit = self.build_audit_headers(src_op=src_op)
        headers: dict[str, str] = {
            "X-Bridge-Schema-Mode": self.schema_mode.value,
        }
        if audit.request_reason:
            headers["X-Goog-Request-Reason"] = audit.request_reason
        actor = self.effective_audit_actor()
        if actor is not None and actor.oidc_token:
            headers["Authorization"] = f"Bearer {actor.oidc_token}"
        return headers

    def _workflow_id_from_sm_arn(self, state_machine_arn: str) -> str:
        s = (state_machine_arn or "").strip()
        if not s:
            raise ValidationException("stateMachineArn must not be empty")
        if s.startswith("arn:") and ":stateMachine:" in s:
            return s.split(":stateMachine:", 1)[1]
        if "/workflows/" in s:
            return s.rsplit("/workflows/", 1)[1].split("/", 1)[0]
        return s

    def _sm_arn(self, workflow_id: str) -> str:
        return f"arn:aws:states:{self._aws_region}:{self._aws_account_id}:stateMachine:{workflow_id}"

    def _exec_arn(self, workflow_id: str, exec_id: str) -> str:
        return f"arn:aws:states:{self._aws_region}:{self._aws_account_id}:execution:{workflow_id}:{exec_id}"

    def _workflow_path(self, workflow_id: str) -> str:
        return f"projects/{self._project_id}/locations/{self._region}/workflows/{workflow_id}"

    def _exec_path_from_arn(self, execution_arn: str) -> tuple[str, str, str, str]:
        s = (execution_arn or "").strip()
        if not s:
            raise ExecutionDoesNotExist("executionArn must not be empty")
        if s.startswith("projects/") and "/executions/" in s:
            parts = s.split("/")
            if len(parts) >= 8:
                wf_id = parts[5]
                exec_id = parts[7]
                return s, wf_id, exec_id, self._exec_arn(wf_id, exec_id)
        if s.startswith("arn:") and ":execution:" in s:
            tail = s.split(":execution:", 1)[1]
            if ":" in tail:
                wf_id, exec_id = tail.split(":", 1)
                if wf_id and exec_id:
                    return f"{self._workflow_path(wf_id)}/executions/{exec_id}", wf_id, exec_id, s
        raise ExecutionDoesNotExist(f"Invalid executionArn: {execution_arn}")

    def _decode_task_token(self, task_token: str) -> tuple[str, str]:
        raw_tok = (task_token or "").strip()
        if not raw_tok:
            raise InvalidToken("taskToken must not be empty")
        # Direct JSON token fallback
        if raw_tok.startswith("{"):
            try:
                obj = json.loads(raw_tok)
                if isinstance(obj, dict):
                    cb_id = str(obj.get("callbackId") or "")
                    exec_arn = str(obj.get("execArn") or obj.get("executionArn") or "")
                    if cb_id or exec_arn:
                        return exec_arn, cb_id
            except json.JSONDecodeError as exc:
                raise InvalidToken(f"Malformed JSON taskToken: {exc}") from exc

        try:
            decoded_bytes = _b64url_decode(raw_tok)
            decoded_str = decoded_bytes.decode("utf-8")
        except Exception as exc:
            raise InvalidToken("Malformed base64url taskToken") from exc

        if decoded_str.startswith("{"):
            try:
                obj = json.loads(decoded_str)
            except json.JSONDecodeError as exc:
                raise InvalidToken(f"Malformed taskToken payload: {exc}") from exc
            if not isinstance(obj, dict):
                raise InvalidToken("taskToken JSON must be an object")
            cb_id = str(obj.get("callbackId") or "")
            exec_arn = str(obj.get("execArn") or obj.get("executionArn") or "")
            if not cb_id and not exec_arn:
                raise InvalidToken("taskToken missing execArn and callbackId")
            return exec_arn, cb_id

        if decoded_str.startswith("arn:aws:states:") and ":execution:" in decoded_str:
            return decoded_str, ""
        if decoded_str.startswith("projects/") and "/executions/" in decoded_str:
            return decoded_str, ""
        raise InvalidToken("Unrecognized taskToken format")

    def start_execution(
        self,
        *,
        stateMachineArn: str,
        name: str | None = None,
        input: str | None = None,
        traceHeader: str | None = None,
    ) -> dict[str, Any]:
        _ = traceHeader
        wf_id = self._workflow_id_from_sm_arn(stateMachineArn)
        raw_input = "{}" if (input is None or input == "") else input
        input_hash = _canonical_json_hash(raw_input)
        exec_name = (name or "").strip() or f"exec-{uuid.uuid4().hex[:12]}"

        now_dt = datetime.now(timezone.utc)
        idem_key = (self._sm_arn(wf_id), exec_name)
        with self._idem_lock:
            existing = self._idempotency.get(idem_key)
            if existing is not None:
                prev_hash, prev_arn, prev_start, created_at = existing
                if now_dt - created_at <= _IDEMPOTENCY_TTL:
                    if prev_hash != input_hash:
                        raise ExecutionAlreadyExists(
                            f"Execution Already Exists: {exec_name} with different input"
                        )
                    return {"executionArn": prev_arn, "startDate": prev_start}

        headers = self._outgoing_headers("sfn.StartExecution")
        resp = self._transport.create_execution(
            parent=self._workflow_path(wf_id),
            argument=raw_input,
            call_log_level="CALL_LOG_LEVEL_UNSPECIFIED",
            headers=headers,
        )
        gcp_name = str(resp.get("name") or "")
        exec_id = gcp_name.rsplit("/executions/", 1)[-1] if "/executions/" in gcp_name else exec_name
        exec_arn = self._exec_arn(wf_id, exec_id)
        start_date = _parse_iso_epoch(resp.get("startTime"))

        with self._idem_lock:
            self._idempotency[idem_key] = (input_hash, exec_arn, start_date, now_dt)

        out: dict[str, Any] = {"executionArn": exec_arn, "startDate": start_date}
        if resp.get("callbackId"):
            tok_payload = {
                "execArn": exec_arn,
                "callbackId": resp["callbackId"],
                "callbackUrl": resp.get("callbackUrl", ""),
            }
            out["taskToken"] = _b64url_encode(json.dumps(tok_payload, separators=(",", ":")).encode("utf-8"))
        if self.schema_mode == SchemaMode.STRICT_ENVELOPE:
            out["_bridgeMeta"] = {"gcpExecutionName": gcp_name, "schemaMode": self.schema_mode.value}
        return out

    def start_sync_execution(
        self,
        *,
        stateMachineArn: str,
        name: str | None = None,
        input: str | None = None,
        traceHeader: str | None = None,
        timeout_seconds: float = 30.0,
    ) -> dict[str, Any]:
        _ = traceHeader
        wf_id = self._workflow_id_from_sm_arn(stateMachineArn)
        raw_input = "{}" if (input is None or input == "") else input
        _canonical_json_hash(raw_input)
        explicit_name = (name or "").strip()
        exec_name = explicit_name or f"sync-{uuid.uuid4().hex[:12]}"

        headers = self._outgoing_headers("sfn.StartSyncExecution")
        resp = self._transport.create_execution(
            parent=self._workflow_path(wf_id),
            argument=raw_input,
            call_log_level="LOG_ERRORS_ONLY",
            headers=headers,
        )
        gcp_name = str(resp.get("name") or "")
        deadline = time.monotonic() + timeout_seconds
        backoff = 0.01
        while resp.get("state") == "ACTIVE" and time.monotonic() < deadline:
            time.sleep(min(backoff, max(0.0, deadline - time.monotonic())))
            backoff = min(backoff * 2.0, 0.2)
            resp = self._transport.get_execution(name=gcp_name, headers=headers)

        exec_id = gcp_name.rsplit("/executions/", 1)[-1] if "/executions/" in gcp_name else exec_name
        exec_arn = self._exec_arn(wf_id, exec_id)
        gcp_state = str(resp.get("state") or "ACTIVE")
        status = "TIMED_OUT" if gcp_state == "ACTIVE" else _GCP_TO_SFN_STATUS.get(gcp_state, "FAILED")
        out: dict[str, Any] = {
            "executionArn": exec_arn,
            "stateMachineArn": self._sm_arn(wf_id),
            "name": explicit_name or exec_id,
            "status": status,
            "startDate": _parse_iso_epoch(resp.get("startTime")),
            "stopDate": _parse_iso_epoch(resp.get("endTime")) if resp.get("endTime") else time.time(),
            "input": str(resp.get("argument") or raw_input),
            "output": str(resp.get("result") or ""),
        }
        if resp.get("error"):
            err = resp["error"]
            if isinstance(err, dict):
                out["error"] = str(err.get("payload") or "ExecutionFailed")
                out["cause"] = str(err.get("context") or "")
            else:
                out["error"] = str(err)
        return out

    def describe_execution(self, *, executionArn: str) -> dict[str, Any]:
        exec_path, wf_id, exec_id, canon_arn = self._exec_path_from_arn(executionArn)
        headers = self._outgoing_headers("sfn.DescribeExecution")
        resp = self._transport.get_execution(name=exec_path, headers=headers)
        gcp_state = str(resp.get("state") or "ACTIVE")
        status = _GCP_TO_SFN_STATUS.get(gcp_state, "FAILED")
        out: dict[str, Any] = {
            "executionArn": canon_arn,
            "stateMachineArn": self._sm_arn(wf_id),
            "name": exec_id,
            "status": status,
            "startDate": _parse_iso_epoch(resp.get("startTime")),
            "input": str(resp.get("argument") or "{}"),
        }
        if resp.get("endTime"):
            out["stopDate"] = _parse_iso_epoch(resp["endTime"])
        if resp.get("result"):
            out["output"] = str(resp["result"])
        if resp.get("error"):
            err = resp["error"]
            if isinstance(err, dict):
                out["error"] = str(err.get("payload") or "ExecutionFailed")
                out["cause"] = str(err.get("context") or "")
            else:
                out["error"] = str(err)
        if self.schema_mode == SchemaMode.STRICT_ENVELOPE:
            out["_bridgeMeta"] = {"gcpExecutionName": resp.get("name", exec_path), "gcpState": gcp_state}
        return out

    def get_execution_history(
        self,
        *,
        executionArn: str,
        maxResults: int = 100,
        reverseOrder: bool = False,
        includeExecutionData: bool = True,
    ) -> dict[str, Any]:
        exec_path, _, _, _ = self._exec_path_from_arn(executionArn)
        headers = self._outgoing_headers("sfn.GetExecutionHistory")
        exec_doc = self._transport.get_execution(name=exec_path, headers=headers)
        steps = self._transport.list_step_entries(parent=exec_path, headers=headers)

        events: list[dict[str, Any]] = []
        ev_id = 1
        start_ts = _parse_iso_epoch(exec_doc.get("startTime"))
        started_details = {"input": str(exec_doc.get("argument") or "{}")} if includeExecutionData else {}
        events.append(
            {
                "id": ev_id,
                "previousEventId": 0,
                "type": "ExecutionStarted",
                "timestamp": start_ts,
                "executionStartedEventDetails": started_details,
            }
        )
        for step in steps:
            step_name = str(step.get("step") or "step")
            step_state = str(step.get("state") or "")
            ev_id += 1
            events.append(
                {
                    "id": ev_id,
                    "previousEventId": ev_id - 1,
                    "type": "TaskStateEntered",
                    "timestamp": _parse_iso_epoch(step.get("createTime")),
                    "stateEnteredEventDetails": {"name": step_name},
                }
            )
            if step_state in ("STATE_SUCCEEDED", "STATE_FAILED", "STATE_CANCELLED"):
                ev_id += 1
                events.append(
                    {
                        "id": ev_id,
                        "previousEventId": ev_id - 1,
                        "type": "TaskStateExited",
                        "timestamp": _parse_iso_epoch(step.get("updateTime")),
                        "stateExitedEventDetails": {"name": step_name},
                    }
                )

        gcp_state = str(exec_doc.get("state") or "ACTIVE")
        if gcp_state == "SUCCEEDED":
            ev_id += 1
            events.append(
                {
                    "id": ev_id,
                    "previousEventId": ev_id - 1,
                    "type": "ExecutionSucceeded",
                    "timestamp": _parse_iso_epoch(exec_doc.get("endTime")),
                    "executionSucceededEventDetails": (
                        {"output": str(exec_doc.get("result") or "{}")} if includeExecutionData else {}
                    ),
                }
            )
        elif gcp_state == "FAILED":
            ev_id += 1
            err = exec_doc.get("error") if isinstance(exec_doc.get("error"), dict) else {}
            events.append(
                {
                    "id": ev_id,
                    "previousEventId": ev_id - 1,
                    "type": "ExecutionFailed",
                    "timestamp": _parse_iso_epoch(exec_doc.get("endTime")),
                    "executionFailedEventDetails": {
                        "error": str(err.get("payload") or "ExecutionFailed"),
                        "cause": str(err.get("context") or ""),
                    },
                }
            )
        elif gcp_state == "CANCELLED":
            ev_id += 1
            events.append(
                {
                    "id": ev_id,
                    "previousEventId": ev_id - 1,
                    "type": "ExecutionAborted",
                    "timestamp": _parse_iso_epoch(exec_doc.get("endTime")),
                    "executionAbortedEventDetails": {},
                }
            )

        if reverseOrder:
            events.reverse()
        if maxResults > 0:
            events = events[:maxResults]
        return {"events": events}

    def list_executions(
        self,
        *,
        stateMachineArn: str,
        statusFilter: str | None = None,
        maxResults: int = 100,
    ) -> dict[str, Any]:
        if statusFilter and statusFilter not in _VALID_STATUS_FILTERS:
            raise ValidationException(f"Invalid statusFilter: {statusFilter}")
        wf_id = self._workflow_id_from_sm_arn(stateMachineArn)
        headers = self._outgoing_headers("sfn.ListExecutions")
        raw_execs = self._transport.list_executions(parent=self._workflow_path(wf_id), headers=headers)
        items: list[dict[str, Any]] = []
        for ex in raw_execs:
            gcp_state = str(ex.get("state") or "ACTIVE")
            sfn_status = _GCP_TO_SFN_STATUS.get(gcp_state, "FAILED")
            if statusFilter and sfn_status != statusFilter:
                continue
            gcp_name = str(ex.get("name") or "")
            exec_id = gcp_name.rsplit("/executions/", 1)[-1]
            item: dict[str, Any] = {
                "executionArn": self._exec_arn(wf_id, exec_id),
                "stateMachineArn": self._sm_arn(wf_id),
                "name": exec_id,
                "status": sfn_status,
                "startDate": _parse_iso_epoch(ex.get("startTime")),
            }
            if ex.get("endTime"):
                item["stopDate"] = _parse_iso_epoch(ex["endTime"])
            items.append(item)
        if maxResults > 0:
            items = items[:maxResults]
        return {"executions": items}

    def stop_execution(
        self,
        *,
        executionArn: str,
        error: str | None = None,
        cause: str | None = None,
    ) -> dict[str, Any]:
        _ = error, cause
        exec_path, _, _, _ = self._exec_path_from_arn(executionArn)
        headers = self._outgoing_headers("sfn.StopExecution")
        resp = self._transport.cancel_execution(name=exec_path, headers=headers)
        return {"stopDate": _parse_iso_epoch(resp.get("endTime"))}

    def _resolve_callback_id(self, task_token: str, headers: dict[str, str]) -> tuple[str, str]:
        exec_arn, cb_id = self._decode_task_token(task_token)
        if cb_id:
            if exec_arn:
                exec_path, _, _, _ = self._exec_path_from_arn(exec_arn)
                ex = self._transport.get_execution(name=exec_path, headers=headers)
                if ex.get("state") != "ACTIVE":
                    raise TaskTimedOut(f"Execution is already {ex.get('state')}")
            return exec_arn, cb_id
        exec_path, _, _, canon_arn = self._exec_path_from_arn(exec_arn)
        ex = self._transport.get_execution(name=exec_path, headers=headers)
        if ex.get("state") != "ACTIVE":
            raise TaskTimedOut(f"Execution is already {ex.get('state')}")
        resolved_cb = str(ex.get("callbackId") or "")
        if not resolved_cb:
            raise InvalidToken("Execution does not have an active callback")
        return canon_arn, resolved_cb

    def send_task_success(self, *, taskToken: str, output: str) -> dict[str, Any]:
        try:
            json.loads(output)
        except Exception as exc:
            raise InvalidOutput(f"Invalid JSON output: {exc}") from exc
        headers = self._outgoing_headers("sfn.SendTaskSuccess")
        _, cb_id = self._resolve_callback_id(taskToken, headers)
        self._transport.send_callback(
            callback_id=cb_id,
            payload={"ok": True, "output": output},
            headers=headers,
        )
        return {}

    def send_task_failure(
        self,
        *,
        taskToken: str,
        error: str = "TaskFailed",
        cause: str = "",
    ) -> dict[str, Any]:
        headers = self._outgoing_headers("sfn.SendTaskFailure")
        _, cb_id = self._resolve_callback_id(taskToken, headers)
        self._transport.send_callback(
            callback_id=cb_id,
            payload={"ok": False, "error": error, "cause": cause},
            headers=headers,
        )
        return {}

    def send_task_heartbeat(self, *, taskToken: str) -> dict[str, Any]:
        headers = self._outgoing_headers("sfn.SendTaskHeartbeat")
        exec_arn, _ = self._decode_task_token(taskToken)
        if not exec_arn:
            raise InvalidToken("taskToken missing execution reference")
        exec_path, _, _, _ = self._exec_path_from_arn(exec_arn)
        self._transport.send_heartbeat(execution_name=exec_path, headers=headers)
        return {}

    def describe_state_machine(self, *, stateMachineArn: str) -> dict[str, Any]:
        wf_id = self._workflow_id_from_sm_arn(stateMachineArn)
        headers = self._outgoing_headers("sfn.DescribeStateMachine")
        wf = self._transport.get_workflow(name=self._workflow_path(wf_id), headers=headers)
        return {
            "stateMachineArn": self._sm_arn(wf_id),
            "name": wf_id,
            "status": str(wf.get("state") or "ACTIVE"),
            "definition": str(wf.get("sourceContents") or ""),
            "roleArn": f"arn:aws:iam::{self._aws_account_id}:role/workflows-bridge-role",
            "type": "STANDARD",
            "creationDate": _parse_iso_epoch(wf.get("createTime")),
        }

    def create_state_machine(
        self,
        *,
        name: str,
        definition: str,
        roleArn: str,
        type: str = "STANDARD",
    ) -> dict[str, Any]:
        _ = roleArn, type
        if not self._auto_provision_dev:
            raise AccessDeniedException()
        if not (name or "").strip():
            raise ValidationException("name must not be empty")
        try:
            json.loads(definition)
        except Exception as exc:
            raise ValidationException(f"Invalid state machine definition JSON: {exc}") from exc
        headers = self._outgoing_headers("sfn.CreateStateMachine")
        parent = f"projects/{self._project_id}/locations/{self._region}"
        wf = self._transport.create_workflow(
            parent=parent,
            workflow_id=name.strip(),
            source_contents=definition,
            description="Dev-provisioned workflow",
            headers=headers,
        )
        return {
            "stateMachineArn": self._sm_arn(name.strip()),
            "creationDate": _parse_iso_epoch(wf.get("createTime")),
        }
