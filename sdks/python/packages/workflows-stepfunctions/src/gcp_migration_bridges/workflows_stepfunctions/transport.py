"""Pluggable WorkflowsTransport protocol and deterministic InMemoryWorkflowsTransport."""

from __future__ import annotations

import json
import threading
from datetime import datetime, timezone
from typing import Any, Protocol

from .exceptions import (
    ExecutionDoesNotExist,
    InvalidToken,
    StateMachineDoesNotExist,
    TaskTimedOut,
)


def _utc_iso(ts: datetime | None = None) -> str:
    dt = ts or datetime.now(timezone.utc)
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


class WorkflowsTransport(Protocol):
    """Transport abstraction over Google Cloud Workflows & workflowexecutions/v1 APIs."""

    def create_execution(
        self,
        *,
        parent: str,
        argument: str,
        call_log_level: str,
        headers: dict[str, str],
    ) -> dict[str, Any]: ...

    def get_execution(self, *, name: str, headers: dict[str, str]) -> dict[str, Any]: ...

    def list_executions(self, *, parent: str, headers: dict[str, str]) -> list[dict[str, Any]]: ...

    def cancel_execution(self, *, name: str, headers: dict[str, str]) -> dict[str, Any]: ...

    def list_step_entries(self, *, parent: str, headers: dict[str, str]) -> list[dict[str, Any]]: ...

    def send_callback(
        self,
        *,
        callback_id: str,
        payload: dict[str, Any],
        headers: dict[str, str],
    ) -> dict[str, Any]: ...

    def send_heartbeat(self, *, execution_name: str, headers: dict[str, str]) -> dict[str, Any]: ...

    def get_workflow(self, *, name: str, headers: dict[str, str]) -> dict[str, Any]: ...

    def create_workflow(
        self,
        *,
        parent: str,
        workflow_id: str,
        source_contents: str,
        description: str,
        headers: dict[str, str],
    ) -> dict[str, Any]: ...


class InMemoryWorkflowsTransport:
    """Thread-safe in-memory Cloud Workflows + callback transport for offline Stage 2 tests."""

    def __init__(self, *, default_result: str | None = None) -> None:
        self._lock = threading.Lock()
        self._seq = 0
        self._cb_seq = 0
        self._default_result = default_result
        self.calls: list[dict[str, Any]] = []
        self.workflows: dict[str, dict[str, Any]] = {}
        self.executions: dict[str, dict[str, Any]] = {}
        self.step_entries: dict[str, list[dict[str, Any]]] = {}
        self.callbacks: dict[str, str] = {}
        self.heartbeats: dict[str, str] = {}
        self.next_error: Exception | None = None

    def _check_error(self) -> None:
        if self.next_error is not None:
            err = self.next_error
            self.next_error = None
            raise err

    def register_workflow(
        self,
        *,
        project_id: str,
        region: str,
        workflow_id: str,
        source_contents: str = "main:\n  params: [input]\n  steps:\n    - ok:\n        return: ${input}\n",
        description: str = "",
    ) -> dict[str, Any]:
        name = f"projects/{project_id}/locations/{region}/workflows/{workflow_id}"
        now = _utc_iso()
        wf = {
            "name": name,
            "state": "ACTIVE",
            "revisionId": "000001-a1b",
            "createTime": now,
            "updateTime": now,
            "description": description,
            "sourceContents": source_contents,
        }
        with self._lock:
            self.workflows[name] = wf
        return dict(wf)

    def create_execution(
        self,
        *,
        parent: str,
        argument: str,
        call_log_level: str,
        headers: dict[str, str],
    ) -> dict[str, Any]:
        with self._lock:
            self.calls.append(
                {
                    "op": "createExecution",
                    "parent": parent,
                    "argument": argument,
                    "call_log_level": call_log_level,
                    "headers": dict(headers),
                }
            )
            self._check_error()
            self._seq += 1
            exec_id = f"exec-{self._seq}"
            exec_name = f"{parent}/executions/{exec_id}"
            now = _utc_iso()

            wants_callback = any(
                tok in argument for tok in ("waitForCallback", "callback", "waitForTaskToken")
            )
            steps: list[dict[str, Any]] = [
                {
                    "step": "init_state",
                    "routine": "main",
                    "state": "STATE_SUCCEEDED",
                    "createTime": now,
                    "updateTime": now,
                }
            ]

            if wants_callback:
                self._cb_seq += 1
                cb_id = f"cb-{self._cb_seq}"
                cb_url = f"https://workflowexecutions.googleapis.com/v1/{exec_name}/callbacks/{cb_id}"
                self.callbacks[cb_id] = exec_name
                steps.append(
                    {
                        "step": "await_task_callback",
                        "routine": "main",
                        "state": "STATE_IN_PROGRESS",
                        "createTime": now,
                        "updateTime": now,
                    }
                )
                record: dict[str, Any] = {
                    "name": exec_name,
                    "state": "ACTIVE",
                    "argument": argument,
                    "result": "",
                    "startTime": now,
                    "endTime": "",
                    "callLogLevel": call_log_level,
                    "callbackId": cb_id,
                    "callbackUrl": cb_url,
                }
            else:
                result_val = (
                    self._default_result
                    if self._default_result is not None
                    else json.dumps({"status": "completed", "input": json.loads(argument or "{}")})
                )
                steps.append(
                    {
                        "step": "complete",
                        "routine": "main",
                        "state": "STATE_SUCCEEDED",
                        "createTime": now,
                        "updateTime": now,
                    }
                )
                record = {
                    "name": exec_name,
                    "state": "SUCCEEDED",
                    "argument": argument,
                    "result": result_val,
                    "startTime": now,
                    "endTime": now,
                    "callLogLevel": call_log_level,
                }

            self.executions[exec_name] = record
            self.step_entries[exec_name] = steps
            return dict(record)

    def get_execution(self, *, name: str, headers: dict[str, str]) -> dict[str, Any]:
        with self._lock:
            self.calls.append({"op": "getExecution", "name": name, "headers": dict(headers)})
            self._check_error()
            rec = self.executions.get(name)
            if rec is None:
                raise ExecutionDoesNotExist(f"Execution not found: {name}")
            return dict(rec)

    def list_executions(self, *, parent: str, headers: dict[str, str]) -> list[dict[str, Any]]:
        with self._lock:
            self.calls.append({"op": "listExecutions", "parent": parent, "headers": dict(headers)})
            self._check_error()
            prefix = f"{parent}/executions/"
            return [dict(v) for k, v in self.executions.items() if k.startswith(prefix)]

    def cancel_execution(self, *, name: str, headers: dict[str, str]) -> dict[str, Any]:
        with self._lock:
            self.calls.append({"op": "cancelExecution", "name": name, "headers": dict(headers)})
            self._check_error()
            rec = self.executions.get(name)
            if rec is None:
                raise ExecutionDoesNotExist(f"Execution not found: {name}")
            now = _utc_iso()
            rec["state"] = "CANCELLED"
            rec["endTime"] = now
            self.step_entries.setdefault(name, []).append(
                {
                    "step": "cancelled",
                    "routine": "main",
                    "state": "STATE_CANCELLED",
                    "createTime": now,
                    "updateTime": now,
                }
            )
            return dict(rec)

    def list_step_entries(self, *, parent: str, headers: dict[str, str]) -> list[dict[str, Any]]:
        with self._lock:
            self.calls.append({"op": "listStepEntries", "parent": parent, "headers": dict(headers)})
            self._check_error()
            if parent not in self.executions:
                raise ExecutionDoesNotExist(f"Execution not found: {parent}")
            return [dict(s) for s in self.step_entries.get(parent, [])]

    def send_callback(
        self,
        *,
        callback_id: str,
        payload: dict[str, Any],
        headers: dict[str, str],
    ) -> dict[str, Any]:
        with self._lock:
            self.calls.append(
                {
                    "op": "sendCallback",
                    "callback_id": callback_id,
                    "payload": dict(payload),
                    "headers": dict(headers),
                }
            )
            self._check_error()
            exec_name = self.callbacks.get(callback_id)
            if exec_name is None:
                raise InvalidToken(f"Unknown callback id: {callback_id}")
            rec = self.executions.get(exec_name)
            if rec is None:
                raise ExecutionDoesNotExist(f"Execution not found: {exec_name}")
            if rec.get("state") != "ACTIVE":
                raise TaskTimedOut(f"Execution {exec_name} is already {rec.get('state')}")

            now = _utc_iso()
            rec["endTime"] = now
            if payload.get("ok") is False:
                rec["state"] = "FAILED"
                err_code = str(payload.get("error") or "TaskFailed")
                cause = str(payload.get("cause") or "")
                rec["error"] = {"context": cause, "payload": json.dumps({"error": err_code, "cause": cause})}
                self.step_entries.setdefault(exec_name, []).append(
                    {
                        "step": "await_task_callback",
                        "routine": "main",
                        "state": "STATE_FAILED",
                        "createTime": now,
                        "updateTime": now,
                    }
                )
            else:
                rec["state"] = "SUCCEEDED"
                out_val = payload.get("output")
                rec["result"] = out_val if isinstance(out_val, str) else json.dumps(out_val)
                self.step_entries.setdefault(exec_name, []).append(
                    {
                        "step": "await_task_callback",
                        "routine": "main",
                        "state": "STATE_SUCCEEDED",
                        "createTime": now,
                        "updateTime": now,
                    }
                )
            return dict(rec)

    def send_heartbeat(self, *, execution_name: str, headers: dict[str, str]) -> dict[str, Any]:
        with self._lock:
            self.calls.append(
                {"op": "sendHeartbeat", "execution_name": execution_name, "headers": dict(headers)}
            )
            self._check_error()
            rec = self.executions.get(execution_name)
            if rec is None:
                raise ExecutionDoesNotExist(f"Execution not found: {execution_name}")
            if rec.get("state") != "ACTIVE":
                raise TaskTimedOut(f"Execution {execution_name} is not ACTIVE ({rec.get('state')})")
            ts = _utc_iso()
            self.heartbeats[execution_name] = ts
            return {"execution": execution_name, "heartbeatTime": ts}

    def get_workflow(self, *, name: str, headers: dict[str, str]) -> dict[str, Any]:
        with self._lock:
            self.calls.append({"op": "getWorkflow", "name": name, "headers": dict(headers)})
            self._check_error()
            wf = self.workflows.get(name)
            if wf is None:
                raise StateMachineDoesNotExist(f"Workflow not found: {name}")
            return dict(wf)

    def create_workflow(
        self,
        *,
        parent: str,
        workflow_id: str,
        source_contents: str,
        description: str,
        headers: dict[str, str],
    ) -> dict[str, Any]:
        with self._lock:
            self.calls.append(
                {
                    "op": "createWorkflow",
                    "parent": parent,
                    "workflow_id": workflow_id,
                    "headers": dict(headers),
                }
            )
            self._check_error()
            name = f"{parent}/workflows/{workflow_id}"
            now = _utc_iso()
            wf = {
                "name": name,
                "state": "ACTIVE",
                "revisionId": "000001-dev",
                "createTime": now,
                "updateTime": now,
                "description": description,
                "sourceContents": source_contents,
            }
            self.workflows[name] = wf
            return dict(wf)
