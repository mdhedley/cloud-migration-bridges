"""Typed exceptions matching AWS Step Functions & GCP Workflows bridge error semantics."""

from __future__ import annotations


class WorkflowsBridgeError(Exception):
    """Base error for Stage 2 workflows-stepfunctions operations."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        status_code: int = 400,
        error_origin: str = "bridge-workflows",
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status_code = status_code
        self.error_origin = error_origin


class InvalidExecutionInput(WorkflowsBridgeError):
    def __init__(self, message: str = "Invalid State Machine Execution Input") -> None:
        super().__init__("InvalidExecutionInput", message, status_code=400, error_origin="bridge-validation")


class ExecutionAlreadyExists(WorkflowsBridgeError):
    def __init__(self, message: str = "Execution Already Exists") -> None:
        super().__init__("ExecutionAlreadyExists", message, status_code=400, error_origin="bridge-idempotency")


class ExecutionDoesNotExist(WorkflowsBridgeError):
    def __init__(self, message: str = "Execution Does Not Exist") -> None:
        super().__init__("ExecutionDoesNotExist", message, status_code=400, error_origin="gcp-workflows")


class StateMachineDoesNotExist(WorkflowsBridgeError):
    def __init__(self, message: str = "State Machine Does Not Exist") -> None:
        super().__init__("StateMachineDoesNotExist", message, status_code=400, error_origin="gcp-workflows")


class InvalidOutput(WorkflowsBridgeError):
    def __init__(self, message: str = "Invalid JSON output") -> None:
        super().__init__("InvalidOutput", message, status_code=400, error_origin="bridge-validation")


class InvalidToken(WorkflowsBridgeError):
    def __init__(self, message: str = "Invalid task token") -> None:
        super().__init__("InvalidToken", message, status_code=400, error_origin="bridge-validation")


class TaskTimedOut(WorkflowsBridgeError):
    def __init__(self, message: str = "Task timed out or execution is no longer active") -> None:
        super().__init__("TaskTimedOut", message, status_code=400, error_origin="gcp-workflows")


class AccessDeniedException(WorkflowsBridgeError):
    def __init__(
        self,
        message: str = "Control-plane DDL is disabled when AUTO_PROVISION_DEV=false; provision via //terraform/modules/workflows-stepfunctions",
        *,
        error_origin: str = "bridge-cpguard",
    ) -> None:
        super().__init__("AccessDeniedException", message, status_code=400, error_origin=error_origin)


class ValidationException(WorkflowsBridgeError):
    def __init__(self, message: str) -> None:
        super().__init__("ValidationException", message, status_code=400, error_origin="bridge-validation")
