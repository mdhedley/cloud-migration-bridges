export class WorkflowsBridgeError extends Error {
  readonly code: string;
  readonly statusCode: number;
  readonly errorOrigin: string;

  constructor(
    code: string,
    message: string,
    options: { readonly statusCode?: number; readonly errorOrigin?: string } = {},
  ) {
    super(`${code}: ${message}`);
    this.name = new.target.name;
    this.code = code;
    this.statusCode = options.statusCode ?? 400;
    this.errorOrigin = options.errorOrigin ?? "bridge-workflows";
  }
}

export class InvalidExecutionInput extends WorkflowsBridgeError {
  constructor(message = "Invalid State Machine Execution Input") {
    super("InvalidExecutionInput", message, { statusCode: 400, errorOrigin: "bridge-validation" });
  }
}

export class ExecutionAlreadyExists extends WorkflowsBridgeError {
  constructor(message = "Execution Already Exists") {
    super("ExecutionAlreadyExists", message, { statusCode: 400, errorOrigin: "bridge-idempotency" });
  }
}

export class ExecutionDoesNotExist extends WorkflowsBridgeError {
  constructor(message = "Execution Does Not Exist") {
    super("ExecutionDoesNotExist", message, { statusCode: 400, errorOrigin: "gcp-workflows" });
  }
}

export class StateMachineDoesNotExist extends WorkflowsBridgeError {
  constructor(message = "State Machine Does Not Exist") {
    super("StateMachineDoesNotExist", message, { statusCode: 400, errorOrigin: "gcp-workflows" });
  }
}

export class InvalidOutput extends WorkflowsBridgeError {
  constructor(message = "Invalid JSON output") {
    super("InvalidOutput", message, { statusCode: 400, errorOrigin: "bridge-validation" });
  }
}

export class InvalidToken extends WorkflowsBridgeError {
  constructor(message = "Invalid task token") {
    super("InvalidToken", message, { statusCode: 400, errorOrigin: "bridge-validation" });
  }
}

export class TaskTimedOut extends WorkflowsBridgeError {
  constructor(message = "Task timed out or execution is no longer active") {
    super("TaskTimedOut", message, { statusCode: 400, errorOrigin: "gcp-workflows" });
  }
}

export class AccessDeniedException extends WorkflowsBridgeError {
  constructor(
    message = "Control-plane DDL is disabled when AUTO_PROVISION_DEV=false; provision via //terraform/modules/workflows-stepfunctions",
    errorOrigin = "bridge-cpguard",
  ) {
    super("AccessDeniedException", message, { statusCode: 400, errorOrigin });
  }
}

export class ValidationException extends WorkflowsBridgeError {
  constructor(message: string) {
    super("ValidationException", message, { statusCode: 400, errorOrigin: "bridge-validation" });
  }
}
