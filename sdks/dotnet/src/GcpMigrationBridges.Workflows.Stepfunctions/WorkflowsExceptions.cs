namespace GcpMigrationBridges.Workflows.Stepfunctions;

public class WorkflowsBridgeException(
    string code,
    string message,
    int statusCode = 400,
    string errorOrigin = "bridge-workflows")
    : Exception($"{code}: {message}")
{
    public string Code { get; } = code;
    public int StatusCode { get; } = statusCode;
    public string ErrorOrigin { get; } = errorOrigin;
}

public sealed class InvalidExecutionInputException(string message = "Invalid State Machine Execution Input")
    : WorkflowsBridgeException("InvalidExecutionInput", message, 400, "bridge-validation");

public sealed class ExecutionAlreadyExistsException(string message = "Execution Already Exists")
    : WorkflowsBridgeException("ExecutionAlreadyExists", message, 400, "bridge-idempotency");

public sealed class ExecutionDoesNotExistException(string message = "Execution Does Not Exist")
    : WorkflowsBridgeException("ExecutionDoesNotExist", message, 400, "gcp-workflows");

public sealed class StateMachineDoesNotExistException(string message = "State Machine Does Not Exist")
    : WorkflowsBridgeException("StateMachineDoesNotExist", message, 400, "gcp-workflows");

public sealed class InvalidOutputException(string message = "Invalid JSON output")
    : WorkflowsBridgeException("InvalidOutput", message, 400, "bridge-validation");

public sealed class InvalidTokenException(string message = "Invalid task token")
    : WorkflowsBridgeException("InvalidToken", message, 400, "bridge-validation");

public sealed class TaskTimedOutException(string message = "Task timed out or execution is no longer active")
    : WorkflowsBridgeException("TaskTimedOut", message, 400, "gcp-workflows");

public sealed class AccessDeniedException(
    string message = "Control-plane DDL is disabled when AUTO_PROVISION_DEV=false; provision via //terraform/modules/workflows-stepfunctions",
    string errorOrigin = "bridge-cpguard")
    : WorkflowsBridgeException("AccessDeniedException", message, 400, errorOrigin);

public sealed class ValidationException(string message)
    : WorkflowsBridgeException("ValidationException", message, 400, "bridge-validation");
