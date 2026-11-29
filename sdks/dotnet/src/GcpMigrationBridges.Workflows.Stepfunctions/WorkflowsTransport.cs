using System.Text.Json;

namespace GcpMigrationBridges.Workflows.Stepfunctions;

public sealed record WorkflowExecutionRecord(
    string Name,
    string State,
    string Argument,
    string Result,
    string StartTime,
    string EndTime,
    string CallLogLevel,
    string CallbackId = "",
    string CallbackUrl = "",
    string ErrorCode = "",
    string ErrorCause = "");

public sealed record StepEntryRecord(
    string Step,
    string Routine,
    string State,
    string CreateTime,
    string UpdateTime);

public sealed record WorkflowDefinitionRecord(
    string Name,
    string State,
    string RevisionId,
    string CreateTime,
    string UpdateTime,
    string Description,
    string SourceContents);

public sealed record RecordedWorkflowsCall(
    string Op,
    string Target,
    IReadOnlyDictionary<string, string> Headers);

public interface IWorkflowsTransport
{
    WorkflowExecutionRecord CreateExecution(
        string parent,
        string argument,
        string callLogLevel,
        IReadOnlyDictionary<string, string> headers);

    WorkflowExecutionRecord GetExecution(string name, IReadOnlyDictionary<string, string> headers);

    IReadOnlyList<WorkflowExecutionRecord> ListExecutions(string parent, IReadOnlyDictionary<string, string> headers);

    WorkflowExecutionRecord CancelExecution(string name, IReadOnlyDictionary<string, string> headers);

    IReadOnlyList<StepEntryRecord> ListStepEntries(string parent, IReadOnlyDictionary<string, string> headers);

    WorkflowExecutionRecord SendCallback(
        string callbackId,
        IReadOnlyDictionary<string, object?> payload,
        IReadOnlyDictionary<string, string> headers);

    IReadOnlyDictionary<string, object?> SendHeartbeat(string executionName, IReadOnlyDictionary<string, string> headers);

    WorkflowDefinitionRecord GetWorkflow(string name, IReadOnlyDictionary<string, string> headers);

    WorkflowDefinitionRecord CreateWorkflow(
        string parent,
        string workflowId,
        string sourceContents,
        string description,
        IReadOnlyDictionary<string, string> headers);
}

public sealed class InMemoryWorkflowsTransport : IWorkflowsTransport
{
    private readonly object _lock = new();
    private int _seq;
    private int _cbSeq;
    private readonly string? _defaultResult;
    private readonly List<RecordedWorkflowsCall> _calls = [];
    private readonly Dictionary<string, WorkflowDefinitionRecord> _workflows = new(StringComparer.Ordinal);
    private readonly Dictionary<string, WorkflowExecutionRecord> _executions = new(StringComparer.Ordinal);
    private readonly Dictionary<string, List<StepEntryRecord>> _stepEntries = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _callbacks = new(StringComparer.Ordinal);
    private readonly Dictionary<string, string> _heartbeats = new(StringComparer.Ordinal);

    public Exception? NextError { get; set; }

    public InMemoryWorkflowsTransport(string? defaultResult = null)
    {
        _defaultResult = defaultResult;
    }

    public IReadOnlyList<RecordedWorkflowsCall> Calls
    {
        get { lock (_lock) { return [.. _calls]; } }
    }

    private void CheckError()
    {
        if (NextError is not null)
        {
            var err = NextError;
            NextError = null;
            throw err;
        }
    }

    public WorkflowDefinitionRecord RegisterWorkflow(
        string projectId,
        string region,
        string workflowId,
        string sourceContents = "main:\n  params: [input]\n  steps:\n    - ok:\n        return: ${input}\n",
        string description = "")
    {
        var name = $"projects/{projectId}/locations/{region}/workflows/{workflowId}";
        var now = DateTimeOffset.UtcNow.ToString("O");
        var wf = new WorkflowDefinitionRecord(name, "ACTIVE", "000001-a1b", now, now, description, sourceContents);
        lock (_lock)
        {
            _workflows[name] = wf;
        }
        return wf;
    }

    public WorkflowExecutionRecord CreateExecution(
        string parent,
        string argument,
        string callLogLevel,
        IReadOnlyDictionary<string, string> headers)
    {
        lock (_lock)
        {
            _calls.Add(new RecordedWorkflowsCall("createExecution", parent, new Dictionary<string, string>(headers)));
            CheckError();
            _seq++;
            var execId = $"exec-{_seq}";
            var execName = $"{parent}/executions/{execId}";
            var now = DateTimeOffset.UtcNow.ToString("O");
            var wantsCallback = argument.Contains("waitForCallback", StringComparison.Ordinal) ||
                                argument.Contains("callback", StringComparison.Ordinal) ||
                                argument.Contains("waitForTaskToken", StringComparison.Ordinal);

            var steps = new List<StepEntryRecord>
            {
                new("init_state", "main", "STATE_SUCCEEDED", now, now),
            };

            WorkflowExecutionRecord rec;
            if (wantsCallback)
            {
                _cbSeq++;
                var cbId = $"cb-{_cbSeq}";
                var cbUrl = $"https://workflowexecutions.googleapis.com/v1/{execName}/callbacks/{cbId}";
                _callbacks[cbId] = execName;
                steps.Add(new StepEntryRecord("await_task_callback", "main", "STATE_IN_PROGRESS", now, now));
                rec = new WorkflowExecutionRecord(execName, "ACTIVE", argument, string.Empty, now, string.Empty, callLogLevel, cbId, cbUrl);
            }
            else
            {
                string resultVal;
                if (_defaultResult is not null)
                {
                    resultVal = _defaultResult;
                }
                else
                {
                    var parsedArg = JsonSerializer.Deserialize<JsonElement>(string.IsNullOrWhiteSpace(argument) ? "{}" : argument);
                    resultVal = JsonSerializer.Serialize(new Dictionary<string, object?>
                    {
                        ["status"] = "completed",
                        ["input"] = parsedArg,
                    });
                }
                steps.Add(new StepEntryRecord("complete", "main", "STATE_SUCCEEDED", now, now));
                rec = new WorkflowExecutionRecord(execName, "SUCCEEDED", argument, resultVal, now, now, callLogLevel);
            }

            _executions[execName] = rec;
            _stepEntries[execName] = steps;
            return rec;
        }
    }

    public WorkflowExecutionRecord GetExecution(string name, IReadOnlyDictionary<string, string> headers)
    {
        lock (_lock)
        {
            _calls.Add(new RecordedWorkflowsCall("getExecution", name, new Dictionary<string, string>(headers)));
            CheckError();
            if (!_executions.TryGetValue(name, out var rec))
            {
                throw new ExecutionDoesNotExistException($"Execution not found: {name}");
            }
            return rec;
        }
    }

    public IReadOnlyList<WorkflowExecutionRecord> ListExecutions(string parent, IReadOnlyDictionary<string, string> headers)
    {
        lock (_lock)
        {
            _calls.Add(new RecordedWorkflowsCall("listExecutions", parent, new Dictionary<string, string>(headers)));
            CheckError();
            var prefix = $"{parent}/executions/";
            return _executions.Where(kv => kv.Key.StartsWith(prefix, StringComparison.Ordinal)).Select(kv => kv.Value).ToList();
        }
    }

    public WorkflowExecutionRecord CancelExecution(string name, IReadOnlyDictionary<string, string> headers)
    {
        lock (_lock)
        {
            _calls.Add(new RecordedWorkflowsCall("cancelExecution", name, new Dictionary<string, string>(headers)));
            CheckError();
            if (!_executions.TryGetValue(name, out var rec))
            {
                throw new ExecutionDoesNotExistException($"Execution not found: {name}");
            }
            var now = DateTimeOffset.UtcNow.ToString("O");
            var updated = rec with { State = "CANCELLED", EndTime = now };
            _executions[name] = updated;
            _stepEntries[name].Add(new StepEntryRecord("cancelled", "main", "STATE_CANCELLED", now, now));
            return updated;
        }
    }

    public IReadOnlyList<StepEntryRecord> ListStepEntries(string parent, IReadOnlyDictionary<string, string> headers)
    {
        lock (_lock)
        {
            _calls.Add(new RecordedWorkflowsCall("listStepEntries", parent, new Dictionary<string, string>(headers)));
            CheckError();
            if (!_executions.ContainsKey(parent))
            {
                throw new ExecutionDoesNotExistException($"Execution not found: {parent}");
            }
            return _stepEntries.TryGetValue(parent, out var list) ? [.. list] : [];
        }
    }

    public WorkflowExecutionRecord SendCallback(
        string callbackId,
        IReadOnlyDictionary<string, object?> payload,
        IReadOnlyDictionary<string, string> headers)
    {
        lock (_lock)
        {
            _calls.Add(new RecordedWorkflowsCall("sendCallback", callbackId, new Dictionary<string, string>(headers)));
            CheckError();
            if (!_callbacks.TryGetValue(callbackId, out var execName))
            {
                throw new InvalidTokenException($"Unknown callback id: {callbackId}");
            }
            if (!_executions.TryGetValue(execName, out var rec))
            {
                throw new ExecutionDoesNotExistException($"Execution not found: {execName}");
            }
            if (!string.Equals(rec.State, "ACTIVE", StringComparison.Ordinal))
            {
                throw new TaskTimedOutException($"Execution {execName} is already {rec.State}");
            }
            var now = DateTimeOffset.UtcNow.ToString("O");
            var failed = payload.TryGetValue("ok", out var okVal) && okVal is false;
            WorkflowExecutionRecord updated;
            if (failed)
            {
                var errCode = payload.TryGetValue("error", out var ec) && ec is not null ? ec.ToString() ?? "TaskFailed" : "TaskFailed";
                var cause = payload.TryGetValue("cause", out var cs) && cs is not null ? cs.ToString() ?? string.Empty : string.Empty;
                updated = rec with { State = "FAILED", EndTime = now, Result = string.Empty, ErrorCode = errCode, ErrorCause = cause };
                _stepEntries[execName].Add(new StepEntryRecord("await_task_callback", "main", "STATE_FAILED", now, now));
            }
            else
            {
                var outVal = payload.TryGetValue("output", out var ov) && ov is not null ? ov.ToString() ?? "{}" : "{}";
                updated = rec with { State = "SUCCEEDED", EndTime = now, Result = outVal, ErrorCode = string.Empty, ErrorCause = string.Empty };
                _stepEntries[execName].Add(new StepEntryRecord("await_task_callback", "main", "STATE_SUCCEEDED", now, now));
            }
            _executions[execName] = updated;
            return updated;
        }
    }

    public IReadOnlyDictionary<string, object?> SendHeartbeat(string executionName, IReadOnlyDictionary<string, string> headers)
    {
        lock (_lock)
        {
            _calls.Add(new RecordedWorkflowsCall("sendHeartbeat", executionName, new Dictionary<string, string>(headers)));
            CheckError();
            if (!_executions.TryGetValue(executionName, out var rec))
            {
                throw new ExecutionDoesNotExistException($"Execution not found: {executionName}");
            }
            if (!string.Equals(rec.State, "ACTIVE", StringComparison.Ordinal))
            {
                throw new TaskTimedOutException($"Execution {executionName} is not ACTIVE ({rec.State})");
            }
            var ts = DateTimeOffset.UtcNow.ToString("O");
            _heartbeats[executionName] = ts;
            return new Dictionary<string, object?> { ["execution"] = executionName, ["heartbeatTime"] = ts };
        }
    }

    public WorkflowDefinitionRecord GetWorkflow(string name, IReadOnlyDictionary<string, string> headers)
    {
        lock (_lock)
        {
            _calls.Add(new RecordedWorkflowsCall("getWorkflow", name, new Dictionary<string, string>(headers)));
            CheckError();
            if (!_workflows.TryGetValue(name, out var wf))
            {
                throw new StateMachineDoesNotExistException($"Workflow not found: {name}");
            }
            return wf;
        }
    }

    public WorkflowDefinitionRecord CreateWorkflow(
        string parent,
        string workflowId,
        string sourceContents,
        string description,
        IReadOnlyDictionary<string, string> headers)
    {
        lock (_lock)
        {
            var name = $"{parent}/workflows/{workflowId}";
            _calls.Add(new RecordedWorkflowsCall("createWorkflow", name, new Dictionary<string, string>(headers)));
            CheckError();
            var now = DateTimeOffset.UtcNow.ToString("O");
            var wf = new WorkflowDefinitionRecord(name, "ACTIVE", "000001-dev", now, now, description, sourceContents);
            _workflows[name] = wf;
            return wf;
        }
    }
}
