using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using GcpMigrationBridges.Core;
using Google.Cloud.Workflows.Executions.V1;
using Grpc.Core;

namespace GcpMigrationBridges.Workflows.Stepfunctions;

public sealed class StepFunctionsBridgeClient : BridgeClient<ExecutionsClient>, IDisposable
{
    private static readonly TimeSpan IdempotencyTtl = TimeSpan.FromDays(90);
    private static readonly HashSet<string> ValidStatusFilters = new(StringComparer.Ordinal)
    {
        "RUNNING", "SUCCEEDED", "FAILED", "TIMED_OUT", "ABORTED",
    };

    private static readonly Dictionary<string, string> GcpToSfnStatus = new(StringComparer.Ordinal)
    {
        ["ACTIVE"] = "RUNNING",
        ["SUCCEEDED"] = "SUCCEEDED",
        ["FAILED"] = "FAILED",
        ["CANCELLED"] = "ABORTED",
    };

    private sealed record IdempotencyEntry(
        string InputHash,
        string ExecutionArn,
        double StartDate,
        DateTimeOffset CreatedAt);

    private readonly string _projectId;
    private readonly string _region;
    private readonly string _awsRegion;
    private readonly string _awsAccountId;
    private readonly bool _autoProvisionDev;
    private readonly IWorkflowsTransport _transport;
    private readonly object _idemLock = new();
    private readonly Dictionary<string, IdempotencyEntry> _idempotency = new(StringComparer.Ordinal);
    private int _disposed;

    public StepFunctionsBridgeClient(
        ExecutionsClient? nativeClient = null,
        string projectId = "e2e-project",
        string region = "us-central1",
        string awsRegion = "us-east-1",
        string awsAccountId = "000000000000",
        bool autoProvisionDev = false,
        IWorkflowsTransport? transport = null,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
        : base(nativeClient ?? CreateOfflineExecutionsClient(), schemaMode, boundAuditActor)
    {
        _projectId = string.IsNullOrWhiteSpace(projectId) ? "e2e-project" : projectId;
        _region = string.IsNullOrWhiteSpace(region) ? "us-central1" : region;
        _awsRegion = string.IsNullOrWhiteSpace(awsRegion) ? "us-east-1" : awsRegion;
        _awsAccountId = string.IsNullOrWhiteSpace(awsAccountId) ? "000000000000" : awsAccountId;
        _autoProvisionDev = autoProvisionDev;
        _transport = transport ?? new InMemoryWorkflowsTransport();
    }

    public StepFunctionsBridgeClient(
        string? rawSchemaMode,
        ExecutionsClient? nativeClient = null,
        IWorkflowsTransport? transport = null)
        : base(nativeClient ?? CreateOfflineExecutionsClient(), rawSchemaMode)
    {
        _projectId = "e2e-project";
        _region = "us-central1";
        _awsRegion = "us-east-1";
        _awsAccountId = "000000000000";
        _autoProvisionDev = false;
        _transport = transport ?? new InMemoryWorkflowsTransport();
    }

    private StepFunctionsBridgeClient(
        ExecutionsClient nativeClient,
        string projectId,
        string region,
        string awsRegion,
        string awsAccountId,
        bool autoProvisionDev,
        IWorkflowsTransport transport,
        SchemaMode schemaMode,
        AuditActor boundAuditActor,
        Dictionary<string, IdempotencyEntry> idempotency,
        object idemLock)
        : base(nativeClient, schemaMode, boundAuditActor)
    {
        _projectId = projectId;
        _region = region;
        _awsRegion = awsRegion;
        _awsAccountId = awsAccountId;
        _autoProvisionDev = autoProvisionDev;
        _transport = transport;
        _idempotency = idempotency;
        _idemLock = idemLock;
    }

    internal static ExecutionsClient CreateOfflineExecutionsClient() =>
        new ExecutionsClientBuilder
        {
            Endpoint = "127.0.0.1:1",
            ChannelCredentials = ChannelCredentials.Insecure,
        }.Build();

    public new StepFunctionsBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new StepFunctionsBridgeClient(
            NativeClient,
            _projectId,
            _region,
            _awsRegion,
            _awsAccountId,
            _autoProvisionDev,
            _transport,
            SchemaMode,
            actor,
            _idempotency,
            _idemLock);
    }

    private Dictionary<string, string> OutgoingHeaders(string srcOp)
    {
        var audit = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = srcOp });
        var headers = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["X-Bridge-Schema-Mode"] = SchemaMode.ToWireValue(),
        };
        if (!string.IsNullOrEmpty(audit.RequestReason))
        {
            headers["X-Goog-Request-Reason"] = audit.RequestReason;
        }
        if (EffectiveAuditActor is { OidcToken.Length: > 0 } actor)
        {
            headers["Authorization"] = $"Bearer {actor.OidcToken}";
        }
        return headers;
    }

    private string WorkflowIdFromSmArn(string stateMachineArn)
    {
        var s = (stateMachineArn ?? string.Empty).Trim();
        if (string.IsNullOrEmpty(s))
        {
            throw new ValidationException("stateMachineArn must not be empty");
        }
        var smIdx = s.IndexOf(":stateMachine:", StringComparison.Ordinal);
        if (s.StartsWith("arn:", StringComparison.Ordinal) && smIdx >= 0)
        {
            return s[(smIdx + ":stateMachine:".Length)..];
        }
        var wfIdx = s.LastIndexOf("/workflows/", StringComparison.Ordinal);
        if (wfIdx >= 0)
        {
            var tail = s[(wfIdx + "/workflows/".Length)..];
            var slash = tail.IndexOf('/');
            return slash >= 0 ? tail[..slash] : tail;
        }
        return s;
    }

    private string SmArn(string workflowId) =>
        $"arn:aws:states:{_awsRegion}:{_awsAccountId}:stateMachine:{workflowId}";

    private string ExecArn(string workflowId, string execId) =>
        $"arn:aws:states:{_awsRegion}:{_awsAccountId}:execution:{workflowId}:{execId}";

    private string WorkflowPath(string workflowId) =>
        $"projects/{_projectId}/locations/{_region}/workflows/{workflowId}";

    private (string ExecPath, string WfId, string ExecId, string CanonArn) ExecPathFromArn(string executionArn)
    {
        var s = (executionArn ?? string.Empty).Trim();
        if (string.IsNullOrEmpty(s))
        {
            throw new ExecutionDoesNotExistException("executionArn must not be empty");
        }
        if (s.StartsWith("projects/", StringComparison.Ordinal) && s.Contains("/executions/", StringComparison.Ordinal))
        {
            var parts = s.Split('/');
            if (parts.Length >= 8)
            {
                return (s, parts[5], parts[7], ExecArn(parts[5], parts[7]));
            }
        }
        var idx = s.IndexOf(":execution:", StringComparison.Ordinal);
        if (s.StartsWith("arn:", StringComparison.Ordinal) && idx >= 0)
        {
            var tail = s[(idx + ":execution:".Length)..];
            var colon = tail.IndexOf(':');
            if (colon > 0 && colon < tail.Length - 1)
            {
                var wfId = tail[..colon];
                var execId = tail[(colon + 1)..];
                return ($"{WorkflowPath(wfId)}/executions/{execId}", wfId, execId, s);
            }
        }
        throw new ExecutionDoesNotExistException($"Invalid executionArn: {executionArn}");
    }

    private static string CanonicalizeJson(JsonElement el)
    {
        switch (el.ValueKind)
        {
            case JsonValueKind.Object:
            {
                var props = el.EnumerateObject().OrderBy(p => p.Name, StringComparer.Ordinal);
                var sb = new StringBuilder("{");
                bool first = true;
                foreach (var p in props)
                {
                    if (!first) sb.Append(',');
                    first = false;
                    sb.Append(JsonSerializer.Serialize(p.Name));
                    sb.Append(':');
                    sb.Append(CanonicalizeJson(p.Value));
                }
                sb.Append('}');
                return sb.ToString();
            }
            case JsonValueKind.Array:
            {
                var sb = new StringBuilder("[");
                bool first = true;
                foreach (var item in el.EnumerateArray())
                {
                    if (!first) sb.Append(',');
                    first = false;
                    sb.Append(CanonicalizeJson(item));
                }
                sb.Append(']');
                return sb.ToString();
            }
            default:
                return el.GetRawText();
        }
    }

    private static string CanonicalJsonHash(string raw)
    {
        try
        {
            using var doc = JsonDocument.Parse(raw);
            var canonical = CanonicalizeJson(doc.RootElement);
            var digest = SHA256.HashData(Encoding.UTF8.GetBytes(canonical));
            return Convert.ToHexString(digest).ToLowerInvariant();
        }
        catch (JsonException ex)
        {
            throw new InvalidExecutionInputException($"Invalid State Machine Execution Input: {ex.Message}");
        }
    }

    private static double ParseIsoEpoch(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            return DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() / 1000.0;
        }
        return DateTimeOffset.TryParse(raw, out var dto)
            ? dto.ToUnixTimeMilliseconds() / 1000.0
            : DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() / 1000.0;
    }

    private static string Base64UrlEncode(byte[] bytes) =>
        Convert.ToBase64String(bytes).Replace('+', '-').Replace('/', '_').TrimEnd('=');

    private static byte[] Base64UrlDecode(string tok)
    {
        var std = tok.Replace('-', '+').Replace('_', '/');
        var mod = std.Length % 4;
        if (mod == 2) std += "==";
        else if (mod == 3) std += "=";
        else if (mod == 1) throw new InvalidTokenException("Malformed base64url taskToken");
        try
        {
            return Convert.FromBase64String(std);
        }
        catch (FormatException)
        {
            throw new InvalidTokenException("Malformed base64url taskToken");
        }
    }

    private static string ReadOptionalStringProperty(JsonElement obj, string name)
    {
        if (!obj.TryGetProperty(name, out var prop) || prop.ValueKind == JsonValueKind.Null)
        {
            return string.Empty;
        }
        if (prop.ValueKind != JsonValueKind.String)
        {
            throw new InvalidTokenException($"taskToken field '{name}' must be a string");
        }
        return prop.GetString() ?? string.Empty;
    }

    private static (string ExecArn, string CallbackId) DecodeTaskToken(string taskToken)
    {
        var raw = (taskToken ?? string.Empty).Trim();
        if (string.IsNullOrEmpty(raw))
        {
            throw new InvalidTokenException("taskToken must not be empty");
        }
        if (raw.StartsWith('{'))
        {
            try
            {
                using var doc = JsonDocument.Parse(raw);
                if (doc.RootElement.ValueKind != JsonValueKind.Object)
                {
                    throw new InvalidTokenException("taskToken JSON must be an object");
                }
                var cbId = ReadOptionalStringProperty(doc.RootElement, "callbackId");
                var execArn = ReadOptionalStringProperty(doc.RootElement, "execArn");
                if (string.IsNullOrEmpty(execArn))
                {
                    execArn = ReadOptionalStringProperty(doc.RootElement, "executionArn");
                }
                if (string.IsNullOrEmpty(cbId) && string.IsNullOrEmpty(execArn))
                {
                    throw new InvalidTokenException("taskToken missing execArn and callbackId");
                }
                return (execArn, cbId);
            }
            catch (InvalidTokenException)
            {
                throw;
            }
            catch (Exception ex) when (ex is JsonException or InvalidOperationException)
            {
                throw new InvalidTokenException($"Malformed JSON taskToken: {ex.Message}");
            }
        }

        var decoded = Encoding.UTF8.GetString(Base64UrlDecode(raw));
        if (decoded.StartsWith('{'))
        {
            try
            {
                using var doc = JsonDocument.Parse(decoded);
                if (doc.RootElement.ValueKind != JsonValueKind.Object)
                {
                    throw new InvalidTokenException("taskToken JSON must be an object");
                }
                var cbId = ReadOptionalStringProperty(doc.RootElement, "callbackId");
                var execArn = ReadOptionalStringProperty(doc.RootElement, "execArn");
                if (string.IsNullOrEmpty(execArn))
                {
                    execArn = ReadOptionalStringProperty(doc.RootElement, "executionArn");
                }
                if (string.IsNullOrEmpty(cbId) && string.IsNullOrEmpty(execArn))
                {
                    throw new InvalidTokenException("taskToken missing execArn and callbackId");
                }
                return (execArn, cbId);
            }
            catch (InvalidTokenException)
            {
                throw;
            }
            catch (Exception ex) when (ex is JsonException or InvalidOperationException)
            {
                throw new InvalidTokenException($"Malformed taskToken JSON: {ex.Message}");
            }
        }
        if ((decoded.StartsWith("arn:aws:states:", StringComparison.Ordinal) && decoded.Contains(":execution:", StringComparison.Ordinal)) ||
            (decoded.StartsWith("projects/", StringComparison.Ordinal) && decoded.Contains("/executions/", StringComparison.Ordinal)))
        {
            return (decoded, string.Empty);
        }
        throw new InvalidTokenException("Unrecognized taskToken format");
    }

    public Dictionary<string, object?> StartExecution(
        string stateMachineArn,
        string? name = null,
        string? input = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var wfId = WorkflowIdFromSmArn(stateMachineArn);
        var rawInput = string.IsNullOrEmpty(input) ? "{}" : input;
        var inputHash = CanonicalJsonHash(rawInput);
        var execName = string.IsNullOrWhiteSpace(name) ? $"exec-{Guid.NewGuid():N}"[..17] : name.Trim();
        var now = DateTimeOffset.UtcNow;
        var idemKey = $"{SmArn(wfId)}::{execName}";

        lock (_idemLock)
        {
            if (_idempotency.TryGetValue(idemKey, out var prev) && (now - prev.CreatedAt) <= IdempotencyTtl)
            {
                if (!string.Equals(prev.InputHash, inputHash, StringComparison.Ordinal))
                {
                    throw new ExecutionAlreadyExistsException($"Execution Already Exists: {execName} with different input");
                }
                return new Dictionary<string, object?>
                {
                    ["executionArn"] = prev.ExecutionArn,
                    ["startDate"] = prev.StartDate,
                };
            }
        }

        var headers = OutgoingHeaders("sfn.StartExecution");
        var resp = _transport.CreateExecution(WorkflowPath(wfId), rawInput, "CALL_LOG_LEVEL_UNSPECIFIED", headers);
        var execId = resp.Name.Contains("/executions/", StringComparison.Ordinal)
            ? resp.Name[(resp.Name.LastIndexOf("/executions/", StringComparison.Ordinal) + "/executions/".Length)..]
            : execName;
        var executionArn = ExecArn(wfId, execId);
        var startDate = ParseIsoEpoch(resp.StartTime);

        lock (_idemLock)
        {
            _idempotency[idemKey] = new IdempotencyEntry(inputHash, executionArn, startDate, now);
        }

        var result = new Dictionary<string, object?>
        {
            ["executionArn"] = executionArn,
            ["startDate"] = startDate,
        };
        if (!string.IsNullOrEmpty(resp.CallbackId))
        {
            var tokJson = JsonSerializer.Serialize(new Dictionary<string, string>
            {
                ["execArn"] = executionArn,
                ["callbackId"] = resp.CallbackId,
                ["callbackUrl"] = resp.CallbackUrl,
            });
            result["taskToken"] = Base64UrlEncode(Encoding.UTF8.GetBytes(tokJson));
        }
        if (SchemaMode == SchemaMode.StrictEnvelope)
        {
            result["_bridgeMeta"] = new Dictionary<string, object?>
            {
                ["gcpExecutionName"] = resp.Name,
                ["schemaMode"] = SchemaMode.ToWireValue(),
            };
        }
        return result;
    }

    public Dictionary<string, object?> StartSyncExecution(
        string stateMachineArn,
        string? name = null,
        string? input = null,
        int timeoutMs = 30_000)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var wfId = WorkflowIdFromSmArn(stateMachineArn);
        var rawInput = string.IsNullOrEmpty(input) ? "{}" : input;
        CanonicalJsonHash(rawInput);
        var explicitName = string.IsNullOrWhiteSpace(name) ? string.Empty : name.Trim();
        var execName = string.IsNullOrEmpty(explicitName) ? $"sync-{Guid.NewGuid():N}"[..17] : explicitName;

        var headers = OutgoingHeaders("sfn.StartSyncExecution");
        var resp = _transport.CreateExecution(WorkflowPath(wfId), rawInput, "LOG_ERRORS_ONLY", headers);
        var deadline = DateTimeOffset.UtcNow.AddMilliseconds(timeoutMs);
        int backoffMs = 10;
        while (string.Equals(resp.State, "ACTIVE", StringComparison.Ordinal) && DateTimeOffset.UtcNow < deadline)
        {
            Thread.Sleep(Math.Min(backoffMs, Math.Max(1, (int)(deadline - DateTimeOffset.UtcNow).TotalMilliseconds)));
            backoffMs = Math.Min(backoffMs * 2, 200);
            resp = _transport.GetExecution(resp.Name, headers);
        }

        var execId = resp.Name.Contains("/executions/", StringComparison.Ordinal)
            ? resp.Name[(resp.Name.LastIndexOf("/executions/", StringComparison.Ordinal) + "/executions/".Length)..]
            : execName;
        var status = string.Equals(resp.State, "ACTIVE", StringComparison.Ordinal)
            ? "TIMED_OUT"
            : GcpToSfnStatus.GetValueOrDefault(resp.State, "FAILED");

        var outMap = new Dictionary<string, object?>
        {
            ["executionArn"] = ExecArn(wfId, execId),
            ["stateMachineArn"] = SmArn(wfId),
            ["name"] = string.IsNullOrEmpty(explicitName) ? execId : explicitName,
            ["status"] = status,
            ["startDate"] = ParseIsoEpoch(resp.StartTime),
            ["stopDate"] = ParseIsoEpoch(resp.EndTime),
            ["input"] = string.IsNullOrEmpty(resp.Argument) ? rawInput : resp.Argument,
            ["output"] = resp.Result,
        };
        if (!string.IsNullOrEmpty(resp.ErrorCode))
        {
            outMap["error"] = resp.ErrorCode;
            outMap["cause"] = resp.ErrorCause;
        }
        return outMap;
    }

    public Dictionary<string, object?> DescribeExecution(string executionArn)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var (execPath, wfId, execId, canonArn) = ExecPathFromArn(executionArn);
        var headers = OutgoingHeaders("sfn.DescribeExecution");
        var resp = _transport.GetExecution(execPath, headers);
        var status = GcpToSfnStatus.GetValueOrDefault(resp.State, "FAILED");
        var outMap = new Dictionary<string, object?>
        {
            ["executionArn"] = canonArn,
            ["stateMachineArn"] = SmArn(wfId),
            ["name"] = execId,
            ["status"] = status,
            ["startDate"] = ParseIsoEpoch(resp.StartTime),
            ["input"] = string.IsNullOrEmpty(resp.Argument) ? "{}" : resp.Argument,
        };
        if (!string.IsNullOrEmpty(resp.EndTime)) outMap["stopDate"] = ParseIsoEpoch(resp.EndTime);
        if (!string.IsNullOrEmpty(resp.Result)) outMap["output"] = resp.Result;
        if (!string.IsNullOrEmpty(resp.ErrorCode))
        {
            outMap["error"] = resp.ErrorCode;
            outMap["cause"] = resp.ErrorCause;
        }
        if (SchemaMode == SchemaMode.StrictEnvelope)
        {
            outMap["_bridgeMeta"] = new Dictionary<string, object?>
            {
                ["gcpExecutionName"] = resp.Name,
                ["gcpState"] = resp.State,
            };
        }
        return outMap;
    }

    public Dictionary<string, object?> GetExecutionHistory(
        string executionArn,
        int maxResults = 100,
        bool reverseOrder = false,
        bool includeExecutionData = true)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var (execPath, _, _, _) = ExecPathFromArn(executionArn);
        var headers = OutgoingHeaders("sfn.GetExecutionHistory");
        var execDoc = _transport.GetExecution(execPath, headers);
        var steps = _transport.ListStepEntries(execPath, headers);

        var events = new List<Dictionary<string, object?>>();
        int evId = 1;
        events.Add(new Dictionary<string, object?>
        {
            ["id"] = evId,
            ["previousEventId"] = 0,
            ["type"] = "ExecutionStarted",
            ["timestamp"] = ParseIsoEpoch(execDoc.StartTime),
            ["executionStartedEventDetails"] = includeExecutionData
                ? new Dictionary<string, object?> { ["input"] = execDoc.Argument }
                : new Dictionary<string, object?>(),
        });

        foreach (var step in steps)
        {
            evId++;
            events.Add(new Dictionary<string, object?>
            {
                ["id"] = evId,
                ["previousEventId"] = evId - 1,
                ["type"] = "TaskStateEntered",
                ["timestamp"] = ParseIsoEpoch(step.CreateTime),
                ["stateEnteredEventDetails"] = new Dictionary<string, object?> { ["name"] = step.Step },
            });
            if (step.State is "STATE_SUCCEEDED" or "STATE_FAILED" or "STATE_CANCELLED")
            {
                evId++;
                events.Add(new Dictionary<string, object?>
                {
                    ["id"] = evId,
                    ["previousEventId"] = evId - 1,
                    ["type"] = "TaskStateExited",
                    ["timestamp"] = ParseIsoEpoch(step.UpdateTime),
                    ["stateExitedEventDetails"] = new Dictionary<string, object?> { ["name"] = step.Step },
                });
            }
        }

        if (execDoc.State == "SUCCEEDED")
        {
            evId++;
            events.Add(new Dictionary<string, object?>
            {
                ["id"] = evId,
                ["previousEventId"] = evId - 1,
                ["type"] = "ExecutionSucceeded",
                ["timestamp"] = ParseIsoEpoch(execDoc.EndTime),
                ["executionSucceededEventDetails"] = includeExecutionData
                    ? new Dictionary<string, object?> { ["output"] = execDoc.Result }
                    : new Dictionary<string, object?>(),
            });
        }
        else if (execDoc.State == "FAILED")
        {
            evId++;
            events.Add(new Dictionary<string, object?>
            {
                ["id"] = evId,
                ["previousEventId"] = evId - 1,
                ["type"] = "ExecutionFailed",
                ["timestamp"] = ParseIsoEpoch(execDoc.EndTime),
                ["executionFailedEventDetails"] = new Dictionary<string, object?>
                {
                    ["error"] = string.IsNullOrEmpty(execDoc.ErrorCode) ? "ExecutionFailed" : execDoc.ErrorCode,
                    ["cause"] = execDoc.ErrorCause,
                },
            });
        }
        else if (execDoc.State == "CANCELLED")
        {
            evId++;
            events.Add(new Dictionary<string, object?>
            {
                ["id"] = evId,
                ["previousEventId"] = evId - 1,
                ["type"] = "ExecutionAborted",
                ["timestamp"] = ParseIsoEpoch(execDoc.EndTime),
                ["executionAbortedEventDetails"] = new Dictionary<string, object?>(),
            });
        }

        if (reverseOrder) events.Reverse();
        if (maxResults > 0 && events.Count > maxResults) events = events.Take(maxResults).ToList();
        return new Dictionary<string, object?> { ["events"] = events };
    }

    public Dictionary<string, object?> ListExecutions(
        string stateMachineArn,
        string? statusFilter = null,
        int maxResults = 100)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (!string.IsNullOrEmpty(statusFilter) && !ValidStatusFilters.Contains(statusFilter))
        {
            throw new ValidationException($"Invalid statusFilter: {statusFilter}");
        }
        var wfId = WorkflowIdFromSmArn(stateMachineArn);
        var headers = OutgoingHeaders("sfn.ListExecutions");
        var raw = _transport.ListExecutions(WorkflowPath(wfId), headers);
        var items = new List<Dictionary<string, object?>>();
        foreach (var ex in raw)
        {
            var status = GcpToSfnStatus.GetValueOrDefault(ex.State, "FAILED");
            if (!string.IsNullOrEmpty(statusFilter) && !string.Equals(statusFilter, status, StringComparison.Ordinal))
            {
                continue;
            }
            var execId = ex.Name.Contains("/executions/", StringComparison.Ordinal)
                ? ex.Name[(ex.Name.LastIndexOf("/executions/", StringComparison.Ordinal) + "/executions/".Length)..]
                : ex.Name;
            var item = new Dictionary<string, object?>
            {
                ["executionArn"] = ExecArn(wfId, execId),
                ["stateMachineArn"] = SmArn(wfId),
                ["name"] = execId,
                ["status"] = status,
                ["startDate"] = ParseIsoEpoch(ex.StartTime),
            };
            if (!string.IsNullOrEmpty(ex.EndTime)) item["stopDate"] = ParseIsoEpoch(ex.EndTime);
            items.Add(item);
        }
        if (maxResults > 0 && items.Count > maxResults) items = items.Take(maxResults).ToList();
        return new Dictionary<string, object?> { ["executions"] = items };
    }

    public Dictionary<string, object?> StopExecution(string executionArn, string? error = null, string? cause = null)
    {
        _ = error;
        _ = cause;
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var (execPath, _, _, _) = ExecPathFromArn(executionArn);
        var headers = OutgoingHeaders("sfn.StopExecution");
        var resp = _transport.CancelExecution(execPath, headers);
        return new Dictionary<string, object?> { ["stopDate"] = ParseIsoEpoch(resp.EndTime) };
    }

    private string ResolveCallbackId(string taskToken, IReadOnlyDictionary<string, string> headers)
    {
        var (execArn, cbId) = DecodeTaskToken(taskToken);
        if (!string.IsNullOrEmpty(cbId))
        {
            if (!string.IsNullOrEmpty(execArn))
            {
                var (execPath, _, _, _) = ExecPathFromArn(execArn);
                var ex = _transport.GetExecution(execPath, headers);
                if (!string.Equals(ex.State, "ACTIVE", StringComparison.Ordinal))
                {
                    throw new TaskTimedOutException($"Execution is already {ex.State}");
                }
            }
            return cbId;
        }
        var (path, _, _, _) = ExecPathFromArn(execArn);
        var execRec = _transport.GetExecution(path, headers);
        if (!string.Equals(execRec.State, "ACTIVE", StringComparison.Ordinal))
        {
            throw new TaskTimedOutException($"Execution is already {execRec.State}");
        }
        if (string.IsNullOrEmpty(execRec.CallbackId))
        {
            throw new InvalidTokenException("Execution does not have an active callback");
        }
        return execRec.CallbackId;
    }

    public Dictionary<string, object?> SendTaskSuccess(string taskToken, string output)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        try
        {
            using var _ = JsonDocument.Parse(output);
        }
        catch (Exception ex)
        {
            throw new InvalidOutputException($"Invalid JSON output: {ex.Message}");
        }
        var headers = OutgoingHeaders("sfn.SendTaskSuccess");
        var cbId = ResolveCallbackId(taskToken, headers);
        _transport.SendCallback(cbId, new Dictionary<string, object?> { ["ok"] = true, ["output"] = output }, headers);
        return new Dictionary<string, object?>();
    }

    public Dictionary<string, object?> SendTaskFailure(string taskToken, string error = "TaskFailed", string cause = "")
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var headers = OutgoingHeaders("sfn.SendTaskFailure");
        var cbId = ResolveCallbackId(taskToken, headers);
        _transport.SendCallback(cbId, new Dictionary<string, object?>
        {
            ["ok"] = false,
            ["error"] = string.IsNullOrEmpty(error) ? "TaskFailed" : error,
            ["cause"] = cause,
        }, headers);
        return new Dictionary<string, object?>();
    }

    public Dictionary<string, object?> SendTaskHeartbeat(string taskToken)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var headers = OutgoingHeaders("sfn.SendTaskHeartbeat");
        var (execArn, _) = DecodeTaskToken(taskToken);
        if (string.IsNullOrEmpty(execArn))
        {
            throw new InvalidTokenException("taskToken missing execution reference");
        }
        var (execPath, _, _, _) = ExecPathFromArn(execArn);
        _transport.SendHeartbeat(execPath, headers);
        return new Dictionary<string, object?>();
    }

    public Dictionary<string, object?> DescribeStateMachine(string stateMachineArn)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var wfId = WorkflowIdFromSmArn(stateMachineArn);
        var headers = OutgoingHeaders("sfn.DescribeStateMachine");
        var wf = _transport.GetWorkflow(WorkflowPath(wfId), headers);
        return new Dictionary<string, object?>
        {
            ["stateMachineArn"] = SmArn(wfId),
            ["name"] = wfId,
            ["status"] = string.IsNullOrEmpty(wf.State) ? "ACTIVE" : wf.State,
            ["definition"] = wf.SourceContents,
            ["roleArn"] = $"arn:aws:iam::{_awsAccountId}:role/workflows-bridge-role",
            ["type"] = "STANDARD",
            ["creationDate"] = ParseIsoEpoch(wf.CreateTime),
        };
    }

    public Dictionary<string, object?> CreateStateMachine(string name, string definition, string roleArn)
    {
        _ = roleArn;
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (!_autoProvisionDev)
        {
            throw new AccessDeniedException();
        }
        var wfName = (name ?? string.Empty).Trim();
        if (string.IsNullOrEmpty(wfName))
        {
            throw new ValidationException("name must not be empty");
        }
        try
        {
            using var _ = JsonDocument.Parse(definition);
        }
        catch (Exception ex)
        {
            throw new ValidationException($"Invalid state machine definition JSON: {ex.Message}");
        }
        var headers = OutgoingHeaders("sfn.CreateStateMachine");
        var wf = _transport.CreateWorkflow($"projects/{_projectId}/locations/{_region}", wfName, definition, "Dev-provisioned workflow", headers);
        return new Dictionary<string, object?>
        {
            ["stateMachineArn"] = SmArn(wfName),
            ["creationDate"] = ParseIsoEpoch(wf.CreateTime),
        };
    }

    public void Dispose()
    {
        Interlocked.Exchange(ref _disposed, 1);
    }
}
