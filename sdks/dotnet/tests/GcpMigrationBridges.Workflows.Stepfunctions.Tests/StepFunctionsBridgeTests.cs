using System.Text;
using GcpMigrationBridges.Core;
using GcpMigrationBridges.Workflows.Stepfunctions;
using Google.Cloud.Workflows.Executions.V1;
using Xunit;

namespace GcpMigrationBridges.Workflows.Stepfunctions.Tests;

public sealed class StepFunctionsBridgeTests
{
    private sealed class CustomWorkflowsTransport : IWorkflowsTransport
    {
        public string State { get; set; } = "ACTIVE";
        public string Result { get; set; } = string.Empty;

        public WorkflowExecutionRecord CreateExecution(string parent, string argument, string callLogLevel, IReadOnlyDictionary<string, string> headers) =>
            new($"{parent}/executions/custom-dotnet-55", State, argument, string.Empty, "2026-11-29T10:00:00Z", string.Empty, callLogLevel, "cb-dotnet-55", "https://example.invalid/cb/cb-dotnet-55");

        public WorkflowExecutionRecord GetExecution(string name, IReadOnlyDictionary<string, string> headers) =>
            new(name, State, "{\"orderId\":\"dotnet-55\"}", Result, "2026-11-29T10:00:00Z", State == "ACTIVE" ? string.Empty : "2026-11-29T10:01:00Z", "CALL_LOG_LEVEL_UNSPECIFIED", "cb-dotnet-55", "https://example.invalid/cb/cb-dotnet-55");

        public IReadOnlyList<WorkflowExecutionRecord> ListExecutions(string parent, IReadOnlyDictionary<string, string> headers) => [];

        public WorkflowExecutionRecord CancelExecution(string name, IReadOnlyDictionary<string, string> headers)
        {
            State = "CANCELLED";
            return new(name, "CANCELLED", "{}", string.Empty, "2026-11-29T10:00:00Z", "2026-11-29T10:01:00Z", string.Empty);
        }

        public IReadOnlyList<StepEntryRecord> ListStepEntries(string parent, IReadOnlyDictionary<string, string> headers) => [];

        public WorkflowExecutionRecord SendCallback(string callbackId, IReadOnlyDictionary<string, object?> payload, IReadOnlyDictionary<string, string> headers)
        {
            bool ok = !(payload.TryGetValue("ok", out var v) && v is false);
            State = ok ? "SUCCEEDED" : "FAILED";
            Result = ok ? payload["output"]?.ToString() ?? "{}" : string.Empty;
            return GetExecution("custom", headers);
        }

        public IReadOnlyDictionary<string, object?> SendHeartbeat(string executionName, IReadOnlyDictionary<string, string> headers) =>
            new Dictionary<string, object?> { ["ok"] = true };

        public WorkflowDefinitionRecord GetWorkflow(string name, IReadOnlyDictionary<string, string> headers) =>
            throw new StateMachineDoesNotExistException("missing");

        public WorkflowDefinitionRecord CreateWorkflow(string parent, string workflowId, string sourceContents, string description, IReadOnlyDictionary<string, string> headers) =>
            new($"{parent}/workflows/{workflowId}", "ACTIVE", "000001-dev", "2026-11-29T10:00:00Z", "2026-11-29T10:00:00Z", description, sourceContents);
    }

    [Fact]
    public void OfflineNativeClientSchemaModeAuditRedactionAndOperations()
    {
        var tr = new InMemoryWorkflowsTransport();
        tr.RegisterWorkflow("acme-prod", "us-central1", "orders", "main:\n  steps:\n    - ok:\n        return: done\n");

        using var client = new StepFunctionsBridgeClient(
            projectId: "acme-prod",
            region: "us-central1",
            schemaMode: SchemaMode.StrictEnvelope,
            transport: tr);

        Assert.IsAssignableFrom<ExecutionsClient>(client.NativeClient);
        Assert.Equal(SchemaMode.StrictEnvelope, client.SchemaMode);
        Assert.Throws<ArgumentException>(() => new StepFunctionsBridgeClient("BOGUS", transport: tr));

        var actor = new AuditActor
        {
            Actor = "alice@corp.com",
            OidcToken = "eyJ.dotnet-sfn-secret-jwt",
            Reason = "order-saga",
        };
        Assert.DoesNotContain("dotnet-sfn-secret-jwt", actor.ToString());

        using var scoped = client.ForAuditActor(actor);
        var smArn = "arn:aws:states:us-east-1:123456789012:stateMachine:orders";
        Assert.Throws<InvalidExecutionInputException>(() => scoped.StartExecution(smArn, "bad", "{bad"));

        var st1 = scoped.StartExecution(smArn, "dup-dn", "{\"b\":2,\"a\":1}");
        var meta = Assert.IsType<Dictionary<string, object?>>(st1["_bridgeMeta"]);
        Assert.Equal("STRICT_ENVELOPE", meta["schemaMode"]);

        var st2 = scoped.StartExecution(smArn, "dup-dn", "{ \"a\": 1, \"b\": 2 }");
        Assert.Equal(st1["executionArn"], st2["executionArn"]);
        Assert.Single(tr.Calls, c => c.Op == "createExecution");

        Assert.Throws<ExecutionAlreadyExistsException>(() => scoped.StartExecution(smArn, "dup-dn", "{\"a\":99}"));

        var startCall = tr.Calls.First(c => c.Op == "createExecution");
        Assert.Contains("alice@corp.com", startCall.Headers["X-Goog-Request-Reason"]);
        Assert.Contains("src=sfn.StartExecution", startCall.Headers["X-Goog-Request-Reason"]);
        Assert.Equal("Bearer eyJ.dotnet-sfn-secret-jwt", startCall.Headers["Authorization"]);

        var syncRes = scoped.StartSyncExecution(smArn, "sync-dn", "{\"fast\":true}");
        Assert.Equal("SUCCEEDED", syncRes["status"]);

        var execArn = Assert.IsType<string>(st1["executionArn"]);
        var desc = scoped.DescribeExecution(execArn);
        Assert.Equal("SUCCEEDED", desc["status"]);

        var hist = scoped.GetExecutionHistory(execArn);
        var events = Assert.IsType<List<Dictionary<string, object?>>>(hist["events"]);
        Assert.Equal("ExecutionStarted", events[0]["type"]);
        Assert.Equal("ExecutionSucceeded", events[^1]["type"]);

        var listed = scoped.ListExecutions(smArn, "SUCCEEDED");
        Assert.Equal(2, Assert.IsType<List<Dictionary<string, object?>>>(listed["executions"]).Count);
        Assert.Empty(Assert.IsType<List<Dictionary<string, object?>>>(scoped.ListExecutions(smArn, "RUNNING")["executions"]));

        var cbExec = scoped.StartExecution(smArn, "cancel-dn", "{\"waitForCallback\":true}");
        scoped.StopExecution(Assert.IsType<string>(cbExec["executionArn"]));
        Assert.Equal("ABORTED", scoped.DescribeExecution(Assert.IsType<string>(cbExec["executionArn"]))["status"]);

        Assert.Throws<ExecutionDoesNotExistException>(() =>
            scoped.DescribeExecution("arn:aws:states:us-east-1:000000000000:execution:orders:missing"));

        var sm = scoped.DescribeStateMachine(smArn);
        Assert.Equal("orders", sm["name"]);
        var denied = Assert.Throws<AccessDeniedException>(() =>
            scoped.CreateStateMachine("blocked", "{}", "arn:aws:iam::0:role/r"));
        Assert.Equal("bridge-cpguard", denied.ErrorOrigin);
    }

    [Fact]
    public void CustomTransportCallbacksHeartbeatAndDevProvisioning()
    {
        var customTr = new CustomWorkflowsTransport();
        using var client = new StepFunctionsBridgeClient(autoProvisionDev: true, transport: customTr);
        var started = client.StartExecution(
            "arn:aws:states:us-east-1:123456789012:stateMachine:saga",
            input: "{\"orderId\":\"dotnet-55\"}");
        var execArn = Assert.IsType<string>(started["executionArn"]);
        Assert.Equal("arn:aws:states:us-east-1:000000000000:execution:saga:custom-dotnet-55", execArn);

        client.SendTaskHeartbeat(Assert.IsType<string>(started["taskToken"]));
        var unpadded = Convert.ToBase64String(Encoding.UTF8.GetBytes(execArn))
            .Replace('+', '-').Replace('/', '_').TrimEnd('=');
        Assert.Throws<InvalidOutputException>(() => client.SendTaskSuccess(unpadded, "{bad"));
        client.SendTaskSuccess(unpadded, "{\"approved\":true}");

        var desc = client.DescribeExecution(execArn);
        Assert.Equal("SUCCEEDED", desc["status"]);
        Assert.Equal("{\"approved\":true}", desc["output"]);

        Assert.Throws<TaskTimedOutException>(() => client.SendTaskSuccess(unpadded, "{}"));
        Assert.Throws<StateMachineDoesNotExistException>(() => client.DescribeStateMachine("missing"));

        var created = client.CreateStateMachine("dev-wf", "{\"StartAt\":\"Ok\",\"States\":{\"Ok\":{\"Type\":\"Pass\",\"End\":true}}}", "arn:aws:iam::0:role/r");
        Assert.EndsWith(":stateMachine:dev-wf", Assert.IsType<string>(created["stateMachineArn"]));

        var mem = new InMemoryWorkflowsTransport();
        using var c2 = new StepFunctionsBridgeClient(transport: mem);
        var fExec = c2.StartExecution("arn:aws:states:us-east-1:123456789012:stateMachine:saga", "fail-dn", "{\"waitForCallback\":true}");
        var padded = Convert.ToBase64String(Encoding.UTF8.GetBytes(Assert.IsType<string>(fExec["executionArn"])))
            .Replace('+', '-').Replace('/', '_');
        c2.SendTaskFailure(padded, "PaymentDeclined", "insufficient funds");
        var fDesc = c2.DescribeExecution(Assert.IsType<string>(fExec["executionArn"]));
        Assert.Equal("FAILED", fDesc["status"]);
        Assert.Equal("PaymentDeclined", fDesc["error"]);
        Assert.Throws<TaskTimedOutException>(() => c2.SendTaskHeartbeat(padded));
        Assert.Throws<InvalidTokenException>(() => c2.SendTaskSuccess("bad!token!", "{}"));
        var anonSync = c2.StartSyncExecution("arn:aws:states:us-east-1:123456789012:stateMachine:saga", input: "{\"anon\":true}");
        Assert.EndsWith($":{anonSync["name"]}", Assert.IsType<string>(anonSync["executionArn"]));
    }

    [Fact]
    public void NonStringTaskTokenFieldsThrowInvalidTokenExceptionAcrossAllTaskApis()
    {
        using var client = new StepFunctionsBridgeClient(transport: new InMemoryWorkflowsTransport());
        string b64NonStringCb = Convert.ToBase64String(Encoding.UTF8.GetBytes("{\"callbackId\":123}"))
            .Replace('+', '-').Replace('/', '_').TrimEnd('=');

        foreach (var badToken in new[]
        {
            "{\"callbackId\":123}",
            b64NonStringCb,
            "{\"callbackId\":\"cb1\",\"execArn\":123}",
            "{\"callbackId\":\"cb1\",\"executionArn\":true}",
        })
        {
            Assert.Throws<InvalidTokenException>(() => client.SendTaskHeartbeat(badToken));
            Assert.Throws<InvalidTokenException>(() => client.SendTaskSuccess(badToken, "{}"));
            Assert.Throws<InvalidTokenException>(() => client.SendTaskFailure(badToken, "err", "cause"));
        }
    }
}
