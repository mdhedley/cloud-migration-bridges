using System.Text;
using System.Text.Json.Nodes;
using GcpMigrationBridges.Core;
using GcpMigrationBridges.Serverless.AwsLambda;

namespace GcpMigrationBridges.Serverless.AzureFunctions;

public sealed class BridgeFunctionContext : BridgeClient<NativeInvocation>
{
    public string InvocationId { get; }
    public string FunctionName { get; }
    public string TraceContext { get; }

    public BridgeFunctionContext(
        NativeInvocation nativeInvocation,
        string? invocationId = null,
        string functionName = "azure-function",
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
        : base(nativeInvocation, schemaMode, boundAuditActor)
    {
        var ceId = LambdaContext.HeaderCI(nativeInvocation.Headers, "ce-id");
        InvocationId = !string.IsNullOrWhiteSpace(invocationId)
            ? invocationId
            : (!string.IsNullOrEmpty(ceId) ? ceId : Guid.NewGuid().ToString("D"));
        FunctionName = functionName;
        var tp = LambdaContext.HeaderCI(nativeInvocation.Headers, "traceparent");
        TraceContext = !string.IsNullOrEmpty(tp)
            ? tp
            : LambdaContext.HeaderCI(nativeInvocation.Headers, "X-Cloud-Trace-Context");
    }

    public new BridgeFunctionContext ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new BridgeFunctionContext(NativeClient, InvocationId, FunctionName, SchemaMode, actor);
    }
}

public static class AzureFunctionsAdapters
{
    private const int StrictMaxSyncBytes = 6 * 1024 * 1024;

    public static HttpShimResponse InvokeHttp(
        NativeInvocation req,
        Func<NativeInvocation, BridgeFunctionContext, JsonNode?> handler,
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
    {
        ArgumentNullException.ThrowIfNull(req);
        ArgumentNullException.ThrowIfNull(handler);
        var ctx = BuildContext(req, "http-trigger", schemaMode, boundAuditActor);
        var body = req.Body ?? Array.Empty<byte>();
        if (ctx.SchemaMode == SchemaMode.StrictEnvelope && body.Length > StrictMaxSyncBytes)
        {
            return JsonError(413, "request payload exceeds 6 MiB strict envelope limit");
        }

        try
        {
            var result = InvokeWithActor(ctx, req, () => handler(req, ctx));
            HttpShimResponse resp;
            if (result is JsonObject obj &&
                obj.TryGetPropertyValue("statusCode", out var scNode) &&
                scNode is not null &&
                obj.TryGetPropertyValue("body", out var bNode))
            {
                var status = scNode.GetValue<int>();
                var outHdrs = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
                if (obj.TryGetPropertyValue("headers", out var hdrNode) && hdrNode is JsonObject ho)
                {
                    foreach (var kv in ho)
                    {
                        outHdrs[kv.Key] = kv.Value?.ToString() ?? string.Empty;
                    }
                }
                var bodyBytes = bNode is null
                    ? Array.Empty<byte>()
                    : (bNode is JsonValue jv && jv.TryGetValue<string>(out var s)
                        ? Encoding.UTF8.GetBytes(s)
                        : Encoding.UTF8.GetBytes(bNode.ToJsonString()));
                resp = new HttpShimResponse(status, outHdrs, bodyBytes);
            }
            else
            {
                resp = new HttpShimResponse(
                    200,
                    new Dictionary<string, string> { ["content-type"] = "application/json" },
                    Encoding.UTF8.GetBytes(result?.ToJsonString() ?? "{\"status\":\"ok\"}"));
            }
            return ApplyStrictAzureHeaders(resp, ctx);
        }
        catch
        {
            return JsonError(500, "azure http handler failed");
        }
    }

    public static HttpShimResponse InvokeCosmosTrigger(
        NativeInvocation req,
        Func<JsonArray, BridgeFunctionContext, JsonNode?> handler,
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
    {
        ArgumentNullException.ThrowIfNull(req);
        ArgumentNullException.ThrowIfNull(handler);
        var ctx = BuildContext(req, "cosmos-trigger", schemaMode, boundAuditActor);
        var docs = new JsonArray();
        var raw = Encoding.UTF8.GetString(req.Body ?? Array.Empty<byte>()).Trim();
        if (!string.IsNullOrEmpty(raw))
        {
            JsonNode? parsed;
            try
            {
                parsed = JsonNode.Parse(raw);
            }
            catch
            {
                return JsonError(400, "invalid cosmos trigger JSON");
            }

            if (parsed is JsonArray arr)
            {
                foreach (var item in arr)
                {
                    docs.Add(item?.DeepClone());
                }
            }
            else if (parsed is JsonObject obj)
            {
                if (obj.TryGetPropertyValue("Documents", out var docsNode) && docsNode is not null)
                {
                    if (docsNode is not JsonArray embedded)
                    {
                        return JsonError(400, "invalid cosmos trigger Documents");
                    }
                    foreach (var item in embedded)
                    {
                        docs.Add(item?.DeepClone());
                    }
                }
                else
                {
                    docs.Add(obj.DeepClone());
                }
            }
            else
            {
                return JsonError(400, "invalid cosmos trigger JSON");
            }
        }

        try
        {
            var result = InvokeWithActor(ctx, req, () => handler(docs, ctx));
            var bodyStr = result?.ToJsonString()
                ?? new JsonObject { ["status"] = "processed", ["documents"] = docs.Count }.ToJsonString();
            return new HttpShimResponse(
                200,
                new Dictionary<string, string> { ["content-type"] = "application/json" },
                Encoding.UTF8.GetBytes(bodyStr));
        }
        catch
        {
            return JsonError(500, "cosmos handler failed");
        }
    }

    public static HttpShimResponse HandleEventGridWebhook(
        NativeInvocation req,
        Func<JsonArray, BridgeFunctionContext, JsonNode?>? handler = null,
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
    {
        ArgumentNullException.ThrowIfNull(req);
        if (string.Equals(req.Method, "OPTIONS", StringComparison.OrdinalIgnoreCase))
        {
            var origin = LambdaContext.HeaderCI(req.Headers, "WebHook-Request-Origin");
            if (string.IsNullOrEmpty(origin)) origin = "*";
            return new HttpShimResponse(
                200,
                new Dictionary<string, string>
                {
                    ["WebHook-Allowed-Origin"] = origin,
                    ["WebHook-Allowed-Rate"] = "*",
                },
                Array.Empty<byte>());
        }

        var events = new JsonArray();
        try
        {
            var node = JsonNode.Parse(req.Body ?? Array.Empty<byte>());
            if (node is JsonArray arr)
            {
                foreach (var item in arr)
                {
                    events.Add(item?.DeepClone());
                }
            }
            else if (node is JsonObject obj)
            {
                events.Add(obj.DeepClone());
            }
            else
            {
                return JsonError(400, "invalid webhook JSON");
            }
        }
        catch
        {
            return JsonError(400, "invalid webhook JSON");
        }

        var isValidationHeader = string.Equals(
            LambdaContext.HeaderCI(req.Headers, "aeg-event-type"),
            "SubscriptionValidation",
            StringComparison.OrdinalIgnoreCase);
        foreach (var item in events)
        {
            if (item is not JsonObject ev)
            {
                return JsonError(400, "invalid webhook event object");
            }
            string? evType = null;
            if (ev.TryGetPropertyValue("eventType", out var evTypeNode) && evTypeNode is not null)
            {
                if (evTypeNode is not JsonValue evTypeVal || !evTypeVal.TryGetValue<string>(out var parsedEvType))
                {
                    return JsonError(400, "invalid webhook eventType");
                }
                evType = parsedEvType;
            }
            JsonObject? dataObj = null;
            if (ev.TryGetPropertyValue("data", out var dataNode) && dataNode is not null)
            {
                if (dataNode is not JsonObject objData)
                {
                    return JsonError(400, "invalid webhook event data");
                }
                dataObj = objData;
            }
            if (evType == "Microsoft.EventGrid.SubscriptionValidationEvent" || isValidationHeader)
            {
                if (dataObj is not null &&
                    dataObj.TryGetPropertyValue("validationCode", out var codeNode) &&
                    codeNode is not null)
                {
                    if (codeNode is not JsonValue codeVal || !codeVal.TryGetValue<string>(out var code))
                    {
                        return JsonError(400, "invalid webhook validationCode");
                    }
                    if (!string.IsNullOrEmpty(code))
                    {
                        return new HttpShimResponse(
                            200,
                            new Dictionary<string, string> { ["content-type"] = "application/json" },
                            Encoding.UTF8.GetBytes(new JsonObject { ["validationResponse"] = code }.ToJsonString()));
                    }
                }
            }
        }

        if (handler is null)
        {
            return new HttpShimResponse(
                200,
                new Dictionary<string, string> { ["content-type"] = "application/json" },
                Encoding.UTF8.GetBytes("{\"status\":\"accepted\"}"));
        }

        var ctx = BuildContext(req, "eventgrid-webhook", schemaMode, boundAuditActor);
        try
        {
            var result = InvokeWithActor(ctx, req, () => handler(events, ctx));
            var bodyStr = result?.ToJsonString()
                ?? new JsonObject { ["status"] = "accepted", ["count"] = events.Count }.ToJsonString();
            return new HttpShimResponse(
                200,
                new Dictionary<string, string> { ["content-type"] = "application/json" },
                Encoding.UTF8.GetBytes(bodyStr));
        }
        catch
        {
            return JsonError(500, "webhook handler failed");
        }
    }

    private static BridgeFunctionContext BuildContext(
        NativeInvocation req,
        string functionName,
        SchemaMode? schemaMode,
        AuditActor? boundAuditActor)
    {
        var resolved = schemaMode ?? SchemaModeExtensions.FromEnvironment();
        return new BridgeFunctionContext(
            req,
            functionName: functionName,
            schemaMode: resolved,
            boundAuditActor: boundAuditActor);
    }

    private static T InvokeWithActor<T>(BridgeFunctionContext ctx, NativeInvocation req, Func<T> fn)
    {
        var sub = LambdaContext.HeaderCI(req.Headers, "ce-actorsubject");
        AuditActor? actor = !string.IsNullOrEmpty(sub)
            ? new AuditActor { Actor = sub }
            : ctx.BoundAuditActor;
        if (actor is not null)
        {
            return ctx.WithAuditActor(actor, fn);
        }
        return fn();
    }

    private static HttpShimResponse ApplyStrictAzureHeaders(HttpShimResponse resp, BridgeFunctionContext ctx)
    {
        if (ctx.SchemaMode != SchemaMode.StrictEnvelope)
        {
            return resp;
        }
        var hdrs = new Dictionary<string, string>(resp.Headers, StringComparer.OrdinalIgnoreCase);
        if (!hdrs.ContainsKey("x-ms-invocation-id"))
        {
            hdrs["x-ms-invocation-id"] = ctx.InvocationId;
        }
        return new HttpShimResponse(resp.StatusCode, hdrs, resp.Body, resp.Cookies);
    }

    private static HttpShimResponse JsonError(int statusCode, string message) =>
        new(
            statusCode,
            new Dictionary<string, string> { ["content-type"] = "application/json" },
            Encoding.UTF8.GetBytes(new JsonObject { ["error"] = message }.ToJsonString()));
}
