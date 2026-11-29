using System.Globalization;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using GcpMigrationBridges.Core;

namespace GcpMigrationBridges.Serverless.AwsLambda;

public sealed class LambdaContext : BridgeClient<NativeInvocation>
{
    private readonly long _deadlineEpochMs;

    public string AwsRequestId { get; }
    public string InvokedFunctionArn { get; }
    public string FunctionName { get; }
    public string FunctionVersion { get; }
    public int MemoryLimitInMb { get; }
    public string XRayTraceId { get; }

    public LambdaContext(
        NativeInvocation nativeInvocation,
        string? awsRequestId = null,
        string? invokedFunctionArn = null,
        string functionName = "shim",
        string functionVersion = "$LATEST",
        int memoryLimitInMb = 512,
        int timeoutSeconds = 300,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
        : base(nativeInvocation, schemaMode, boundAuditActor)
    {
        var ceId = HeaderCI(nativeInvocation.Headers, "ce-id");
        AwsRequestId = !string.IsNullOrWhiteSpace(awsRequestId)
            ? awsRequestId
            : (!string.IsNullOrEmpty(ceId) ? ceId : Guid.NewGuid().ToString("D"));
        InvokedFunctionArn = invokedFunctionArn ?? "arn:aws:lambda:us-east-1:000000000000:function:shim:$LATEST";
        FunctionName = functionName;
        FunctionVersion = functionVersion;
        MemoryLimitInMb = memoryLimitInMb;
        _deadlineEpochMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + Math.Max(1, timeoutSeconds) * 1000L;
        XRayTraceId = ResolveXRayTrace(nativeInvocation.Headers);
    }

    public long GetRemainingTimeInMillis() =>
        Math.Max(0L, _deadlineEpochMs - DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

    public new LambdaContext ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new LambdaContext(
            NativeClient,
            AwsRequestId,
            InvokedFunctionArn,
            FunctionName,
            FunctionVersion,
            MemoryLimitInMb,
            (int)Math.Max(1, GetRemainingTimeInMillis() / 1000),
            SchemaMode,
            actor);
    }

    internal static string HeaderCI(IReadOnlyDictionary<string, string>? headers, string key)
    {
        if (headers is null) return string.Empty;
        foreach (var kv in headers)
        {
            if (string.Equals(kv.Key, key, StringComparison.OrdinalIgnoreCase))
            {
                return kv.Value;
            }
        }
        return string.Empty;
    }

    private static string ResolveXRayTrace(IReadOnlyDictionary<string, string>? headers)
    {
        var tp = HeaderCI(headers, "traceparent");
        if (!string.IsNullOrEmpty(tp))
        {
            try
            {
                return TraceContext.ParseW3CTraceparent(tp).ToXRayTraceId();
            }
            catch (FormatException)
            {
            }
        }
        var ct = HeaderCI(headers, "X-Cloud-Trace-Context");
        if (!string.IsNullOrEmpty(ct))
        {
            try
            {
                return TraceContext.ParseCloudTraceContext(ct).ToXRayTraceId();
            }
            catch (FormatException)
            {
            }
        }
        return HeaderCI(headers, "X-Amzn-Trace-Id");
    }
}

public static class AwsLambdaAdapters
{
    private const int StrictMaxSyncBytes = 6 * 1024 * 1024;
    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private static readonly string[] BinaryCtPrefixes =
    {
        "application/octet-stream",
        "image/",
        "audio/",
        "video/",
        "application/protobuf",
        "application/x-protobuf",
        "multipart/form-data",
        "application/pdf",
        "application/zip",
    };

    public static string EncodeS3ObjectKey(string key)
    {
        if (string.IsNullOrEmpty(key)) return string.Empty;
        var parts = key.Split('/');
        for (var i = 0; i < parts.Length; i++)
        {
            parts[i] = WebUtility.UrlEncode(parts[i]);
        }
        return string.Join('/', parts);
    }

    public static HttpShimResponse InvokeHttpV2(
        NativeInvocation req,
        Func<JsonObject, LambdaContext, JsonNode?> handler,
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
    {
        ArgumentNullException.ThrowIfNull(req);
        ArgumentNullException.ThrowIfNull(handler);
        var ctx = BuildContext(req, schemaMode, boundAuditActor);
        var body = req.Body ?? Array.Empty<byte>();
        if (ctx.SchemaMode == SchemaMode.StrictEnvelope && body.Length > StrictMaxSyncBytes)
        {
            return JsonError(413, "request payload exceeds 6 MiB strict envelope limit");
        }

        var headersObj = new JsonObject();
        var cookiesArr = new JsonArray();
        if (req.Headers is not null)
        {
            foreach (var kv in req.Headers)
            {
                var lk = kv.Key.ToLowerInvariant();
                headersObj[lk] = kv.Value;
                if (lk == "cookie")
                {
                    foreach (var part in kv.Value.Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
                    {
                        cookiesArr.Add(part);
                    }
                }
            }
        }

        var ct = LambdaContext.HeaderCI(req.Headers, "content-type");
        var isBin = IsBinaryPayload(ct, body);

        var ev = new JsonObject
        {
            ["version"] = "2.0",
            ["routeKey"] = "$default",
            ["rawPath"] = string.IsNullOrEmpty(req.Path) ? "/" : req.Path,
            ["rawQueryString"] = req.QueryString,
            ["cookies"] = cookiesArr,
            ["headers"] = headersObj,
            ["isBase64Encoded"] = isBin,
            ["body"] = isBin ? Convert.ToBase64String(body) : Encoding.UTF8.GetString(body),
            ["requestContext"] = new JsonObject
            {
                ["requestId"] = ctx.AwsRequestId,
                ["routeKey"] = "$default",
                ["stage"] = "$default",
                ["http"] = new JsonObject
                {
                    ["method"] = req.Method,
                    ["path"] = string.IsNullOrEmpty(req.Path) ? "/" : req.Path,
                    ["protocol"] = "HTTP/1.1",
                },
            },
        };

        var qsMap = ParseQueryString(req.QueryString);
        if (qsMap.Count > 0)
        {
            var qsObj = new JsonObject();
            foreach (var kv in qsMap)
            {
                qsObj[kv.Key] = string.Join(',', kv.Value);
            }
            ev["queryStringParameters"] = qsObj;
        }

        try
        {
            var result = InvokeWithActor(ctx, req, () => handler(ev, ctx));
            return ApplyStrictHttpHeaders(ParseApiGwResponse(result), ctx);
        }
        catch
        {
            return JsonError(502, "function invocation failed");
        }
    }

    public static HttpShimResponse InvokeHttpV1(
        NativeInvocation req,
        Func<JsonObject, LambdaContext, JsonNode?> handler,
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
    {
        ArgumentNullException.ThrowIfNull(req);
        ArgumentNullException.ThrowIfNull(handler);
        var ctx = BuildContext(req, schemaMode, boundAuditActor);
        var body = req.Body ?? Array.Empty<byte>();
        if (ctx.SchemaMode == SchemaMode.StrictEnvelope && body.Length > StrictMaxSyncBytes)
        {
            return JsonError(413, "request payload exceeds 6 MiB strict envelope limit");
        }

        var headersObj = new JsonObject();
        var multiHeadersObj = new JsonObject();
        if (req.Headers is not null)
        {
            foreach (var kv in req.Headers)
            {
                var lk = kv.Key.ToLowerInvariant();
                headersObj[lk] = kv.Value;
                multiHeadersObj[lk] = new JsonArray { kv.Value };
            }
        }

        JsonObject? qsSingle = null;
        JsonObject? qsMulti = null;
        var qsMap = ParseQueryString(req.QueryString);
        if (qsMap.Count > 0)
        {
            qsSingle = new JsonObject();
            qsMulti = new JsonObject();
            foreach (var kv in qsMap)
            {
                if (kv.Value.Count > 0)
                {
                    qsSingle[kv.Key] = kv.Value[0];
                    var arr = new JsonArray();
                    foreach (var v in kv.Value)
                    {
                        arr.Add(v);
                    }
                    qsMulti[kv.Key] = arr;
                }
            }
        }

        var ct = LambdaContext.HeaderCI(req.Headers, "content-type");
        var isBin = IsBinaryPayload(ct, body);
        var path = string.IsNullOrEmpty(req.Path) ? "/" : req.Path;

        var ev = new JsonObject
        {
            ["resource"] = "/{proxy+}",
            ["path"] = path,
            ["httpMethod"] = req.Method,
            ["headers"] = headersObj,
            ["multiValueHeaders"] = multiHeadersObj,
            ["queryStringParameters"] = qsSingle,
            ["multiValueQueryStringParameters"] = qsMulti,
            ["isBase64Encoded"] = isBin,
            ["body"] = isBin ? Convert.ToBase64String(body) : Encoding.UTF8.GetString(body),
            ["requestContext"] = new JsonObject
            {
                ["requestId"] = ctx.AwsRequestId,
                ["httpMethod"] = req.Method,
                ["path"] = path,
            },
        };

        try
        {
            var result = InvokeWithActor(ctx, req, () => handler(ev, ctx));
            return ApplyStrictHttpHeaders(ParseApiGwResponse(result), ctx);
        }
        catch
        {
            return JsonError(502, "function invocation failed");
        }
    }

    public static HttpShimResponse InvokeSqsPush(
        NativeInvocation req,
        Func<JsonObject, LambdaContext, JsonNode?> handler,
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
    {
        ArgumentNullException.ThrowIfNull(req);
        ArgumentNullException.ThrowIfNull(handler);
        var ctx = BuildContext(req, schemaMode, boundAuditActor);

        JsonObject push;
        try
        {
            var parsed = JsonNode.Parse(req.Body ?? Array.Empty<byte>());
            if (parsed is not JsonObject jo)
            {
                return JsonError(400, "invalid Pub/Sub JSON");
            }
            push = jo;
        }
        catch
        {
            return JsonError(400, "invalid Pub/Sub JSON");
        }

        if (push["message"] is not null && push["message"] is not JsonObject)
        {
            return JsonError(400, "invalid Pub/Sub message");
        }
        var msg = push["message"] as JsonObject ?? new JsonObject();
        var b64 = string.Empty;
        if (msg.TryGetPropertyValue("data", out var dataNode) && dataNode is not null)
        {
            if (dataNode is not JsonValue dataVal || !dataVal.TryGetValue<string>(out var dataStr))
            {
                return JsonError(400, "invalid base64 message.data");
            }
            b64 = dataStr;
        }
        if (msg.TryGetPropertyValue("attributes", out var rawAttrsNode) &&
            rawAttrsNode is not null &&
            rawAttrsNode is not JsonObject)
        {
            return JsonError(400, "invalid Pub/Sub attributes");
        }
        var deliveryAttempt = 1;
        if (push.TryGetPropertyValue("deliveryAttempt", out var attemptNode) && attemptNode is not null)
        {
            if (attemptNode is JsonValue attemptVal && attemptVal.TryGetValue<int>(out var parsedAttempt))
            {
                deliveryAttempt = parsedAttempt;
            }
            else
            {
                return JsonError(400, "invalid Pub/Sub deliveryAttempt");
            }
        }
        string decoded;
        try
        {
            decoded = string.IsNullOrEmpty(b64) ? string.Empty : StrictUtf8.GetString(Convert.FromBase64String(b64));
        }
        catch (Exception ex) when (ex is FormatException or DecoderFallbackException)
        {
            return JsonError(400, "invalid base64 message.data");
        }
        var msgId = ExtractJsonScalarString(msg["messageId"]);
        if (string.IsNullOrEmpty(msgId))
        {
            msgId = ctx.AwsRequestId;
        }
        var attrs = new JsonObject
        {
            ["ApproximateReceiveCount"] = deliveryAttempt.ToString(CultureInfo.InvariantCulture),
        };
        var ord = ExtractJsonScalarString(msg["orderingKey"]);
        if (!string.IsNullOrEmpty(ord))
        {
            attrs["MessageGroupId"] = ord;
        }
        if (ctx.SchemaMode == SchemaMode.StrictEnvelope)
        {
            attrs["MessageEnvelopeMode"] = "STRICT_ENVELOPE";
        }
        else
        {
            try
            {
                if (JsonNode.Parse(decoded) is JsonObject inner &&
                    inner["Type"] is JsonValue tv &&
                    tv.TryGetValue<string>(out var typeStr) &&
                    string.Equals(typeStr, "Notification", StringComparison.Ordinal) &&
                    inner["Message"] is JsonValue mv &&
                    mv.TryGetValue<string>(out var unwrapped))
                {
                    decoded = unwrapped;
                }
            }
            catch
            {
                // Leave plain text/non-SNS JSON untouched
            }
        }

        var ev = new JsonObject
        {
            ["Records"] = new JsonArray
            {
                new JsonObject
                {
                    ["messageId"] = msgId,
                    ["receiptHandle"] = $"pubsub-push-{msgId}",
                    ["body"] = decoded,
                    ["attributes"] = attrs,
                    ["eventSource"] = "aws:sqs",
                },
            },
        };

        try
        {
            var res = InvokeWithActor(ctx, req, () => handler(ev, ctx));
            if (res is JsonObject ro && ro["batchItemFailures"] is JsonArray arr && arr.Count > 0)
            {
                return new HttpShimResponse(
                    500,
                    new Dictionary<string, string> { ["content-type"] = "application/json" },
                    Encoding.UTF8.GetBytes(ro.ToJsonString()));
            }
            return new HttpShimResponse(
                200,
                new Dictionary<string, string> { ["content-type"] = "application/json" },
                Encoding.UTF8.GetBytes(res?.ToJsonString() ?? "{\"status\":\"ok\"}"));
        }
        catch
        {
            return JsonError(500, "sqs handler failed");
        }
    }

    public static HttpShimResponse InvokeS3CloudEvent(
        NativeInvocation req,
        Func<JsonObject, LambdaContext, JsonNode?> handler,
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
    {
        ArgumentNullException.ThrowIfNull(req);
        ArgumentNullException.ThrowIfNull(handler);
        var ctx = BuildContext(req, schemaMode, boundAuditActor);

        JsonObject obj;
        try
        {
            var parsed = JsonNode.Parse(req.Body ?? Array.Empty<byte>());
            if (parsed is not JsonObject jo)
            {
                return JsonError(400, "invalid CloudEvent JSON");
            }
            obj = jo;
        }
        catch
        {
            return JsonError(400, "invalid CloudEvent JSON");
        }

        if (ctx.SchemaMode == SchemaMode.StrictEnvelope &&
            obj["Event"] is JsonValue evVal &&
            evVal.TryGetValue<string>(out var evStr) &&
            string.Equals(evStr, "s3:TestEvent", StringComparison.Ordinal))
        {
            return new HttpShimResponse(
                200,
                new Dictionary<string, string> { ["content-type"] = "application/json" },
                Encoding.UTF8.GetBytes("{\"event\":\"s3:TestEvent\"}"));
        }

        var ceType = LambdaContext.HeaderCI(req.Headers, "ce-type");
        var bucketName = ExtractJsonScalarString(obj["bucket"]);
        var objName = ExtractJsonScalarString(obj["name"]);
        var generation = ExtractJsonScalarString(obj["generation"]);
        var objSize = ExtractJsonLong(obj["size"]);
        var s3Obj = new JsonObject
        {
            ["bucket"] = new JsonObject { ["name"] = bucketName },
            ["object"] = new JsonObject
            {
                ["key"] = EncodeS3ObjectKey(objName),
                ["size"] = objSize,
                ["versionId"] = generation,
            },
        };
        if (ctx.SchemaMode == SchemaMode.StrictEnvelope)
        {
            s3Obj["configurationId"] = "strict-envelope";
        }

        var ev = new JsonObject
        {
            ["Records"] = new JsonArray
            {
                new JsonObject
                {
                    ["eventSource"] = "aws:s3",
                    ["eventName"] = ceType.EndsWith(".deleted", StringComparison.Ordinal) ? "ObjectRemoved:Delete" : "ObjectCreated:Put",
                    ["s3"] = s3Obj,
                },
            },
        };

        try
        {
            var res = InvokeWithActor(ctx, req, () => handler(ev, ctx));
            return new HttpShimResponse(
                200,
                new Dictionary<string, string> { ["content-type"] = "application/json" },
                Encoding.UTF8.GetBytes(res?.ToJsonString() ?? "{}"));
        }
        catch
        {
            return JsonError(500, "s3 handler failed");
        }
    }

    public static HttpShimResponse InvokeDynamoDbStream(
        NativeInvocation req,
        Func<JsonObject, LambdaContext, JsonNode?> handler,
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
    {
        ArgumentNullException.ThrowIfNull(req);
        ArgumentNullException.ThrowIfNull(handler);
        var ctx = BuildContext(req, schemaMode, boundAuditActor);

        JsonObject docEv;
        try
        {
            var parsed = JsonNode.Parse(req.Body ?? Array.Empty<byte>());
            if (parsed is not JsonObject jo)
            {
                return JsonError(400, "invalid CloudEvent JSON");
            }
            docEv = jo;
        }
        catch
        {
            return JsonError(400, "invalid CloudEvent JSON");
        }

        JsonObject? newFields = null;
        if (docEv.TryGetPropertyValue("value", out var valNode) && valNode is not null)
        {
            if (valNode is not JsonObject valObj)
            {
                return JsonError(400, "invalid CloudEvent value");
            }
            if (valObj.TryGetPropertyValue("fields", out var fieldsNode) && fieldsNode is not null)
            {
                if (fieldsNode is not JsonObject fieldsObj)
                {
                    return JsonError(400, "invalid CloudEvent value.fields");
                }
                newFields = fieldsObj;
            }
        }
        JsonObject? oldFields = null;
        if (docEv.TryGetPropertyValue("oldValue", out var oldValNode) && oldValNode is not null)
        {
            if (oldValNode is not JsonObject oldValObj)
            {
                return JsonError(400, "invalid CloudEvent oldValue");
            }
            if (oldValObj.TryGetPropertyValue("fields", out var oldFieldsNode) && oldFieldsNode is not null)
            {
                if (oldFieldsNode is not JsonObject oldFieldsObj)
                {
                    return JsonError(400, "invalid CloudEvent oldValue.fields");
                }
                oldFields = oldFieldsObj;
            }
        }
        var newImg = newFields is not null && newFields.Count > 0 ? FirestoreFieldsToDdb(newFields) : null;
        var oldImg = oldFields is not null && oldFields.Count > 0 ? FirestoreFieldsToDdb(oldFields) : null;
        var evName = (newImg is not null && oldImg is null)
            ? "INSERT"
            : ((oldImg is not null && newImg is null) ? "REMOVE" : "MODIFY");

        var ddb = new JsonObject
        {
            ["StreamViewType"] = "NEW_AND_OLD_IMAGES",
        };
        if (newImg is not null)
        {
            ddb["NewImage"] = newImg;
        }
        if (oldImg is not null)
        {
            ddb["OldImage"] = oldImg;
        }

        var ev = new JsonObject
        {
            ["Records"] = new JsonArray
            {
                new JsonObject
                {
                    ["eventID"] = ctx.AwsRequestId,
                    ["eventSource"] = "aws:dynamodb",
                    ["eventName"] = evName,
                    ["dynamodb"] = ddb,
                },
            },
        };

        try
        {
            var res = InvokeWithActor(ctx, req, () => handler(ev, ctx));
            return new HttpShimResponse(
                200,
                new Dictionary<string, string> { ["content-type"] = "application/json" },
                Encoding.UTF8.GetBytes(res?.ToJsonString() ?? "{}"));
        }
        catch
        {
            return JsonError(500, "dynamodb handler failed");
        }
    }

    public static HttpShimResponse InvokeEventBridge(
        NativeInvocation req,
        Func<JsonObject, LambdaContext, JsonNode?> handler,
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
    {
        ArgumentNullException.ThrowIfNull(req);
        ArgumentNullException.ThrowIfNull(handler);
        var ctx = BuildContext(req, schemaMode, boundAuditActor);

        JsonNode? detail;
        var body = req.Body ?? Array.Empty<byte>();
        var raw = Encoding.UTF8.GetString(body).Trim();
        if (string.IsNullOrEmpty(raw))
        {
            detail = new JsonObject();
        }
        else
        {
            try
            {
                detail = JsonNode.Parse(raw);
            }
            catch
            {
                return JsonError(400, "invalid CloudEvent JSON");
            }
        }

        var ceType = LambdaContext.HeaderCI(req.Headers, "ce-type");
        var ceSource = LambdaContext.HeaderCI(req.Headers, "ce-source");
        var ev = new JsonObject
        {
            ["version"] = "0",
            ["id"] = ctx.AwsRequestId,
            ["detail-type"] = string.IsNullOrEmpty(ceType) ? "Scheduled Event" : ceType,
            ["source"] = string.IsNullOrEmpty(ceSource) ? "aws.events" : ceSource,
            ["account"] = "000000000000",
            ["region"] = "us-east-1",
            ["detail"] = detail,
        };

        try
        {
            var res = InvokeWithActor(ctx, req, () => handler(ev, ctx));
            return new HttpShimResponse(
                200,
                new Dictionary<string, string> { ["content-type"] = "application/json" },
                Encoding.UTF8.GetBytes(res?.ToJsonString() ?? "{}"));
        }
        catch
        {
            return JsonError(500, "eventbridge handler failed");
        }
    }

    public static JsonObject FirestoreFieldsToDdb(JsonObject fields)
    {
        ArgumentNullException.ThrowIfNull(fields);
        var outObj = new JsonObject();
        foreach (var kv in fields)
        {
            if (kv.Value is not JsonObject v) continue;
            var conv = FirestoreValueToDdb(v);
            if (conv is not null)
            {
                outObj[kv.Key] = conv;
            }
        }
        return outObj;
    }

    private static JsonObject? FirestoreValueToDdb(JsonObject v)
    {
        if (v.TryGetPropertyValue("stringValue", out var sv) && sv is not null)
        {
            return new JsonObject { ["S"] = ExtractJsonScalarString(sv) };
        }
        if (v.TryGetPropertyValue("integerValue", out var iv) && iv is not null)
        {
            return new JsonObject { ["N"] = iv.ToString() };
        }
        if (v.TryGetPropertyValue("doubleValue", out var dv) && dv is not null)
        {
            if (dv is JsonValue jdv && jdv.TryGetValue<double>(out var dbl))
            {
                return new JsonObject { ["N"] = dbl.ToString(CultureInfo.InvariantCulture) };
            }
            return new JsonObject { ["N"] = dv.ToString() };
        }
        if (v.TryGetPropertyValue("booleanValue", out var bv) && bv is not null)
        {
            if (bv is JsonValue jbv && jbv.TryGetValue<bool>(out var b))
            {
                return new JsonObject { ["BOOL"] = b };
            }
            return null;
        }
        if (v.ContainsKey("nullValue"))
        {
            return new JsonObject { ["NULL"] = true };
        }
        if (v.TryGetPropertyValue("bytesValue", out var byv) && byv is not null)
        {
            return new JsonObject { ["B"] = ExtractJsonScalarString(byv) };
        }
        if (v.TryGetPropertyValue("timestampValue", out var tv) && tv is not null)
        {
            return new JsonObject { ["S"] = ExtractJsonScalarString(tv) };
        }
        if (v.TryGetPropertyValue("referenceValue", out var rv) && rv is not null)
        {
            return new JsonObject { ["S"] = ExtractJsonScalarString(rv) };
        }
        if (v.TryGetPropertyValue("arrayValue", out var av) && av is JsonObject arrObj)
        {
            var list = new JsonArray();
            if (arrObj["values"] is JsonArray vals)
            {
                foreach (var item in vals)
                {
                    if (item is JsonObject itemObj)
                    {
                        var conv = FirestoreValueToDdb(itemObj);
                        if (conv is not null)
                        {
                            list.Add(conv);
                        }
                    }
                }
            }
            return new JsonObject { ["L"] = list };
        }
        if (v.TryGetPropertyValue("mapValue", out var mv) && mv is JsonObject mvObj && mvObj["fields"] is JsonObject sub)
        {
            return new JsonObject { ["M"] = FirestoreFieldsToDdb(sub) };
        }
        return null;
    }

    private static LambdaContext BuildContext(NativeInvocation req, SchemaMode? schemaMode, AuditActor? boundAuditActor)
    {
        var resolved = schemaMode ?? SchemaModeExtensions.FromEnvironment();
        return new LambdaContext(
            req,
            schemaMode: resolved,
            boundAuditActor: boundAuditActor);
    }

    private static T InvokeWithActor<T>(LambdaContext ctx, NativeInvocation req, Func<T> fn)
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

    private static bool IsBinaryPayload(string contentType, byte[] body)
    {
        var ct = contentType.ToLowerInvariant().Trim();
        foreach (var prefix in BinaryCtPrefixes)
        {
            if (ct.StartsWith(prefix, StringComparison.Ordinal))
            {
                return true;
            }
        }
        if (body.Length == 0) return false;
        try
        {
            _ = StrictUtf8.GetString(body);
            return false;
        }
        catch (DecoderFallbackException)
        {
            return true;
        }
    }

    private static Dictionary<string, List<string>> ParseQueryString(string? rawQuery)
    {
        var result = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        if (string.IsNullOrWhiteSpace(rawQuery)) return result;
        foreach (var pair in rawQuery.Split('&', StringSplitOptions.RemoveEmptyEntries))
        {
            var idx = pair.IndexOf('=', StringComparison.Ordinal);
            var rawKey = idx >= 0 ? pair[..idx] : pair;
            var rawVal = idx >= 0 ? pair[(idx + 1)..] : string.Empty;
            var key = WebUtility.UrlDecode(rawKey);
            var val = WebUtility.UrlDecode(rawVal);
            if (string.IsNullOrEmpty(key)) continue;
            if (!result.TryGetValue(key, out var list))
            {
                list = new List<string>();
                result[key] = list;
            }
            list.Add(val);
        }
        return result;
    }

    private static HttpShimResponse ParseApiGwResponse(JsonNode? result)
    {
        if (result is JsonObject obj && obj.TryGetPropertyValue("statusCode", out var scNode) && scNode is not null)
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
            List<string>? cookies = null;
            if (obj.TryGetPropertyValue("cookies", out var cNode) && cNode is JsonArray cArr)
            {
                cookies = new List<string>(cArr.Count);
                foreach (var c in cArr)
                {
                    if (c is not null)
                    {
                        cookies.Add(c.GetValue<string>());
                    }
                }
            }
            var bodyStr = obj.TryGetPropertyValue("body", out var bNode) && bNode is not null
                ? (bNode is JsonValue jv && jv.TryGetValue<string>(out var s) ? s : bNode.ToJsonString())
                : string.Empty;
            var isRespB64 = obj.TryGetPropertyValue("isBase64Encoded", out var b64Node) && (b64Node?.GetValue<bool>() ?? false);
            var outBytes = isRespB64 ? Convert.FromBase64String(bodyStr) : Encoding.UTF8.GetBytes(bodyStr);
            return new HttpShimResponse(status, outHdrs, outBytes, cookies);
        }
        return new HttpShimResponse(
            200,
            new Dictionary<string, string> { ["content-type"] = "application/json" },
            Encoding.UTF8.GetBytes(result?.ToJsonString() ?? "{}"));
    }

    private static HttpShimResponse ApplyStrictHttpHeaders(HttpShimResponse resp, LambdaContext ctx)
    {
        if (ctx.SchemaMode != SchemaMode.StrictEnvelope)
        {
            return resp;
        }
        var hdrs = new Dictionary<string, string>(resp.Headers, StringComparer.OrdinalIgnoreCase);
        if (!hdrs.ContainsKey("x-amzn-requestid"))
        {
            hdrs["x-amzn-requestid"] = ctx.AwsRequestId;
        }
        if (!string.IsNullOrEmpty(ctx.XRayTraceId) && !hdrs.ContainsKey("x-amzn-trace-id"))
        {
            hdrs["x-amzn-trace-id"] = ctx.XRayTraceId;
        }
        return new HttpShimResponse(resp.StatusCode, hdrs, resp.Body, resp.Cookies);
    }

    private static string ExtractJsonScalarString(JsonNode? node)
    {
        if (node is not JsonValue jv)
        {
            return string.Empty;
        }
        if (jv.TryGetValue<string>(out var s))
        {
            return s;
        }
        if (jv.TryGetValue<long>(out var l))
        {
            return l.ToString(CultureInfo.InvariantCulture);
        }
        if (jv.TryGetValue<double>(out var d))
        {
            return d.ToString(CultureInfo.InvariantCulture);
        }
        if (jv.TryGetValue<bool>(out var b))
        {
            return b ? "true" : "false";
        }
        return jv.ToString();
    }

    private static long ExtractJsonLong(JsonNode? node)
    {
        if (node is not JsonValue jv)
        {
            return 0L;
        }
        if (jv.TryGetValue<long>(out var l))
        {
            return l;
        }
        if (jv.TryGetValue<int>(out var i))
        {
            return i;
        }
        if (jv.TryGetValue<double>(out var d))
        {
            return (long)d;
        }
        if (jv.TryGetValue<string>(out var s) &&
            long.TryParse(s, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed))
        {
            return parsed;
        }
        return 0L;
    }

    private static HttpShimResponse JsonError(int statusCode, string message) =>
        new(
            statusCode,
            new Dictionary<string, string> { ["content-type"] = "application/json" },
            Encoding.UTF8.GetBytes(new JsonObject { ["error"] = message }.ToJsonString()));
}
