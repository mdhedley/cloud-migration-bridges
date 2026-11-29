using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using GcpMigrationBridges.Core;
using GcpMigrationBridges.Serverless;
using GcpMigrationBridges.Serverless.AwsLambda;
using GcpMigrationBridges.Serverless.AzureFunctions;
using Xunit;

namespace GcpMigrationBridges.Serverless.Tests;

public class ServerlessTests
{
    [Fact]
    public void ClientExposesNativeAndPropagatesAuditActor()
    {
        var sentinel = new object();
        using var baseClient = new ServerlessShimClient<object>(new ServerlessShimOptions<object>
        {
            NativeClient = sentinel,
            SchemaMode = SchemaMode.StrictEnvelope,
        });
        Assert.Same(sentinel, baseClient.NativeClient);
        Assert.Equal(SchemaMode.StrictEnvelope, baseClient.SchemaMode);

        var actor = new AuditActor
        {
            Actor = "dotnet-fn@corp.com",
            OidcToken = "secret-jwt",
            AuthMode = AuthMode.FederatedPrincipal,
        };
        using var scoped = baseClient.ForAuditActor(actor);
        Assert.NotSame(baseClient, scoped);
        Assert.Same(sentinel, scoped.NativeClient);
        var hdrs = scoped.BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "lambda.Invoke" });
        Assert.Equal("dotnet-fn@corp.com", hdrs.PubSubAttributes[AuditSanitizer.AttrCeActorSubject]);

        baseClient.WithAuditActor(new AuditActor { Actor = "ambient@corp.com" }, () =>
        {
            var ambHdrs = baseClient.BuildAuditHeaders();
            Assert.Equal("ambient@corp.com", ambHdrs.PubSubAttributes[AuditSanitizer.AttrCeActorSubject]);
        });
    }

    [Fact]
    public void LambdaAndAzureAdaptersWorkEndToEnd()
    {
        var v2Resp = AwsLambdaAdapters.InvokeHttpV2(
            new NativeInvocation(
                Method: "POST",
                Path: "/bin",
                Headers: new Dictionary<string, string>
                {
                    ["Content-Type"] = "application/octet-stream",
                    ["Cookie"] = "s=1; t=2",
                    ["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                },
                Body: new byte[] { 0x00, 0x01, 0xff }),
            (ev, ctx) => new JsonObject
            {
                ["isB64"] = ev["isBase64Encoded"]!.GetValue<bool>(),
                ["cookiesCount"] = ev["cookies"]!.AsArray().Count,
                ["trace"] = ctx.XRayTraceId,
            });
        Assert.Equal(200, v2Resp.StatusCode);
        var parsedV2 = JsonNode.Parse(v2Resp.Body)!.AsObject();
        Assert.True(parsedV2["isB64"]!.GetValue<bool>());
        Assert.Equal(2, parsedV2["cookiesCount"]!.GetValue<int>());
        Assert.Contains("4bf92f35", parsedV2["trace"]!.GetValue<string>(), StringComparison.OrdinalIgnoreCase);

        var psBody = new JsonObject
        {
            ["message"] = new JsonObject
            {
                ["data"] = Convert.ToBase64String(Encoding.UTF8.GetBytes("order-1")),
                ["messageId"] = "m-1",
                ["orderingKey"] = "grp-1",
            },
        }.ToJsonString();
        var sqsResp = AwsLambdaAdapters.InvokeSqsPush(
            new NativeInvocation(Body: Encoding.UTF8.GetBytes(psBody)),
            (ev, _) => new JsonObject
            {
                ["batchItemFailures"] = new JsonArray
                {
                    new JsonObject { ["itemIdentifier"] = ev["Records"]![0]!["messageId"]!.GetValue<string>() },
                },
            });
        Assert.Equal(500, sqsResp.StatusCode);

        var capturedKey = "";
        var s3Resp = AwsLambdaAdapters.InvokeS3CloudEvent(
            new NativeInvocation(
                Headers: new Dictionary<string, string> { ["ce-type"] = "google.cloud.storage.object.v1.finalized" },
                Body: Encoding.UTF8.GetBytes("{\"bucket\":\"b\",\"name\":\"dir/a+b c/café.txt\"}")),
            (ev, _) =>
            {
                capturedKey = ev["Records"]![0]!["s3"]!["object"]!["key"]!.GetValue<string>();
                return new JsonObject();
            });
        Assert.Equal(200, s3Resp.StatusCode);
        Assert.Contains("%2B", capturedKey, StringComparison.OrdinalIgnoreCase);
        Assert.Equal("dir/a+b c/café.txt", WebUtility.UrlDecode(capturedKey));

        var ddb = AwsLambdaAdapters.FirestoreFieldsToDdb(
            JsonNode.Parse("{\"status\":{\"stringValue\":\"PAID\"}}")!.AsObject());
        Assert.Equal("PAID", ddb["status"]!["S"]!.GetValue<string>());

        var whResp = AzureFunctionsAdapters.HandleEventGridWebhook(new NativeInvocation(
            Method: "POST",
            Path: "/_shim/azure/webhook",
            Headers: new Dictionary<string, string> { ["aeg-event-type"] = "SubscriptionValidation" },
            Body: Encoding.UTF8.GetBytes("[{\"eventType\":\"Microsoft.EventGrid.SubscriptionValidationEvent\",\"data\":{\"validationCode\":\"val-net\"}}]")));
        Assert.Equal(200, whResp.StatusCode);
        Assert.Contains("val-net", Encoding.UTF8.GetString(whResp.Body), StringComparison.Ordinal);
    }

    [Fact]
    public void ParityAdaptersV2FidelityIdempotentDisposeStrictEnvelopeAndActorPropagation()
    {
        // 1. Idempotent Dispose() & clone non-disposal
        var disposeCount = 0;
        var baseClient = new ServerlessShimClient<object>(new ServerlessShimOptions<object>
        {
            NativeClient = new object(),
            OnDispose = () => Interlocked.Increment(ref disposeCount),
        });
        var clone = baseClient.ForAuditActor(new AuditActor { Actor = "clone@corp.com" });
        clone.Dispose();
        Assert.Equal(0, disposeCount);
        baseClient.Dispose();
        baseClient.Dispose();
        Assert.Equal(1, disposeCount);

        // 2. APIGW v2 queryStringParameters, invalid UTF-8 binary detection, and Cookies
        var v2Bin = AwsLambdaAdapters.InvokeHttpV2(
            new NativeInvocation(
                Method: "POST",
                Path: "/bin",
                QueryString: "a=1&a=2&b=hello%20world",
                Headers: new Dictionary<string, string> { ["Content-Type"] = "text/plain" },
                Body: new byte[] { 0x00, 0xff, 0xfe }),
            (ev, _) => new JsonObject
            {
                ["statusCode"] = 201,
                ["cookies"] = new JsonArray { "sid=net; Path=/" },
                ["body"] = new JsonObject
                {
                    ["isB64"] = ev["isBase64Encoded"]!.GetValue<bool>(),
                    ["a"] = ev["queryStringParameters"]!["a"]!.GetValue<string>(),
                    ["b"] = ev["queryStringParameters"]!["b"]!.GetValue<string>(),
                },
            });
        Assert.Equal(201, v2Bin.StatusCode);
        Assert.NotNull(v2Bin.Cookies);
        Assert.Equal(new[] { "sid=net; Path=/" }, v2Bin.Cookies);
        var v2Doc = JsonNode.Parse(v2Bin.Body)!.AsObject();
        Assert.True(v2Doc["isB64"]!.GetValue<bool>());
        Assert.Equal("1,2", v2Doc["a"]!.GetValue<string>());
        Assert.Equal("hello world", v2Doc["b"]!.GetValue<string>());

        // 3. InvokeS3CloudEvent malformed JSON -> 400 vs handler throw -> 500
        Assert.Equal(
            400,
            AwsLambdaAdapters.InvokeS3CloudEvent(
                new NativeInvocation(Body: Encoding.UTF8.GetBytes("{bad")),
                (_, _) => new JsonObject()).StatusCode);
        Assert.Equal(
            500,
            AwsLambdaAdapters.InvokeS3CloudEvent(
                new NativeInvocation(Body: Encoding.UTF8.GetBytes("{\"bucket\":\"b\",\"name\":\"k\"}")),
                (_, _) => throw new InvalidOperationException("boom")).StatusCode);

        // 4. Complete FirestoreFieldsToDdb types
        var allFields = JsonNode.Parse("""
            {
              "s": {"stringValue": "ok"},
              "i": {"integerValue": "42"},
              "d": {"doubleValue": 3.14},
              "b": {"booleanValue": true},
              "n": {"nullValue": null},
              "by": {"bytesValue": "AQID"},
              "ts": {"timestampValue": "2026-01-01T00:00:00Z"},
              "ref": {"referenceValue": "projects/p/databases/(default)/documents/a/1"},
              "arr": {"arrayValue": {"values": [{"stringValue": "x"}, {"integerValue": "7"}]}},
              "mp": {"mapValue": {"fields": {"k": {"stringValue": "v"}}}}
            }
            """)!.AsObject();
        var ddbAll = AwsLambdaAdapters.FirestoreFieldsToDdb(allFields);
        Assert.Equal("ok", ddbAll["s"]!["S"]!.GetValue<string>());
        Assert.Equal("42", ddbAll["i"]!["N"]!.GetValue<string>());
        Assert.Equal("3.14", ddbAll["d"]!["N"]!.GetValue<string>());
        Assert.True(ddbAll["b"]!["BOOL"]!.GetValue<bool>());
        Assert.True(ddbAll["n"]!["NULL"]!.GetValue<bool>());
        Assert.Equal("AQID", ddbAll["by"]!["B"]!.GetValue<string>());
        Assert.Equal("2026-01-01T00:00:00Z", ddbAll["ts"]!["S"]!.GetValue<string>());
        Assert.EndsWith("/a/1", ddbAll["ref"]!["S"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal("x", ddbAll["arr"]!["L"]![0]!["S"]!.GetValue<string>());
        Assert.Equal("v", ddbAll["mp"]!["M"]!["k"]!["S"]!.GetValue<string>());

        // 5. Parity adapters: InvokeHttpV1, InvokeDynamoDbStream, InvokeEventBridge, Azure InvokeHttp & InvokeCosmosTrigger
        var v1 = AwsLambdaAdapters.InvokeHttpV1(
            new NativeInvocation("GET", "/v1", "x=9", new Dictionary<string, string> { ["ce-actorsubject"] = "v1@corp.com" }),
            (ev, ctx) => new JsonObject
            {
                ["method"] = ev["httpMethod"]!.GetValue<string>(),
                ["x"] = ev["queryStringParameters"]!["x"]!.GetValue<string>(),
                ["actor"] = ctx.EffectiveAuditActor?.Actor ?? string.Empty,
            });
        Assert.Equal(200, v1.StatusCode);
        var v1Doc = JsonNode.Parse(v1.Body)!.AsObject();
        Assert.Equal("GET", v1Doc["method"]!.GetValue<string>());
        Assert.Equal("9", v1Doc["x"]!.GetValue<string>());
        Assert.Equal("v1@corp.com", v1Doc["actor"]!.GetValue<string>());

        var ddbResp = AwsLambdaAdapters.InvokeDynamoDbStream(
            new NativeInvocation(
                Headers: new Dictionary<string, string> { ["ce-actorsubject"] = "ddb@corp.com" },
                Body: Encoding.UTF8.GetBytes("{\"value\":{\"fields\":{\"status\":{\"stringValue\":\"PAID\"}}}}")),
            (ev, ctx) => new JsonObject
            {
                ["s"] = ev["Records"]![0]!["dynamodb"]!["NewImage"]!["status"]!["S"]!.GetValue<string>(),
                ["actor"] = ctx.EffectiveAuditActor?.Actor ?? string.Empty,
            });
        Assert.Equal(200, ddbResp.StatusCode);
        Assert.Equal("PAID", JsonNode.Parse(ddbResp.Body)!["s"]!.GetValue<string>());
        Assert.Equal("ddb@corp.com", JsonNode.Parse(ddbResp.Body)!["actor"]!.GetValue<string>());
        Assert.Equal(
            400,
            AwsLambdaAdapters.InvokeDynamoDbStream(
                new NativeInvocation(Body: Encoding.UTF8.GetBytes("{bad")),
                (_, _) => new JsonObject()).StatusCode);

        var ebResp = AwsLambdaAdapters.InvokeEventBridge(
            new NativeInvocation(
                Headers: new Dictionary<string, string> { ["ce-type"] = "order.created", ["ce-actorsubject"] = "eb@corp.com" },
                Body: Encoding.UTF8.GetBytes("{\"id\":7}")),
            (ev, ctx) => new JsonObject
            {
                ["dt"] = ev["detail-type"]!.GetValue<string>(),
                ["id"] = ev["detail"]!["id"]!.GetValue<int>(),
                ["actor"] = ctx.EffectiveAuditActor?.Actor ?? string.Empty,
            });
        Assert.Equal(200, ebResp.StatusCode);
        Assert.Equal("order.created", JsonNode.Parse(ebResp.Body)!["dt"]!.GetValue<string>());
        Assert.Equal(7, JsonNode.Parse(ebResp.Body)!["id"]!.GetValue<int>());
        Assert.Equal("eb@corp.com", JsonNode.Parse(ebResp.Body)!["actor"]!.GetValue<string>());

        var azHttp = AzureFunctionsAdapters.InvokeHttp(
            new NativeInvocation("GET", "/api/orders", "", new Dictionary<string, string> { ["ce-actorsubject"] = "az@corp.com" }),
            (_, ctx) => new JsonObject
            {
                ["statusCode"] = 202,
                ["body"] = ctx.EffectiveAuditActor?.Actor ?? string.Empty,
            },
            SchemaMode.StrictEnvelope);
        Assert.Equal(202, azHttp.StatusCode);
        Assert.Equal("az@corp.com", Encoding.UTF8.GetString(azHttp.Body));
        Assert.True(azHttp.Headers.ContainsKey("x-ms-invocation-id"));

        var azCosmos = AzureFunctionsAdapters.InvokeCosmosTrigger(
            new NativeInvocation(
                Headers: new Dictionary<string, string> { ["ce-actorsubject"] = "cos@corp.com" },
                Body: Encoding.UTF8.GetBytes("[{\"id\":\"1\"},{\"id\":\"2\"}]")),
            (docs, ctx) => new JsonObject
            {
                ["count"] = docs.Count,
                ["actor"] = ctx.EffectiveAuditActor?.Actor ?? string.Empty,
            });
        Assert.Equal(200, azCosmos.StatusCode);
        Assert.Equal(2, JsonNode.Parse(azCosmos.Body)!["count"]!.GetValue<int>());
        Assert.Equal("cos@corp.com", JsonNode.Parse(azCosmos.Body)!["actor"]!.GetValue<string>());
        Assert.Equal(
            400,
            AzureFunctionsAdapters.InvokeCosmosTrigger(
                new NativeInvocation(Body: Encoding.UTF8.GetBytes("{bad")),
                (_, _) => new JsonObject()).StatusCode);

        // 6. STRICT_ENVELOPE vs BILINGUAL_NATIVE (HTTP v2, SQS, S3)
        var v2Strict = AwsLambdaAdapters.InvokeHttpV2(
            new NativeInvocation(
                Method: "GET",
                Headers: new Dictionary<string, string> { ["traceparent"] = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" }),
            (_, _) => new JsonObject { ["ok"] = true },
            SchemaMode.StrictEnvelope);
        Assert.True(v2Strict.Headers.ContainsKey("x-amzn-requestid"));
        Assert.True(v2Strict.Headers.ContainsKey("x-amzn-trace-id"));
        Assert.Equal(
            413,
            AwsLambdaAdapters.InvokeHttpV2(
                new NativeInvocation(Body: new byte[6 * 1024 * 1024 + 1]),
                (_, _) => new JsonObject(),
                SchemaMode.StrictEnvelope).StatusCode);

        var snsWrapped = Convert.ToBase64String(Encoding.UTF8.GetBytes("{\"Type\":\"Notification\",\"Message\":\"unwrapped\"}"));
        var psSns = Encoding.UTF8.GetBytes($"{{\"message\":{{\"data\":\"{snsWrapped}\"}}}}");
        var sqsBi = AwsLambdaAdapters.InvokeSqsPush(
            new NativeInvocation(Body: psSns),
            (ev, _) => new JsonObject { ["body"] = ev["Records"]![0]!["body"]!.GetValue<string>() },
            SchemaMode.BilingualNative);
        var sqsSt = AwsLambdaAdapters.InvokeSqsPush(
            new NativeInvocation(Body: psSns),
            (ev, _) => new JsonObject
            {
                ["body"] = ev["Records"]![0]!["body"]!.GetValue<string>(),
                ["mode"] = ev["Records"]![0]!["attributes"]!["MessageEnvelopeMode"]!.GetValue<string>(),
            },
            SchemaMode.StrictEnvelope);
        Assert.Equal("unwrapped", JsonNode.Parse(sqsBi.Body)!["body"]!.GetValue<string>());
        Assert.Contains("Notification", JsonNode.Parse(sqsSt.Body)!["body"]!.GetValue<string>(), StringComparison.Ordinal);
        Assert.Equal("STRICT_ENVELOPE", JsonNode.Parse(sqsSt.Body)!["mode"]!.GetValue<string>());

        var s3TestEv = AwsLambdaAdapters.InvokeS3CloudEvent(
            new NativeInvocation(Body: Encoding.UTF8.GetBytes("{\"Event\":\"s3:TestEvent\"}")),
            (_, _) => new JsonObject(),
            SchemaMode.StrictEnvelope);
        Assert.Equal(200, s3TestEv.StatusCode);
        Assert.Contains("s3:TestEvent", Encoding.UTF8.GetString(s3TestEv.Body), StringComparison.Ordinal);
    }

    [Fact]
    public void S3NumericGenerationAndSizeInvalidSqsBase64AndNullJsonGuards()
    {
        // 1. InvokeS3CloudEvent handles numeric generation and populates s3.object.size
        long capturedSize = -1;
        var capturedVersion = string.Empty;
        var capturedBucket = string.Empty;
        var s3NumResp = AwsLambdaAdapters.InvokeS3CloudEvent(
            new NativeInvocation(
                Body: Encoding.UTF8.GetBytes("{\"bucket\":\"b\",\"name\":\"dir/a+b c/café.txt\",\"size\":12,\"generation\":999}")),
            (ev, _) =>
            {
                var s3 = ev["Records"]![0]!["s3"]!;
                capturedBucket = s3["bucket"]!["name"]!.GetValue<string>();
                capturedSize = s3["object"]!["size"]!.GetValue<long>();
                capturedVersion = s3["object"]!["versionId"]!.GetValue<string>();
                return new JsonObject { ["ok"] = true };
            });
        Assert.Equal(200, s3NumResp.StatusCode);
        Assert.Equal("b", capturedBucket);
        Assert.Equal(12L, capturedSize);
        Assert.Equal("999", capturedVersion);

        // String size & default 0L size
        long capturedStrSize = -1;
        var s3StrResp = AwsLambdaAdapters.InvokeS3CloudEvent(
            new NativeInvocation(Body: Encoding.UTF8.GetBytes("{\"bucket\":\"b\",\"name\":\"k\",\"size\":\"42\",\"generation\":\"1700\"}")),
            (ev, _) =>
            {
                capturedStrSize = ev["Records"]![0]!["s3"]!["object"]!["size"]!.GetValue<long>();
                return new JsonObject();
            });
        Assert.Equal(200, s3StrResp.StatusCode);
        Assert.Equal(42L, capturedStrSize);

        // 2. InvokeSqsPush returns 400 on invalid base64 message.data
        var sqsBadB64 = AwsLambdaAdapters.InvokeSqsPush(
            new NativeInvocation(Body: Encoding.UTF8.GetBytes("{\"message\":{\"data\":\"!!!not-base64!!!\"}}")),
            (_, _) => new JsonObject());
        Assert.Equal(400, sqsBadB64.StatusCode);

        // 3. Azure HandleEventGridWebhook and InvokeCosmosTrigger reject "null" and scalar JSON with 400
        foreach (var badJson in new[] { "null", "123", "\"scalar\"" })
        {
            var body = Encoding.UTF8.GetBytes(badJson);
            Assert.Equal(400, AzureFunctionsAdapters.HandleEventGridWebhook(new NativeInvocation(Method: "POST", Body: body)).StatusCode);
            Assert.Equal(400, AzureFunctionsAdapters.HandleEventGridWebhook(new NativeInvocation(Method: "POST", Body: body), (_, _) => new JsonObject()).StatusCode);
            Assert.Equal(400, AzureFunctionsAdapters.InvokeCosmosTrigger(new NativeInvocation(Body: body), (_, _) => new JsonObject()).StatusCode);
        }
    }

    [Fact]
    public void MalformedNestedFieldsReturn400AndEventBridgeAcceptsArbitraryJson()
    {
        // 1. InvokeSqsPush rejects non-int deliveryAttempt, non-object attributes, non-string data, invalid UTF-8 base64
        foreach (var badSqs in new[]
        {
            "{\"message\":\"bad\"}",
            "{\"message\":[]}",
            "{\"message\":{\"data\":\"\" ,\"attributes\":\"bad\"}}",
            "{\"message\":{\"data\":1234}}",
            "{\"message\":{\"data\":\"//4=\"}}",
            "{\"message\":{\"data\":\"\"},\"deliveryAttempt\":\"3\"}",
        })
        {
            Assert.Equal(
                400,
                AwsLambdaAdapters.InvokeSqsPush(
                    new NativeInvocation(Body: Encoding.UTF8.GetBytes(badSqs)),
                    (_, _) => new JsonObject()).StatusCode);
        }

        // Valid integer deliveryAttempt works cleanly
        var okAttempt = AwsLambdaAdapters.InvokeSqsPush(
            new NativeInvocation(Body: Encoding.UTF8.GetBytes("{\"message\":{\"data\":\"\"},\"deliveryAttempt\":3}")),
            (ev, _) => new JsonObject { ["cnt"] = ev["Records"]![0]!["attributes"]!["ApproximateReceiveCount"]!.GetValue<string>() });
        Assert.Equal(200, okAttempt.StatusCode);
        Assert.Equal("3", JsonNode.Parse(okAttempt.Body)!["cnt"]!.GetValue<string>());

        // 2. InvokeDynamoDbStream rejects non-object value / oldValue / fields without throwing InvalidOperationException
        foreach (var badDdb in new[]
        {
            "{\"value\":\"bad\"}",
            "{\"oldValue\":123}",
            "{\"value\":{\"fields\":\"bad\"}}",
            "{\"oldValue\":{\"fields\":[]}}",
        })
        {
            Assert.Equal(
                400,
                AwsLambdaAdapters.InvokeDynamoDbStream(
                    new NativeInvocation(Body: Encoding.UTF8.GetBytes(badDdb)),
                    (_, _) => new JsonObject()).StatusCode);
        }

        // 3. InvokeEventBridge parity: arbitrary valid JSON -> 200; invalid syntax -> 400
        foreach (var validEb in new[] { "", "null", "123", "\"scalar\"", "true", "[1,2]", "{\"a\":1}" })
        {
            var resp = AwsLambdaAdapters.InvokeEventBridge(
                new NativeInvocation(Body: Encoding.UTF8.GetBytes(validEb)),
                (ev, _) => new JsonObject { ["detail"] = ev["detail"]?.DeepClone() });
            Assert.Equal(200, resp.StatusCode);
        }
        Assert.Equal(
            400,
            AwsLambdaAdapters.InvokeEventBridge(
                new NativeInvocation(Body: Encoding.UTF8.GetBytes("{bad")),
                (_, _) => new JsonObject()).StatusCode);

        // 4. InvokeCosmosTrigger rejects non-array Documents
        Assert.Equal(
            400,
            AzureFunctionsAdapters.InvokeCosmosTrigger(
                new NativeInvocation(Body: Encoding.UTF8.GetBytes("{\"Documents\":123}")),
                (_, _) => new JsonObject()).StatusCode);

        // 5. HandleEventGridWebhook rejects non-object elements, non-string eventType/validationCode, non-object data
        foreach (var badEg in new[]
        {
            "[123]",
            "[{\"eventType\":123}]",
            "[{\"eventType\":\"Microsoft.EventGrid.SubscriptionValidationEvent\",\"data\":\"bad\"}]",
            "[{\"eventType\":\"Microsoft.EventGrid.SubscriptionValidationEvent\",\"data\":{\"validationCode\":123}}]",
        })
        {
            var body = Encoding.UTF8.GetBytes(badEg);
            Assert.Equal(400, AzureFunctionsAdapters.HandleEventGridWebhook(new NativeInvocation(Method: "POST", Body: body)).StatusCode);
            Assert.Equal(400, AzureFunctionsAdapters.HandleEventGridWebhook(new NativeInvocation(Method: "POST", Body: body), (_, _) => new JsonObject()).StatusCode);
        }
    }
}
