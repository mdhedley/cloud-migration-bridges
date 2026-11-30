using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Amazon.Lambda.APIGatewayEvents;
using Amazon.Lambda.CloudWatchEvents;
using Amazon.Lambda.DynamoDBEvents;
using Amazon.Lambda.S3Events;
using Amazon.Lambda.SNSEvents;
using Amazon.Lambda.SQSEvents;
using Amazon.Lambda.Serialization.SystemTextJson;
using Azure.Messaging.ServiceBus;
using Microsoft.Azure.Functions.Worker;

namespace AslEventsDotnet;

internal static class Program
{
    private static readonly DefaultLambdaJsonSerializer LambdaSerializer = new();

    private static T DeserializeLambda<T>(JsonElement payload)
    {
        var bytes = Encoding.UTF8.GetBytes(payload.GetRawText());
        using var ms = new MemoryStream(bytes);
        return LambdaSerializer.Deserialize<T>(ms);
    }

    private static void Require(bool condition, string message)
    {
        if (!condition)
        {
            throw new InvalidOperationException(message);
        }
    }

    private static void ValidateCase(string id, string eventType, JsonElement payload)
    {
        switch (eventType)
        {
            case "apigw_v1":
            {
                var ev = DeserializeLambda<APIGatewayProxyRequest>(payload);
                Require(!string.IsNullOrEmpty(ev.HttpMethod), $"{id}: missing HttpMethod");
                Require(!string.IsNullOrEmpty(ev.Path), $"{id}: missing Path");
                Require(ev.RequestContext != null, $"{id}: missing RequestContext");
                break;
            }
            case "apigw_v2":
            {
                var ev = DeserializeLambda<APIGatewayHttpApiV2ProxyRequest>(payload);
                Require(ev.Version == "2.0", $"{id}: unexpected Version '{ev.Version}'");
                Require(!string.IsNullOrEmpty(ev.RawPath), $"{id}: missing RawPath");
                Require(ev.RequestContext?.Http != null && !string.IsNullOrEmpty(ev.RequestContext.Http.Method),
                    $"{id}: missing RequestContext.Http.Method");
                break;
            }
            case "sqs":
            {
                var ev = DeserializeLambda<SQSEvent>(payload);
                Require(ev.Records != null && ev.Records.Count > 0, $"{id}: empty SQSEvent.Records");
                Require(!string.IsNullOrEmpty(ev.Records![0].MessageId), $"{id}: missing MessageId");
                Require(ev.Records[0].Body != null, $"{id}: missing Body");
                break;
            }
            case "sns":
            {
                var ev = DeserializeLambda<SNSEvent>(payload);
                Require(ev.Records != null && ev.Records.Count > 0, $"{id}: empty SNSEvent.Records");
                Require(!string.IsNullOrEmpty(ev.Records![0].Sns?.MessageId), $"{id}: missing Sns.MessageId");
                Require(ev.Records[0].Sns?.Message != null, $"{id}: missing Sns.Message");
                break;
            }
            case "s3":
            {
                var ev = DeserializeLambda<S3Event>(payload);
                Require(ev.Records != null && ev.Records.Count > 0, $"{id}: empty S3Event.Records");
                Require(!string.IsNullOrEmpty(ev.Records![0].S3?.Bucket?.Name), $"{id}: missing Bucket.Name");
                Require(!string.IsNullOrEmpty(ev.Records[0].S3?.Object?.Key), $"{id}: missing Object.Key");
                break;
            }
            case "dynamodb":
            {
                var ev = DeserializeLambda<DynamoDBEvent>(payload);
                Require(ev.Records != null && ev.Records.Count > 0, $"{id}: empty DynamoDBEvent.Records");
                Require(ev.Records![0].EventSource == "aws:dynamodb", $"{id}: unexpected EventSource '{ev.Records[0].EventSource}'");
                Require(ev.Records[0].Dynamodb != null, $"{id}: missing Dynamodb record");
                break;
            }
            case "eventbridge":
            {
                var ev = DeserializeLambda<CloudWatchEvent<JsonElement>>(payload);
                Require(!string.IsNullOrEmpty(ev.DetailType), $"{id}: missing DetailType");
                Require(!string.IsNullOrEmpty(ev.Source), $"{id}: missing Source");
                Require(ev.Detail.ValueKind != JsonValueKind.Undefined, $"{id}: missing Detail");
                break;
            }
            case "sqs_batch_response":
            {
                var resp = DeserializeLambda<SQSBatchResponse>(payload);
                var expectedCount = payload.GetProperty("batchItemFailures").GetArrayLength();
                var actualCount = resp.BatchItemFailures?.Count ?? 0;
                Require(actualCount == expectedCount, $"{id}: BatchItemFailures count={actualCount}, want {expectedCount}");
                break;
            }
            case "azure_timer":
            {
                var timer = JsonSerializer.Deserialize<TimerInfo>(payload.GetRawText());
                Require(timer != null, $"{id}: failed to deserialize TimerInfo");
                Require(timer!.ScheduleStatus != null, $"{id}: missing ScheduleStatus");
                Require(timer.ScheduleStatus!.Last != default, $"{id}: missing ScheduleStatus.Last");
                Require(timer.ScheduleStatus.Next != default, $"{id}: missing ScheduleStatus.Next");
                break;
            }
            case "azure_blob":
            {
                Require(!string.IsNullOrEmpty(payload.GetProperty("blobTrigger").GetString()), $"{id}: missing blobTrigger");
                Require(!string.IsNullOrEmpty(payload.GetProperty("name").GetString()), $"{id}: missing name");
                Require(payload.GetProperty("properties").GetProperty("contentLength").GetInt64() >= 0, $"{id}: invalid contentLength");
                break;
            }
            case "azure_servicebus":
            {
                var msgId = payload.GetProperty("messageId").GetString() ?? "";
                var bodyB64 = payload.GetProperty("bodyBase64").GetString() ?? "";
                var bodyText = payload.GetProperty("body").GetString() ?? "";
                var bodyBytes = !string.IsNullOrEmpty(bodyB64)
                    ? Convert.FromBase64String(bodyB64)
                    : Encoding.UTF8.GetBytes(bodyText);
                var contentType = payload.GetProperty("contentType").GetString();
                var sessionId = payload.TryGetProperty("sessionId", out var sidProp) ? sidProp.GetString() : null;
                var deliveryCount = payload.TryGetProperty("deliveryCount", out var dcProp) ? dcProp.GetInt32() : 1;
                var enqueued = payload.TryGetProperty("enqueuedTime", out var eqProp) && eqProp.ValueKind == JsonValueKind.String
                    ? DateTimeOffset.Parse(eqProp.GetString()!)
                    : DateTimeOffset.UtcNow;
                var seq = payload.TryGetProperty("sequenceNumber", out var seqProp) ? seqProp.GetInt64() : 1L;
                var lockToken = payload.TryGetProperty("lockToken", out var ltProp) && Guid.TryParse(ltProp.GetString(), out var g)
                    ? g
                    : Guid.NewGuid();
                var appProps = new Dictionary<string, object>();
                if (payload.TryGetProperty("applicationProperties", out var apProp) && apProp.ValueKind == JsonValueKind.Object)
                {
                    foreach (var prop in apProp.EnumerateObject())
                    {
                        appProps[prop.Name] = prop.Value.ToString();
                    }
                }
                ServiceBusReceivedMessage msg = ServiceBusModelFactory.ServiceBusReceivedMessage(
                    body: new BinaryData(bodyBytes),
                    messageId: msgId,
                    contentType: contentType,
                    sessionId: sessionId,
                    deliveryCount: deliveryCount,
                    enqueuedTime: enqueued,
                    sequenceNumber: seq,
                    lockTokenGuid: lockToken,
                    properties: appProps);
                Require(!string.IsNullOrEmpty(msg.MessageId), $"{id}: empty ServiceBusReceivedMessage.MessageId");
                Require(msg.Body.ToMemory().Length > 0, $"{id}: empty ServiceBusReceivedMessage.Body");
                break;
            }
            case "azure_http":
            {
                Require(payload.GetProperty("runtime").GetString() == "azure-functions", $"{id}: unexpected runtime");
                Require(!string.IsNullOrEmpty(payload.GetProperty("method").GetString()), $"{id}: missing method");
                break;
            }
            case "azure_cosmos":
            {
                Require(payload.ValueKind == JsonValueKind.Array && payload.GetArrayLength() > 0, $"{id}: expected non-empty cosmos array");
                break;
            }
            case "azure_eventgrid":
            {
                Require(payload.ValueKind == JsonValueKind.Array && payload.GetArrayLength() > 0, $"{id}: expected non-empty eventgrid array");
                Require(!string.IsNullOrEmpty(payload[0].GetProperty("eventType").GetString()), $"{id}: missing eventType");
                break;
            }
            default:
                throw new InvalidOperationException($"{id}: unsupported eventType '{eventType}'");
        }
    }

    public static int Main(string[] args)
    {
        string? batchFile = Environment.GetEnvironmentVariable("ASL_EVENTS_BATCH_FILE");
        string? evType = Environment.GetEnvironmentVariable("ASL_EVENT_TYPE");
        string? evFile = Environment.GetEnvironmentVariable("ASL_EVENT_FILE");

        for (int i = 0; i < args.Length; i++)
        {
            if (args[i] == "--batch" && i + 1 < args.Length) batchFile = args[++i];
            else if (args[i] == "--event-type" && i + 1 < args.Length) evType = args[++i];
            else if (args[i] == "--file" && i + 1 < args.Length) evFile = args[++i];
        }

        int validated = 0;
        if (!string.IsNullOrWhiteSpace(batchFile))
        {
            using var doc = JsonDocument.Parse(File.ReadAllText(batchFile));
            var cases = doc.RootElement.GetProperty("cases");
            foreach (var c in cases.EnumerateArray())
            {
                ValidateCase(
                    c.GetProperty("id").GetString() ?? "case",
                    c.GetProperty("eventType").GetString() ?? "",
                    c.GetProperty("payload"));
                validated++;
            }
        }
        else if (!string.IsNullOrWhiteSpace(evType))
        {
            string raw = (string.IsNullOrWhiteSpace(evFile) || evFile == "-")
                ? Console.In.ReadToEnd()
                : File.ReadAllText(evFile);
            using var doc = JsonDocument.Parse(raw);
            ValidateCase($"single-{evType}", evType, doc.RootElement);
            validated = 1;
        }
        else
        {
            var eventsDir = Path.GetFullPath(Path.Combine(AppContext.BaseDirectory, "..", "..", "..", "..", "events"));
            if (!Directory.Exists(eventsDir))
            {
                eventsDir = Path.GetFullPath(Path.Combine(Directory.GetCurrentDirectory(), "..", "events"));
            }
            var files = Directory.GetFiles(eventsDir, "*.json").OrderBy(f => f).ToArray();
            Require(files.Length >= 8, $"Expected at least 8 event fixtures in {eventsDir}, found {files.Length}");
            foreach (var f in files)
            {
                using var doc = JsonDocument.Parse(File.ReadAllText(f));
                if (doc.RootElement.TryGetProperty("upstreamCases", out var up))
                {
                    foreach (var c in up.EnumerateArray())
                    {
                        ValidateCase($"{Path.GetFileName(f)}/{c.GetProperty("id").GetString()}",
                            c.GetProperty("eventType").GetString() ?? "",
                            c.GetProperty("payload"));
                        validated++;
                    }
                }
                if (doc.RootElement.TryGetProperty("batchItemFailureCases", out var bif))
                {
                    foreach (var c in bif.EnumerateArray())
                    {
                        ValidateCase($"{Path.GetFileName(f)}/{c.GetProperty("id").GetString()}",
                            c.GetProperty("eventType").GetString() ?? "",
                            c.GetProperty("payload"));
                        validated++;
                    }
                }
            }
        }

        Require(validated > 0, "Expected at least one event case");
        Console.WriteLine($"dotnet Amazon.Lambda.* & Azure.Functions.Worker validated {validated} event cases.");
        return 0;
    }
}
