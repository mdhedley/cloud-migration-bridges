using System.Text.Json;
using CloudMigrationBridges.Aws.SqsSns;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Xunit;

namespace CloudMigrationBridges.Aws.SqsSns.Tests;

public sealed class GoldenVectorTests
{
    private sealed class FakePubSubTransport : IPubSubTransport
    {
        public List<Dictionary<string, string>> PublishedAttrs { get; } = [];
        public Queue<ReceivedMessage> PullQueue { get; } = new();

        public Task<string> PublishAsync(
            string topicPath,
            ByteString data,
            IReadOnlyDictionary<string, string> attributes,
            string? orderingKey,
            CallSettings callSettings,
            CancellationToken ct)
        {
            PublishedAttrs.Add(new Dictionary<string, string>(attributes, StringComparer.Ordinal));
            return Task.FromResult("dn-1");
        }

        public Task<IReadOnlyList<ReceivedMessage>> PullAsync(
            string subscriptionPath,
            int maxMessages,
            CallSettings callSettings,
            CancellationToken ct)
        {
            var outList = new List<ReceivedMessage>();
            while (outList.Count < maxMessages && PullQueue.TryDequeue(out var rm))
            {
                outList.Add(rm);
            }
            return Task.FromResult<IReadOnlyList<ReceivedMessage>>(outList);
        }

        public Task AcknowledgeAsync(string subscriptionPath, IEnumerable<string> ackIds, CallSettings callSettings, CancellationToken ct) =>
            Task.CompletedTask;

        public Task ModifyAckDeadlineAsync(
            string subscriptionPath, IEnumerable<string> ackIds, int ackDeadlineSeconds, CallSettings callSettings, CancellationToken ct) =>
            Task.CompletedTask;
    }

    private static JsonDocument LoadVectors()
    {
        var cur = new DirectoryInfo(AppContext.BaseDirectory);
        for (int i = 0; i < 10 && cur is not null; i++, cur = cur.Parent)
        {
            var candidate = Path.Combine(cur.FullName, "conformance", "vectors", "tier-a", "aws-sqs-sns.golden.json");
            if (File.Exists(candidate))
            {
                return JsonDocument.Parse(File.ReadAllText(candidate));
            }
        }
        throw new FileNotFoundException("aws-sqs-sns.golden.json not found");
    }

    private static Dictionary<string, SqsMessageAttributeValue> ToSdkAttrs(JsonElement attrsEl)
    {
        var outMap = new Dictionary<string, SqsMessageAttributeValue>(StringComparer.Ordinal);
        foreach (var prop in attrsEl.EnumerateObject())
        {
            string dt = prop.Value.GetProperty("DataType").GetString()!;
            if (prop.Value.TryGetProperty("StringValue", out var sv))
            {
                outMap[prop.Name] = new SqsMessageAttributeValue(dt, sv.GetString(), null);
            }
            else if (prop.Value.TryGetProperty("BinaryValueBase64", out var bv))
            {
                outMap[prop.Name] = new SqsMessageAttributeValue(dt, null, Convert.FromBase64String(bv.GetString()!));
            }
            else
            {
                outMap[prop.Name] = new SqsMessageAttributeValue(dt, "", null);
            }
        }
        return outMap;
    }

    [Fact]
    public async Task TierAGoldenVectors()
    {
        using var doc = LoadVectors();
        var root = doc.RootElement;
        Assert.Equal("tier-a.vectors.v1", root.GetProperty("schemaVersion").GetString());
        Assert.Equal("aws-sqs-sns", root.GetProperty("bridgeId").GetString());

        foreach (var c in root.GetProperty("bodyMd5").EnumerateArray())
        {
            Assert.Equal(
                c.GetProperty("expected").GetString()!,
                SqsMd5.Md5OfMessageBody(c.GetProperty("body").GetString()!));
        }

        foreach (var c in root.GetProperty("messageAttributesMd5").EnumerateArray())
        {
            var attrs = ToSdkAttrs(c.GetProperty("attributes"));
            Assert.Equal(
                c.GetProperty("expected").GetString()!,
                SqsMd5.Md5OfMessageAttributes(attrs));
        }

        var bp = root.GetProperty("bilingualPubSubAttributes");
        var inAttrs = ToSdkAttrs(bp.GetProperty("inputMessageAttributes"));
        var transport = new FakePubSubTransport();
        var inboundMsg = new PubsubMessage
        {
            MessageId = "pm-golden-1",
            Data = ByteString.CopyFromUtf8("hi"),
        };
        foreach (var prop in bp.GetProperty("inboundPubSubAttributes").EnumerateObject())
        {
            inboundMsg.Attributes[prop.Name] = prop.Value.GetString()!;
        }
        transport.PullQueue.Enqueue(new ReceivedMessage
        {
            AckId = "ack-golden-1",
            DeliveryAttempt = 1,
            Message = inboundMsg,
        });

        using (var sqs = new SqsBridgeClient(new SqsSnsBridgeOptions
        {
            ProjectId = "proj-golden",
            Transport = transport,
            ReceiptSecret = root.GetProperty("receiptCodec").GetProperty("secret").GetString()!,
        }))
        {
            await sqs.SendMessageAsync("orders", "hi", inAttrs);
            var sentAttrs = transport.PublishedAttrs[0];
            foreach (var prop in bp.GetProperty("expectedStage1PubSubAttributes").EnumerateObject())
            {
                Assert.True(sentAttrs.TryGetValue(prop.Name, out string? got), $"Missing {prop.Name}");
                Assert.Equal(prop.Value.GetString()!, got);
            }

            var received = await sqs.ReceiveMessageAsync("orders", messageAttributeNames: ["All"]);
            Assert.Single(received);
            Assert.Equal(
                SqsMd5.Md5OfMessageAttributes(inAttrs),
                SqsMd5.Md5OfMessageAttributes(received[0].MessageAttributes));
        }

        var rc = root.GetProperty("receiptCodec");
        var codec = new ReceiptCodec(rc.GetProperty("secret").GetString()!);
        var p = rc.GetProperty("payload");
        var payload = new ReceiptPayload(
            p.GetProperty("subShortId").GetString()!,
            p.GetProperty("leaseUuid").GetString()!,
            p.GetProperty("expiresEpochMs").GetInt64(),
            p.GetProperty("ackId").GetString()!);
        string encoded = codec.Encode(payload);
        var validHandles = rc.GetProperty("stage2VerifiedHandles").EnumerateArray().Select(x => x.GetString()!).ToList();
        Assert.Contains(encoded, validHandles);
        foreach (string h in validHandles)
        {
            Assert.Equal(payload, codec.Decode(h, payload.SubShortId));
        }
        foreach (var c in rc.GetProperty("invalidHandles").EnumerateArray())
        {
            string handle = c.GetProperty("handle").GetString()!;
            string expectedSub = c.GetProperty("expectedSub").GetString()!;
            Assert.Throws<ReceiptHandleIsInvalidException>(() => codec.Decode(handle, expectedSub));
        }
    }
}
