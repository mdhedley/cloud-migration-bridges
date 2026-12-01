using System.Collections.Concurrent;
using CloudMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Xunit;

namespace CloudMigrationBridges.Aws.SqsSns.Tests;

public class SqsSnsBridgeClientTests
{
    private sealed class FakePubSubTransport : IPubSubTransport
    {
        public List<(string Topic, string Body, Dictionary<string, string> Attrs, string? OrderingKey, Metadata Headers)> Published { get; } = [];
        public Queue<ReceivedMessage> PullQueue { get; } = new();
        public List<string> Acked { get; } = [];
        public RpcException? NextError { get; set; }
        private int _seq;

        public Task<string> PublishAsync(
            string topicPath,
            ByteString data,
            IReadOnlyDictionary<string, string> attributes,
            string? orderingKey,
            CallSettings callSettings,
            CancellationToken ct)
        {
            if (NextError is not null)
            {
                throw NextError;
            }
            var md = new Metadata();
            callSettings.HeaderMutation?.Invoke(md);
            Published.Add((
                topicPath,
                data.ToStringUtf8(),
                new Dictionary<string, string>(attributes, StringComparer.Ordinal),
                orderingKey,
                md));
            return Task.FromResult($"dotnet-msg-{Interlocked.Increment(ref _seq)}");
        }

        public Task<IReadOnlyList<ReceivedMessage>> PullAsync(
            string subscriptionPath,
            int maxMessages,
            CallSettings callSettings,
            CancellationToken ct)
        {
            if (NextError is not null)
            {
                throw NextError;
            }
            var outList = new List<ReceivedMessage>();
            while (outList.Count < maxMessages && PullQueue.TryDequeue(out var rm))
            {
                outList.Add(rm);
            }
            return Task.FromResult<IReadOnlyList<ReceivedMessage>>(outList);
        }

        public Task AcknowledgeAsync(string subscriptionPath, IEnumerable<string> ackIds, CallSettings callSettings, CancellationToken ct)
        {
            Acked.AddRange(ackIds);
            return Task.CompletedTask;
        }

        public Task ModifyAckDeadlineAsync(
            string subscriptionPath, IEnumerable<string> ackIds, int ackDeadlineSeconds, CallSettings callSettings, CancellationToken ct) =>
            Task.CompletedTask;
    }

    [Fact]
    public void NativePubSubEscapeHatchWorksOffline()
    {
        using var sqs = new SqsBridgeClient(new SqsSnsBridgeOptions { ProjectId = "offline-proj" });
        using var sns = new SnsBridgeClient(new SqsSnsBridgeOptions { ProjectId = "offline-proj" });

        Assert.IsAssignableFrom<PublisherServiceApiClient>(sqs.NativeClient);
        Assert.IsAssignableFrom<SubscriberServiceApiClient>(sqs.NativeSubscriberClient);
        Assert.IsAssignableFrom<PublisherServiceApiClient>(sns.NativeClient);
    }

    [Fact]
    public async Task ForAuditActorPreservesConcreteTypeStampsCeActorSubjectAndRedactsOidcToken()
    {
        var transport = new FakePubSubTransport();
        using var baseClient = new SqsBridgeClient(new SqsSnsBridgeOptions { ProjectId = "p1", Transport = transport });
        using var snsBase = new SnsBridgeClient(new SqsSnsBridgeOptions { ProjectId = "p1", Transport = transport });

        const string secret = "dotnet-oidc-secret-token";
        var actor = new AuditActor
        {
            Actor = "arn:aws:sts::123456789012:assumed-role/app/s1",
            OidcToken = secret,
            AuthMode = AuthMode.FederatedPrincipal,
            Reason = "checkout",
        };

        Assert.DoesNotContain(secret, actor.ToString());
        Assert.DoesNotContain(secret, System.Text.Json.JsonSerializer.Serialize(actor));

        using var scoped = baseClient.ForAuditActor(actor);
        Assert.IsType<SqsBridgeClient>(scoped);
        Assert.NotSame(baseClient, scoped);

        var sent = await scoped.SendMessageAsync(
            "http://localhost:8083/000000000000/orders",
            "{\"id\":\"1\"}",
            new Dictionary<string, SqsMessageAttributeValue>
            {
                ["event_type"] = SqsMessageAttributeValue.FromString("order.created"),
            });
        Assert.Equal(SqsMd5.Md5OfMessageBody("{\"id\":\"1\"}"), sent.MD5OfMessageBody);
        Assert.NotNull(sent.MD5OfMessageAttributes);
        Assert.Equal(actor.Actor, transport.Published[^1].Attrs[AuditSanitizer.AttrCeActorSubject]);
        Assert.DoesNotContain(secret, string.Join(";", transport.Published[^1].Headers.Select(h => h.Value)));

        using var snsScoped = snsBase.ForAuditActor(actor);
        Assert.IsType<SnsBridgeClient>(snsScoped);
        await snsScoped.PublishAsync("arn:aws:sns:us-east-1:000000000000:order-events", "hi");
        Assert.Equal(actor.Actor, transport.Published[^1].Attrs[AuditSanitizer.AttrCeActorSubject]);
    }

    [Fact]
    public async Task Md5InternalExclusionLimitsFifoReceiptsPurgeCooldownAndTransientErrors()
    {
        foreach (var k in new[]
        {
            "_bridge_meta",
            "googclient_bridge_audit_actor",
            "x-bridge-audit-actor",
            "_t.k",
            "_sqs_delay",
            "_dedup_id",
            "_dlq_source_sub",
            "ce-actorsubject",
        })
        {
            Assert.True(SqsMd5.IsInternalSqsAttribute(k));
        }
        Assert.False(SqsMd5.IsInternalSqsAttribute("event_type"));

        Assert.Equal("", SqsMd5.Md5OfMessageAttributes(new Dictionary<string, SqsMessageAttributeValue>
        {
            ["_bridge_x"] = SqsMessageAttributeValue.FromString("1"),
            ["ce-actorsubject"] = SqsMessageAttributeValue.FromString("alice"),
            ["_dlq_source_sub"] = SqsMessageAttributeValue.FromString("sub"),
        }));

        var transport = new FakePubSubTransport();
        using var sqs = new SqsBridgeClient(new SqsSnsBridgeOptions { ProjectId = "p1", Transport = transport });
        using var sns = new SnsBridgeClient(new SqsSnsBridgeOptions { ProjectId = "p1", Transport = transport });

        transport.PullQueue.Enqueue(new ReceivedMessage
        {
            AckId = "ack-dn-1",
            DeliveryAttempt = 1,
            Message = new PubsubMessage
            {
                MessageId = "pm-1",
                Data = ByteString.CopyFromUtf8("hello"),
                Attributes =
                {
                    ["ce-actorsubject"] = "alice",
                    ["googclient_bridge_audit_actor"] = "alice",
                    ["_dlq_source_sub"] = "sub-1",
                },
            },
        });
        var msgs = await sqs.ReceiveMessageAsync("orders", attributeNames: ["All"]);
        Assert.Single(msgs);
        Assert.Empty(msgs[0].MessageAttributes);
        Assert.Null(msgs[0].MD5OfMessageAttributes);
        Assert.Equal("alice", msgs[0].Attributes["AWSTraceHeader"]);

        await sqs.DeleteMessageAsync("orders", msgs[0].ReceiptHandle);
        Assert.Equal(["ack-dn-1"], transport.Acked);

        await sqs.SendMessageAsync("orders", new string('a', SqsBridgeClient.MaxMessageBytes));
        await Assert.ThrowsAsync<InvalidParameterValueException>(() =>
            sqs.SendMessageAsync("orders", new string('a', SqsBridgeClient.MaxMessageBytes + 1)));
        await Assert.ThrowsAsync<InvalidParameterValueException>(() =>
            sqs.SendMessageAsync("orders", "x", messageGroupId: "g1"));
        await Assert.ThrowsAsync<InvalidParameterValueException>(() =>
            sqs.SendMessageAsync("orders.fifo", "x"));

        await sqs.SendMessageAsync("orders.fifo", "x", messageGroupId: "grp-1", messageDeduplicationId: "d-1");
        Assert.Equal("grp-1", transport.Published[^1].OrderingKey);

        await Assert.ThrowsAsync<EmptyBatchRequestException>(() => sqs.SendMessageBatchAsync("orders", []));
        await Assert.ThrowsAsync<TooManyEntriesInBatchRequestException>(() =>
            sqs.SendMessageBatchAsync("orders", Enumerable.Range(0, 11).Select(i => new SqsBatchEntry(i.ToString(), "x")).ToList()));
        await Assert.ThrowsAsync<BatchEntryIdsNotDistinctException>(() =>
            sqs.SendMessageBatchAsync("orders", [new SqsBatchEntry("a", "1"), new SqsBatchEntry("a", "2")]));
        await Assert.ThrowsAsync<BatchRequestTooLongException>(() =>
            sqs.SendMessageBatchAsync("orders", [new SqsBatchEntry("1", new string('a', 200_000)), new SqsBatchEntry("2", new string('b', 70_000))]));

        sqs.PurgeQueue("purge-test");
        Assert.Throws<PurgeQueueInProgressException>(() => sqs.PurgeQueue("purge-test"));

        var codec = new ReceiptCodec("secret");
        var rh = codec.Encode(new ReceiptPayload("orders", "l1", 1234, "ack-9"));
        Assert.StartsWith("AQEBv1.", rh);
        Assert.Equal("ack-9", codec.Decode(rh, "orders").AckId);
        var tampered = rh[..^1] + (rh.EndsWith('0') ? '1' : '0');
        Assert.Throws<ReceiptHandleIsInvalidException>(() => codec.Decode(tampered, "orders"));
        Assert.Throws<ReceiptHandleIsInvalidException>(() => codec.Decode(rh, "other-queue"));

        // Transient gRPC errors MUST propagate rather than swallowing as NotFound
        transport.NextError = new RpcException(new Status(StatusCode.Unavailable, "down"));
        await Assert.ThrowsAsync<TransientServiceException>(() => sqs.SendMessageAsync("orders", "hi"));
        await Assert.ThrowsAsync<TransientServiceException>(() => sns.PublishAsync("order-events", "hi"));

        transport.NextError = new RpcException(new Status(StatusCode.NotFound, "missing"));
        await Assert.ThrowsAsync<QueueDoesNotExistException>(() => sqs.SendMessageAsync("orders", "hi"));
        await Assert.ThrowsAsync<TopicNotFoundException>(() => sns.PublishAsync("order-events", "hi"));

        Assert.Equal(
            "(attributes.event_type = \"order.created\" OR attributes.event_type = \"order.paid\" OR attributes.\"_t.event_type\" = \"String.Array\")",
            SnsFilterPolicy.CompilePubSubFilter("{\"event_type\":[\"order.created\",\"order.paid\"]}"));
        Assert.True(SnsFilterPolicy.MatchesFilterPolicy(
            "{\"event_type\":[{\"prefix\":\"order.\"}],\"amount\":[{\"numeric\":[\">=\",10,\"<\",100]}],\"ip\":[{\"cidr\":\"10.0.0.0/8\"}]}",
            new Dictionary<string, SqsMessageAttributeValue>
            {
                ["event_type"] = SqsMessageAttributeValue.FromString("order.created"),
                ["amount"] = SqsMessageAttributeValue.FromNumber("42"),
                ["ip"] = SqsMessageAttributeValue.FromString("10.1.2.3"),
            }));

        // Non-object / null JSON & mismatched clause ValueKind guards (New Blocking C)
        var sampleAttrs = new Dictionary<string, SqsMessageAttributeValue>
        {
            ["a"] = SqsMessageAttributeValue.FromString("1"),
        };
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("null", sampleAttrs));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("[1]", sampleAttrs));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("{\"a\":[\"1\"]}", null, "null", "MessageBody"));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("{\"a\":[{\"exists\":false}]}", null, "null", "MessageBody"));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("{\"a\":[{\"exists\":false}]}", null, "[1]", "MessageBody"));
        Assert.True(SnsFilterPolicy.MatchesFilterPolicy("{\"a\":[{\"exists\":false}]}", null, "{}", "MessageBody"));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("{\"a\":[{\"exists\":\"yes\"}]}", sampleAttrs));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("{\"a\":[{\"prefix\":123}]}", sampleAttrs));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("{\"a\":[{\"suffix\":123}]}", sampleAttrs));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("{\"a\":[{\"equals-ignore-case\":123}]}", sampleAttrs));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("{\"a\":[{\"numeric\":[123,10]}]}", sampleAttrs));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("{\"a\":[{\"numeric\":[\">=\",\"bad\"]}]}", sampleAttrs));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy("{\"a\":[{\"cidr\":123}]}", sampleAttrs));
        Assert.Equal("", SnsFilterPolicy.CompilePubSubFilter("null"));
        Assert.Equal("", SnsFilterPolicy.CompilePubSubFilter("[1]"));
    }
}
