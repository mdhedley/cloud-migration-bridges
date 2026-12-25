using System.Text;
using CloudMigrationBridges.Azure.ServiceBus;
using CloudMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Xunit;

namespace CloudMigrationBridges.Azure.ServiceBus.Tests;

public sealed class ServiceBusBridgeTests
{
    private sealed class FakePubSubTransport : IPubSubTransport
    {
        public readonly List<(string Topic, string MessageId, IReadOnlyDictionary<string, string> Attrs, CallSettings? CallSettings)> Publishes = [];
        public readonly List<ByteString> PublishedData = [];
        public readonly List<(string Subscription, IReadOnlyList<string> AckIds, int DeadlineSeconds)> ModAcks = [];
        public readonly List<(string Subscription, IReadOnlyList<string> AckIds)> Acks = [];
        public Exception? CreateErr;
        public Exception? PublishErr;
        public Exception? PullErr;
        public Exception? ModAckErr;
        public Queue<ReceivedMessage> PullQueue = new();

        public Task CreateTopicAsync(string topicName, CallSettings? callSettings, CancellationToken ct) =>
            CreateErr is not null ? Task.FromException(CreateErr) : Task.CompletedTask;

        public Task CreateSubscriptionAsync(string subscriptionName, string topicName, bool enableOrdering, CallSettings? callSettings, CancellationToken ct) =>
            Task.FromException(new RpcException(new Status(StatusCode.AlreadyExists, "already exists")));

        public Task<string> PublishAsync(
            string topicName,
            ByteString data,
            IReadOnlyDictionary<string, string> attributes,
            string? orderingKey,
            CallSettings? callSettings,
            CancellationToken ct)
        {
            if (PublishErr is not null) return Task.FromException<string>(PublishErr);
            var id = $"msg-{Publishes.Count + 1}";
            Publishes.Add((topicName, id, attributes, callSettings));
            PublishedData.Add(data);
            return Task.FromResult(id);
        }

        public Task<IReadOnlyList<ReceivedMessage>> PullAsync(string subscriptionName, int maxMessages, CallSettings? callSettings, CancellationToken ct)
        {
            if (PullErr is not null) return Task.FromException<IReadOnlyList<ReceivedMessage>>(PullErr);
            var outList = new List<ReceivedMessage>();
            while (outList.Count < maxMessages && PullQueue.TryDequeue(out var item))
            {
                outList.Add(item);
            }
            return Task.FromResult<IReadOnlyList<ReceivedMessage>>(outList);
        }

        public Task ModifyAckDeadlineAsync(string subscriptionName, IEnumerable<string> ackIds, int ackDeadlineSeconds, CallSettings? callSettings, CancellationToken ct)
        {
            if (ModAckErr is not null) return Task.FromException(ModAckErr);
            ModAcks.Add((subscriptionName, ackIds.ToList(), ackDeadlineSeconds));
            return Task.CompletedTask;
        }

        public Task AcknowledgeAsync(string subscriptionName, IEnumerable<string> ackIds, CallSettings? callSettings, CancellationToken ct)
        {
            Acks.Add((subscriptionName, ackIds.ToList()));
            return Task.CompletedTask;
        }
    }

    private sealed class CustomServiceBusClient : ServiceBusClient
    {
        private readonly IPubSubTransport _customTransport;

        public CustomServiceBusClient(
            PublisherServiceApiClient pub,
            SubscriberServiceApiClient sub,
            IPubSubTransport transport,
            string projectId,
            AuditActor? boundAuditActor = null)
            : base(pub, sub, transport, projectId, boundAuditActor: boundAuditActor)
        {
            _customTransport = transport;
        }

        protected override ServiceBusClient CloneWithActor(AuditActor actor) =>
            new CustomServiceBusClient(NativeClient, NativeSubscriber, _customTransport, ProjectId, actor);
    }

    [Fact]
    public void OfflineConstructionAndIdempotentDisposeOnBaseClonesAndSubclasses()
    {
        using var sb = new ServiceBusClient();
        Assert.IsAssignableFrom<PublisherServiceApiClient>(sb.NativeClient);
        Assert.IsAssignableFrom<SubscriberServiceApiClient>(sb.NativeSubscriber);

        var actor = new AuditActor
        {
            Actor = "alice@contoso.com",
            OidcToken = "eyJhbGciOiJSUzI1NiJ9.dotnet-secret",
            AuthMode = AuthMode.FederatedPrincipal,
            Reason = "audit",
        };
        Assert.DoesNotContain("dotnet-secret", actor.ToString(), StringComparison.Ordinal);

        var clone = sb.ForAuditActor(actor);
        clone.Dispose();
        clone.Dispose();
        sb.Dispose();
        sb.Dispose();

        using var qc = new QueueClient();
        var qClone = qc.ForAuditActor(actor);
        qClone.Dispose();
        qClone.Dispose();
        qc.Dispose();
        qc.Dispose();
    }

    [Fact]
    public void MixedEndianDotNetGuidMatchesWireFormat()
    {
        var guid = Guid.Parse("00112233-4455-6677-8899-aabbccddeeff");
        var bytes = DotNetGuidCodec.ToMixedEndianBytes(guid);
        Assert.Equal("33221100554477668899aabbccddeeff", Convert.ToHexString(bytes).ToLowerInvariant());
        Assert.Equal(guid, DotNetGuidCodec.FromMixedEndianBytes(bytes));
    }

    [Fact]
    public async Task RoundTripClampingLockLossAndErrorPropagation()
    {
        var pub = new PublisherServiceApiClientBuilder { Endpoint = "localhost:8085", ChannelCredentials = ChannelCredentials.Insecure }.Build();
        var sub = new SubscriberServiceApiClientBuilder { Endpoint = "localhost:8085", ChannelCredentials = ChannelCredentials.Insecure }.Build();
        var transport = new FakePubSubTransport();

        using var custom = new CustomServiceBusClient(pub, sub, transport, "proj-net");
        var scopedCustom = custom.ForAuditActor(new AuditActor { Actor = "alice@contoso.com", OidcToken = "secret-jwt" });
        Assert.IsType<CustomServiceBusClient>(scopedCustom);
        Assert.Equal("alice@contoso.com", scopedCustom.BoundAuditActor?.Actor);
        scopedCustom.Dispose();
        scopedCustom.Dispose();

        using var sb = new ServiceBusClient(pub, sub, transport, "proj-net");
        var actor = new AuditActor { Actor = "alice@contoso.com", OidcToken = "secret-jwt", AuthMode = AuthMode.FederatedPrincipal };
        var scoped = sb.ForAuditActor(actor);

        // AlreadyExists on create subscription is idempotent
        var topicPath = await scoped.EnsureQueueAsync("orders");
        Assert.Equal("projects/proj-net/topics/sb-orders", topicPath);

        var sender = scoped.CreateSender("orders");
        var ids = await sender.SendMessagesAsync(new[] { new ServiceBusMessage("hello") });
        Assert.Single(ids);
        Assert.Equal("alice@contoso.com", transport.Publishes[0].Attrs["ce-actorsubject"]);

        transport.PullQueue.Enqueue(new ReceivedMessage
        {
            AckId = "ack-net-1",
            DeliveryAttempt = 2,
            Message = new PubsubMessage
            {
                MessageId = "m-1",
                Data = ByteString.CopyFromUtf8("hello"),
                Attributes = { { "_sb_id", "m-1" }, { "kind", "rush" } },
            },
        });

        var receiver = scoped.CreateReceiver("orders", lockDurationSeconds: 1800);
        var received = await receiver.ReceiveMessagesAsync(1);
        Assert.Single(received);
        Assert.Equal(2, received[0].DeliveryCount);
        Assert.Equal(Guid.Parse(received[0].LockToken), DotNetGuidCodec.FromMixedEndianBytes(received[0].DeliveryTag));
        Assert.Equal(600, transport.ModAcks[0].DeadlineSeconds);

        await receiver.RenewMessageLockAsync(received[0], 1200);
        Assert.Equal(600, transport.ModAcks[^1].DeadlineSeconds);

        await receiver.CompleteMessageAsync(received[0]);
        Assert.Single(transport.Acks);
        await Assert.ThrowsAsync<MessageLockLostException>(() => receiver.CompleteMessageAsync(received[0]));

        // PermissionDenied, Unavailable, DeadlineExceeded are never swallowed
        transport.CreateErr = new RpcException(new Status(StatusCode.PermissionDenied, "denied"));
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => scoped.EnsureQueueAsync("orders"));
        transport.CreateErr = null;

        transport.PublishErr = new RpcException(new Status(StatusCode.Unavailable, "down"));
        await Assert.ThrowsAsync<ServiceBusyException>(() => sender.SendMessagesAsync(new[] { new ServiceBusMessage("hi") }));
        transport.PublishErr = null;

        transport.PullErr = new RpcException(new Status(StatusCode.DeadlineExceeded, "timeout"));
        await Assert.ThrowsAsync<ServiceTimeoutException>(() => receiver.ReceiveMessagesAsync(1));
        transport.PullErr = null;

        using var qc = new QueueClient(pub, sub, transport, "proj-net", queueName: "work");
        await qc.CreateAsync();
        await Assert.ThrowsAsync<MessageSizeExceededException>(() => qc.SendMessageAsync(new string('x', 65_537)));
        transport.PullQueue.Enqueue(new ReceivedMessage
        {
            AckId = "ack-q-1",
            DeliveryAttempt = 1,
            Message = new PubsubMessage { MessageId = "q-1", Data = ByteString.CopyFrom(System.Text.Encoding.UTF8.GetBytes("job")) },
        });
        var qMsgs = await qc.ReceiveMessagesAsync(1, 900);
        Assert.Single(qMsgs);
        var nextPop = await qc.UpdateMessageAsync(qMsgs[0].MessageId, qMsgs[0].PopReceipt, 1200);
        await Assert.ThrowsAsync<PopReceiptMismatchException>(() => qc.DeleteMessageAsync(qMsgs[0].MessageId, qMsgs[0].PopReceipt));
        await qc.DeleteMessageAsync(qMsgs[0].MessageId, nextPop);

        // ModifyAckDeadline errors inside ReceiveMessagesAsync are mapped cleanly
        transport.PullQueue.Enqueue(new ReceivedMessage
        {
            AckId = "ack-err-sb",
            DeliveryAttempt = 1,
            Message = new PubsubMessage { MessageId = "m-err", Data = ByteString.CopyFromUtf8("x") },
        });
        transport.ModAckErr = new RpcException(new Status(StatusCode.Unavailable, "modack down"));
        await Assert.ThrowsAsync<ServiceBusyException>(() => receiver.ReceiveMessagesAsync(1));

        transport.PullQueue.Enqueue(new ReceivedMessage
        {
            AckId = "ack-err-q",
            DeliveryAttempt = 1,
            Message = new PubsubMessage { MessageId = "q-err", Data = ByteString.CopyFromUtf8("x") },
        });
        transport.ModAckErr = new RpcException(new Status(StatusCode.PermissionDenied, "modack denied"));
        await Assert.ThrowsAsync<UnauthorizedAccessException>(() => qc.ReceiveMessagesAsync(1, 30));
        transport.ModAckErr = null;

        // Write-side reserved ApplicationProperty guard rejects _sb_id and _bridge_envelope before publish.
        int publishesBefore = transport.Publishes.Count;
        foreach (string reservedKey in new[] { "_sb_id", "_bridge_envelope", "_bridge_meta", "ce-id" })
        {
            await Assert.ThrowsAsync<InvalidArgumentException>(() =>
                sender.SendMessagesAsync([
                    new ServiceBusMessage(
                        System.Text.Encoding.UTF8.GetBytes("blocked"),
                        ApplicationProperties: new Dictionary<string, object> { [reservedKey] = "spoof" }),
                ]));
        }
        Assert.Equal(publishesBefore, transport.Publishes.Count);
    }

    [Fact]
    public void WasmSqlFilterCorrelationFilterRuleActionAndCompileWorkEndToEnd()
    {
        var msg1 = new ServiceBusMessage(
            System.Text.Encoding.UTF8.GetBytes("{\"orderId\":1}"),
            MessageId: "m1",
            Subject: "orders.created",
            ContentType: "application/json",
            CorrelationId: "corr-1",
            ApplicationProperties: new Dictionary<string, object>
            {
                ["priority"] = 5L,
                ["region"] = "us-east",
                ["big"] = 9_007_199_254_740_993L,
            });
        var msg2 = new ServiceBusMessage(
            System.Text.Encoding.UTF8.GetBytes("{\"orderId\":2}"),
            MessageId: "m2",
            Subject: "orders.cancelled",
            ApplicationProperties: new Dictionary<string, object>
            {
                ["priority"] = 1L,
                ["region"] = "eu-west",
            });

        // SQL-92 filter match
        Assert.True(ServiceBusRuleEvaluator.MatchesSqlFilter(
            "sys.Subject LIKE 'orders.%' AND priority >= 3 AND region IN ('us-east', 'us-west') AND big = 9007199254740993",
            msg1));
        Assert.False(ServiceBusRuleEvaluator.MatchesSqlFilter("priority >= 3", msg2));

        // Batch evaluation
        int[] batchIdx = ServiceBusRuleEvaluator.EvalSqlFilterBatch("priority >= 3", [msg2, msg1]);
        Assert.Equal([1], batchIdx);

        // ReceivedMessage match
        var recMsg = new ServiceBusReceivedMessage(
            msg1.Body,
            "m1",
            Guid.NewGuid().ToString("D"),
            new byte[16],
            10L,
            1,
            "orders.created",
            "application/json",
            "corr-1",
            null,
            new Dictionary<string, string> { ["region"] = "us-east" });
        Assert.True(ServiceBusRuleEvaluator.MatchesSqlFilter("sys.Subject = 'orders.created' AND region = 'us-east'", recMsg));

        // CorrelationFilter match & compile
        var cf = new CorrelationFilter(
            CorrelationId: "corr-1",
            Subject: "orders.created",
            Properties: new Dictionary<string, object?> { ["region"] = "us-east" });
        Assert.True(ServiceBusRuleEvaluator.MatchesCorrelationFilter(cf, msg1));
        Assert.False(ServiceBusRuleEvaluator.MatchesCorrelationFilter(cf, msg2));

        string compiledCf = ServiceBusRuleEvaluator.CompileCorrelationFilterToPubSub(cf);
        Assert.False(string.IsNullOrEmpty(compiledCf));

        // Rule definition match & compile
        var rule = new ServiceBusRuleDefinition(
            "high-prio",
            "SqlFilter",
            SqlExpression: "sys.Subject = 'orders.created' AND region = 'us-east'",
            Action: "SET routed = 'yes'; SET priority = priority + 10");
        Assert.True(ServiceBusRuleEvaluator.MatchesRule(rule, msg1));
        Assert.False(ServiceBusRuleEvaluator.MatchesRule(rule, msg2));
        Assert.False(string.IsNullOrEmpty(ServiceBusRuleEvaluator.CompileRuleToPubSub(rule)));

        // SqlRuleAction
        var updated = ServiceBusRuleEvaluator.ApplyRuleAction("SET priority = priority + 10; SET routed = 'yes'", msg1);
        Assert.NotNull(updated.ApplicationProperties);
        Assert.Equal("yes", updated.ApplicationProperties!["routed"]);
        Assert.Equal(15L, updated.ApplicationProperties["priority"]);
    }

    [Fact]
    public async Task StrictEnvelopeRoundTripsBinaryBodyAndLargeHeaderAndFailsClosed()
    {
        var transport = new FakePubSubTransport();
        var strictClient = new ServiceBusClient(transport: transport, projectId: "proj-dn", schemaMode: SchemaMode.StrictEnvelope);
        string largeVal = new string('x', 1500);
        byte[] rawBody = [0x00, 0x01, 0xfe, 0xff, (byte)'o', (byte)'k'];

        var sender = strictClient.CreateSender("orders");
        var ids = await sender.SendMessagesAsync([new ServiceBusMessage(
            rawBody,
            MessageId: "mid-155",
            Subject: "order.created",
            ContentType: "application/octet-stream",
            CorrelationId: "corr-155",
            SessionId: "sess-155",
            PartitionKey: "pk-155",
            ReplyTo: "replies",
            To: "orders",
            ApplicationProperties: new Dictionary<string, object> { ["small"] = "ok", ["big"] = largeVal })]);
        Assert.Single(ids);

        var sentAttrs = transport.Publishes[0].Attrs;
        var sentData = transport.PublishedData[0];
        Assert.Equal("strict", sentAttrs["_bridge_envelope"]);
        Assert.Equal("ok", sentAttrs["small"]);
        Assert.False(sentAttrs.ContainsKey("big"));

        foreach (var mode in new[] { SchemaMode.StrictEnvelope, SchemaMode.BilingualNative })
        {
            var rTransport = new FakePubSubTransport();
            rTransport.PullQueue.Enqueue(new ReceivedMessage
            {
                AckId = "ack-s1",
                DeliveryAttempt = 2,
                Message = new PubsubMessage
                {
                    MessageId = "ps-s1",
                    Data = sentData,
                    Attributes = { ["_bridge_envelope"] = "strict", ["extra"] = "attr" },
                },
            });
            var rc = new ServiceBusClient(transport: rTransport, projectId: "proj-dn", schemaMode: mode);
            var got = await rc.CreateReceiver("orders", sessionId: "sess-155").ReceiveMessagesAsync(1);
            Assert.Single(got);
            Assert.Equal(rawBody, got[0].Body);
            Assert.Equal("mid-155", got[0].MessageId);
            Assert.Equal("order.created", got[0].Subject);
            Assert.Equal("sess-155", got[0].SessionId);
            Assert.Equal(largeVal, got[0].ApplicationProperties["big"]);
            Assert.Equal("attr", got[0].ApplicationProperties["extra"]);
        }

        var badTransport = new FakePubSubTransport();
        badTransport.PullQueue.Enqueue(new ReceivedMessage
        {
            AckId = "ack-bad",
            Message = new PubsubMessage
            {
                MessageId = "ps-bad",
                Data = ByteString.CopyFromUtf8("{bad-json"),
                Attributes = { ["_bridge_envelope"] = "strict" },
            },
        });
        var badClient = new ServiceBusClient(transport: badTransport, projectId: "proj-dn", schemaMode: SchemaMode.StrictEnvelope);
        await Assert.ThrowsAsync<InvalidArgumentException>(() => badClient.CreateReceiver("orders").ReceiveMessagesAsync(1));
    }
}
