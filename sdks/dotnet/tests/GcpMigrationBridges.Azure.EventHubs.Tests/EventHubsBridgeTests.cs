using System.Text;
using GcpMigrationBridges.Azure.EventHubs;
using GcpMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Xunit;

namespace GcpMigrationBridges.Azure.EventHubs.Tests;

public sealed class EventHubsBridgeTests
{
    private sealed class FakePubSubTransport : IEventHubsPubSubTransport
    {
        public readonly List<(string Topic, IReadOnlyList<PubsubMessage> Messages, CallSettings? CallSettings)> Publishes = [];
        public readonly List<(string Subscription, DateTimeOffset Time)> Seeks = [];
        public readonly List<(string Subscription, IReadOnlyList<string> AckIds)> Acks = [];
        public Exception? PullErr;

        public Task<IReadOnlyList<string>> PublishAsync(
            string topicName,
            IReadOnlyList<PubsubMessage> messages,
            CallSettings? callSettings,
            CancellationToken ct)
        {
            Publishes.Add((topicName, messages, callSettings));
            var ids = Enumerable.Range(1, messages.Count).Select(i => $"msg-{Publishes.Count}-{i}").ToList();
            return Task.FromResult<IReadOnlyList<string>>(ids);
        }

        public Task SeekAsync(
            string subscriptionName,
            DateTimeOffset time,
            CallSettings? callSettings,
            CancellationToken ct)
        {
            Seeks.Add((subscriptionName, time));
            return Task.CompletedTask;
        }

        public Task<IReadOnlyList<ReceivedMessage>> PullAsync(
            string subscriptionName,
            int maxMessages,
            CallSettings? callSettings,
            CancellationToken ct)
        {
            if (PullErr is not null)
            {
                return Task.FromException<IReadOnlyList<ReceivedMessage>>(PullErr);
            }
            var outList = new List<ReceivedMessage>();
            var idx = 0;
            foreach (var pub in Publishes)
            {
                foreach (var m in pub.Messages)
                {
                    if (outList.Count >= maxMessages) break;
                    idx++;
                    outList.Add(new ReceivedMessage
                    {
                        AckId = $"ack-{idx}",
                        Message = m,
                    });
                }
            }
            return Task.FromResult<IReadOnlyList<ReceivedMessage>>(outList);
        }

        public Task AcknowledgeAsync(
            string subscriptionName,
            IEnumerable<string> ackIds,
            CallSettings? callSettings,
            CancellationToken ct)
        {
            Acks.Add((subscriptionName, ackIds.ToList()));
            return Task.CompletedTask;
        }
    }

    [Fact]
    public void OfflineConstructionAndIdempotentDoubleDisposeAndTokenRedaction()
    {
        using var eh = new EventHubsBridgeClient();
        Assert.IsAssignableFrom<PublisherServiceApiClient>(eh.NativeClient);
        Assert.IsAssignableFrom<SubscriberServiceApiClient>(eh.NativeSubscriberClient);

        var actor = new AuditActor
        {
            Actor = "alice@contoso.com",
            OidcToken = "eyJhbGciOiJSUzI1NiJ9.dotnet-secret",
            AuthMode = AuthMode.FederatedPrincipal,
        };
        var scoped = eh.ForAuditActor(actor);
        Assert.DoesNotContain("dotnet-secret", scoped.BoundAuditActor!.ToString(), StringComparison.Ordinal);

        // Idempotent double Dispose()
        scoped.Dispose();
        scoped.Dispose();
        eh.Dispose();
        eh.Dispose();
    }

    [Fact]
    public async Task ProducerConsumerBatchSendSeekCheckpointAndErrorMapping()
    {
        var transport = new FakePubSubTransport();
        using var eh = new EventHubsBridgeClient(new EventHubsBridgeOptions
        {
            ProjectId = "proj-dotnet-eh",
            Transport = transport,
        });

        var scoped = eh.ForAuditActor(new AuditActor { Actor = "eh-dotnet@corp.com" });
        Assert.Equal(
            "projects/proj-dotnet-eh/subscriptions/eh-telemetry-cg-default-p0",
            scoped.SubscriptionPath("telemetry", "$Default", "0"));
        Assert.Equal(
            "projects/proj-dotnet-eh/subscriptions/eh-telemetry-cg-custom-p2",
            scoped.SubscriptionPath("telemetry", "$Custom", "2"));
        using var producer = scoped.CreateProducerClient("telemetry");
        using var consumer = scoped.CreateConsumerClient("telemetry", "$Default");

        var batch = producer.CreateBatch(partitionKey: "sensor-1");
        Assert.True(batch.TryAdd(new EventData(System.Text.Encoding.UTF8.GetBytes("{\"temp\":70.1}"), "application/json", "m1", "c1", new Dictionary<string, string> { ["site"] = "aus" })));
        Assert.False(batch.TryAdd(new EventData(new byte[EventHubsBridgeClient.DefaultMaxBatchBytes])));

        var ids = await producer.SendAsync(batch);
        Assert.Single(ids);
        Assert.Single(transport.Publishes);

        var sent = transport.Publishes[0].Messages[0];
        var partId = sent.Attributes["_eh_part"];
        Assert.Equal("sensor-1", sent.OrderingKey);
        Assert.Equal("aus", sent.Attributes["site"]);
        Assert.False(sent.Attributes.ContainsKey("_eh_prop_site"));
        Assert.Equal("m1", sent.Attributes["ce-id"]);
        Assert.Equal("eh-dotnet@corp.com", sent.Attributes[AuditSanitizer.AttrCeActorSubject]);

        var events = await consumer.ReceiveFromPartitionAsync(partId, 10, EventPosition.Earliest);
        Assert.Single(events);
        Assert.Equal("{\"temp\":70.1}", events[0].BodyAsString());
        Assert.Equal("aus", events[0].Properties["site"]);
        Assert.Equal("m1", events[0].MessageId);
        Assert.Equal("c1", events[0].CorrelationId);
        Assert.Equal("application/json", events[0].ContentType);
        Assert.Single(transport.Seeks);

        // Verify server-side Seek for SequenceNumber and Offset: ((seq >> 19) + EhEpochMs) - 1
        var futureMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 60_000L;
        var testSeq = ((futureMs - 1_577_836_800_000L) << 19) | 7L;
        var expectedSeekMs = ((testSeq >> 19) + 1_577_836_800_000L) - 1L;
        await consumer.ReceiveFromPartitionAsync(partId, 10, EventPosition.FromSequenceNumber(testSeq, false));
        await consumer.ReceiveFromPartitionAsync(partId, 10, EventPosition.FromOffset(testSeq.ToString(), false));
        Assert.Equal(3, transport.Seeks.Count);
        Assert.Equal(expectedSeekMs, transport.Seeks[1].Time.ToUnixTimeMilliseconds());
        Assert.Equal(expectedSeekMs, transport.Seeks[2].Time.ToUnixTimeMilliseconds());

        // Verify legacy _eh_prop_ / _eh_mid / _eh_seq decode parity
        var legacyMsg = new PubsubMessage
        {
            Data = ByteString.CopyFromUtf8("legacy"),
        };
        legacyMsg.Attributes["_eh_part"] = partId;
        legacyMsg.Attributes["_eh_seq"] = (testSeq + 10L).ToString();
        legacyMsg.Attributes["_eh_mid"] = "legacy-mid";
        legacyMsg.Attributes["_eh_prop_region"] = "us-central";
        transport.Publishes.Add((eh.TopicPath("telemetry"), [legacyMsg], null));
        var legacyRx = await consumer.ReceiveFromPartitionAsync(partId, 10, EventPosition.FromSequenceNumber(testSeq, false));
        Assert.Single(legacyRx);
        Assert.Equal("legacy-mid", legacyRx[0].MessageId);
        Assert.Equal("us-central", legacyRx[0].Properties["region"]);
        Assert.Equal(testSeq + 10L, legacyRx[0].SequenceNumber);

        await consumer.UpdateCheckpointAsync(events[0]);
        Assert.Single(transport.Acks);
        Assert.Equal(["ack-1"], transport.Acks[0].AckIds);

        await Assert.ThrowsAsync<MessageSizeExceededException>(() =>
            scoped.SendAsync("telemetry", [new EventData(new byte[EventHubsBridgeClient.DefaultMaxBatchBytes + 1])], "0"));

        transport.PullErr = new RpcException(new Status(StatusCode.DeadlineExceeded, "timeout"));
        var emptyOnTimeout = await consumer.ReceiveFromPartitionAsync(partId, 10);
        Assert.Empty(emptyOnTimeout);

        Assert.IsType<MessagingEntityNotFoundException>(
            EventHubsErrorMapper.Map(new RpcException(new Status(StatusCode.NotFound, "missing"))));
        Assert.IsType<MessagingEntityAlreadyExistsException>(
            EventHubsErrorMapper.Map(new RpcException(new Status(StatusCode.AlreadyExists, "dup"))));
        Assert.IsType<ServiceBusyException>(
            EventHubsErrorMapper.Map(new RpcException(new Status(StatusCode.Unavailable, "down"))));
    }
}
