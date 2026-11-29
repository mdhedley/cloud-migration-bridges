using System.Net;
using System.Net.Sockets;
using System.Text;
using GcpMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Xunit;

namespace GcpMigrationBridges.Aws.Kinesis.Tests;

public sealed class KinesisBridgeClientTests
{
    private sealed class FakeKinesisTransport : IKinesisPubSubTransport
    {
        public readonly List<(string Topic, byte[] Data, IReadOnlyDictionary<string, string> Attrs, string OrderingKey, CallSettings Settings)> Published = [];
        public readonly List<string> Acked = [];
        public readonly List<(string Sub, int Seconds)> ModAcks = [];
        public Exception? NextPublishError;

        public Task<string> PublishAsync(
            string topicPath,
            ByteString data,
            IReadOnlyDictionary<string, string> attributes,
            string orderingKey,
            CallSettings callSettings,
            CancellationToken ct)
        {
            if (NextPublishError is not null)
            {
                var err = NextPublishError;
                NextPublishError = null;
                throw err;
            }
            Published.Add((topicPath, data.ToByteArray(), attributes, orderingKey, callSettings));
            return Task.FromResult($"dn-kin-{Published.Count}");
        }

        public Task<IReadOnlyList<ReceivedMessage>> PullAsync(
            string subscriptionPath,
            int maxMessages,
            CallSettings callSettings,
            CancellationToken ct)
        {
            var list = new List<ReceivedMessage>();
            for (var i = 0; i < Math.Min(maxMessages, Published.Count); i++)
            {
                var item = Published[i];
                var msg = new PubsubMessage
                {
                    MessageId = $"mid-{i + 1}",
                    Data = ByteString.CopyFrom(item.Data),
                    OrderingKey = item.OrderingKey,
                };
                foreach (var (k, v) in item.Attrs)
                {
                    msg.Attributes[k] = v;
                }
                list.Add(new ReceivedMessage { AckId = $"ack-dn-{i + 1}", Message = msg });
            }
            return Task.FromResult<IReadOnlyList<ReceivedMessage>>(list);
        }

        public Task AcknowledgeAsync(string subscriptionPath, IEnumerable<string> ackIds, CallSettings callSettings, CancellationToken ct)
        {
            Acked.AddRange(ackIds);
            return Task.CompletedTask;
        }

        public Task ModifyAckDeadlineAsync(string subscriptionPath, IEnumerable<string> ackIds, int ackDeadlineSeconds, CallSettings callSettings, CancellationToken ct)
        {
            ModAcks.Add((subscriptionPath, ackDeadlineSeconds));
            return Task.CompletedTask;
        }

        public Task SeekAsync(string subscriptionPath, DateTimeOffset timestamp, CallSettings callSettings, CancellationToken ct) =>
            Task.CompletedTask;
    }

    [Fact]
    public async Task PutRecordKplAckOnAdvanceAuditAndSafeDoubleDispose()
    {
        var tr = new FakeKinesisTransport();
        using var client = new KinesisBridgeClient(new KinesisBridgeOptions
        {
            ProjectId = "proj-dn",
            Transport = tr,
        });
        Assert.NotNull(client.NativeClient);
        Assert.NotNull(client.NativeSubscriberClient);

        var scoped = client.ForAuditActor(new AuditActor { Actor = "alice@corp.com", AuthMode = AuthMode.FederatedPrincipal });
        Assert.NotSame(client, scoped);

        var kpl = KplCodec.Encode([
            ("pk-dn", System.Text.Encoding.UTF8.GetBytes("one")),
            ("pk-dn", System.Text.Encoding.UTF8.GetBytes("two")),
        ]);
        var putRes = await scoped.PutRecordAsync("e2e-stream", "pk-dn", kpl);
        Assert.StartsWith("shardId-", putRes.ShardId);
        Assert.Equal(56, putRes.SequenceNumber.Length);
        Assert.Equal(2, tr.Published.Count);
        Assert.Equal("alice@corp.com", tr.Published[0].Attrs["ce-actorsubject"]);

        var it = await scoped.GetShardIteratorAsync("e2e-stream", putRes.ShardId, "AT_SEQUENCE_NUMBER", putRes.SequenceNumber);
        var gr1 = await scoped.GetRecordsAsync(it, 10);
        Assert.Equal(2, gr1.Records.Count);
        Assert.Equal(60, tr.ModAcks[0].Seconds);

        await scoped.GetRecordsAsync(gr1.NextShardIterator, 10);
        Assert.Equal(["ack-dn-1", "ack-dn-2"], tr.Acked);

        var events = new List<KinesisSubscribeToShardEvent>();
        await foreach (var ev in scoped.SubscribeToShardAsync(
            "arn:aws:kinesis:us-east-1:000000000000:stream/e2e-stream/consumer/default-efo:1",
            putRes.ShardId,
            "TRIM_HORIZON",
            maxBatches: 1))
        {
            events.Add(ev);
        }
        Assert.Single(events);

        // Safe double Dispose on both clone and parent
        scoped.Dispose();
        scoped.Dispose();
        client.Dispose();
        client.Dispose();
    }

    [Fact]
    public async Task StrictEnvelopeAndErrorMapping()
    {
        var tr = new FakeKinesisTransport();
        using var strict = new KinesisBridgeClient(new KinesisBridgeOptions
        {
            ProjectId = "proj-strict",
            SchemaMode = SchemaMode.StrictEnvelope,
            Transport = tr,
        });

        var kpl = KplCodec.Encode([
            ("pk-s", System.Text.Encoding.UTF8.GetBytes("a")),
            ("pk-s", System.Text.Encoding.UTF8.GetBytes("b")),
        ]);
        await strict.PutRecordAsync("e2e-stream", "pk-s", kpl);
        Assert.Single(tr.Published);
        Assert.Equal(kpl, tr.Published[0].Data);
        Assert.Equal(2, KplCodec.Deaggregate(kpl).Count);

        await Assert.ThrowsAsync<KinesisValidationException>(() => strict.PutRecordAsync("e2e-stream", "", [1]));
        await Assert.ThrowsAsync<KinesisInvalidArgumentException>(() => strict.GetRecordsAsync("tampered", 10));

        tr.NextPublishError = new RpcException(new Status(StatusCode.Unavailable, "backend down"));
        var ex = await Assert.ThrowsAsync<KinesisTransientServiceException>(
            () => strict.PutRecordAsync("e2e-stream", "pk-s", System.Text.Encoding.UTF8.GetBytes("x")));
        Assert.Equal(503, ex.StatusCode);
    }

    [Fact]
    public async Task OfflineClientIsolationAndEmulatorHostDetection()
    {
        var original = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
        try
        {
            // 1. Unset PUBSUB_EMULATOR_HOST -> binds offline 127.0.0.1:1 insecure, never pubsub.googleapis.com
            Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", null);
            using var offline = new KinesisBridgeClient(new KinesisBridgeOptions { ProjectId = "offline-proj" });
            Assert.NotNull(offline.NativeClient);
            Assert.NotNull(offline.NativeSubscriberClient);
            using var ctsOffline = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await Assert.ThrowsAnyAsync<KinesisBridgeException>(
                () => offline.PutRecordAsync("e2e-stream", "pk-off", "x"u8.ToArray(), ct: ctsOffline.Token));

            // 2. Set PUBSUB_EMULATOR_HOST -> EmulatorOnly routes directly to local listener
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            var accepted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            var acceptTask = Task.Run(async () =>
            {
                try
                {
                    using var client = await listener.AcceptTcpClientAsync();
                    accepted.TrySetResult(true);
                }
                catch
                {
                    accepted.TrySetResult(false);
                }
            });

            Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", $"127.0.0.1:{port}");
            using var emuClient = new KinesisBridgeClient(new KinesisBridgeOptions { ProjectId = "emu-proj" });
            Assert.NotNull(emuClient.NativeClient);
            Assert.NotNull(emuClient.NativeSubscriberClient);

            using var ctsEmu = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await Assert.ThrowsAnyAsync<KinesisBridgeException>(
                () => emuClient.PutRecordAsync("e2e-stream", "pk-emu", "hello"u8.ToArray(), ct: ctsEmu.Token));

            listener.Stop();
            await Task.WhenAny(acceptTask, Task.Delay(1000));
            Assert.True(await accepted.Task.WaitAsync(TimeSpan.FromSeconds(1)), "Expected PUBSUB_EMULATOR_HOST client to connect to local listener");
        }
        finally
        {
            Environment.SetEnvironmentVariable("PUBSUB_EMULATOR_HOST", original);
        }
    }
}
