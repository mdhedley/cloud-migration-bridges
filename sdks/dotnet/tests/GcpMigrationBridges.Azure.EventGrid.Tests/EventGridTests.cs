using System.Text.Json;
using GcpMigrationBridges.Azure.EventGrid;
using GcpMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Cloud.Eventarc.Publishing.V1;
using Google.Cloud.PubSub.V1;
using Grpc.Core;
using Xunit;
using EventarcPublisherClient = Google.Cloud.Eventarc.Publishing.V1.PublisherClient;

namespace GcpMigrationBridges.Azure.EventGrid.Tests;

internal sealed class FakePublishTransport : IEventGridPublishTransport
{
    public List<(string Bus, IReadOnlyList<string> Events, string? Reason)> Calls { get; } = [];
    public RpcException? NextError { get; set; }

    public Task PublishEventsAsync(string messageBusPath, IReadOnlyList<string> jsonCloudEvents, CallSettings callSettings, CancellationToken ct)
    {
        if (NextError is not null) throw NextError;
        var md = new Metadata();
        callSettings.HeaderMutation?.Invoke(md);
        var reason = md.GetValue(AuditSanitizer.MetadataRequestReason);
        Calls.Add((messageBusPath, jsonCloudEvents, reason));
        return Task.CompletedTask;
    }
}

internal sealed class FakeNamespaceTransport : IEventGridNamespaceTransport
{
    public List<(string Topic, PubsubMessage Msg)> Published { get; } = [];
    public List<string> Acked { get; } = [];
    public List<(string AckId, int Seconds)> ModAcks { get; } = [];
    public RpcException? NextAckError { get; set; }

    public Task<IReadOnlyList<string>> PublishAsync(string topicPath, IReadOnlyList<PubsubMessage> messages, CallSettings callSettings, CancellationToken ct)
    {
        var ids = new List<string>();
        foreach (var m in messages)
        {
            Published.Add((topicPath, m));
            ids.Add($"cs-ps-{Published.Count}");
        }
        return Task.FromResult<IReadOnlyList<string>>(ids);
    }

    public Task<IReadOnlyList<ReceivedMessage>> PullAsync(string subscriptionPath, int maxMessages, CallSettings callSettings, CancellationToken ct)
    {
        var list = new List<ReceivedMessage>();
        foreach (var (_, msg) in Published.Take(maxMessages))
        {
            list.Add(new ReceivedMessage
            {
                AckId = $"ack-cs-{list.Count + 1}",
                DeliveryAttempt = 1,
                Message = msg,
            });
        }
        return Task.FromResult<IReadOnlyList<ReceivedMessage>>(list);
    }

    public Task AcknowledgeAsync(string subscriptionPath, IReadOnlyList<string> ackIds, CallSettings callSettings, CancellationToken ct)
    {
        if (NextAckError is not null)
        {
            var err = NextAckError;
            NextAckError = null;
            throw err;
        }
        Acked.AddRange(ackIds);
        return Task.CompletedTask;
    }

    public Task ModifyAckDeadlineAsync(string subscriptionPath, IReadOnlyList<string> ackIds, int ackDeadlineSeconds, CallSettings callSettings, CancellationToken ct)
    {
        foreach (var id in ackIds) ModAcks.Add((id, ackDeadlineSeconds));
        return Task.CompletedTask;
    }
}

public class EventGridTests
{
    [Fact]
    public async Task PublisherNativeActorRedactionSchemasLimitsAndSafeDoubleDispose()
    {
        var fakeTransport = new FakePublishTransport();
        using var baseClient = new GcpEventGridPublisherClient(new GcpEventGridOptions
        {
            ProjectId = "proj-cs",
            Location = "us-central1",
            TopicName = "orders-topic",
            PublishTransport = fakeTransport,
        });
        Assert.IsAssignableFrom<EventarcPublisherClient>(baseClient.NativeClient);

        var actor = new AuditActor
        {
            Actor = "alice@contoso.com",
            OidcToken = "eyJhbGciOiJSUzI1NiJ9.cs-eg-secret",
            AuthMode = AuthMode.FederatedPrincipal,
            Reason = "checkout",
        };
        Assert.DoesNotContain("cs-eg-secret", actor.ToString());

        using var scoped = baseClient.ForAuditActor(actor);
        Assert.NotSame(baseClient, scoped);

        await scoped.SendEventsAsync([
            new EventGridEventRecord(
                Subject: "/orders/1",
                EventType: "Acme.OrderCreated",
                DataVersion: "1.0",
                Data: new { amount = 100 },
                Id: "eg-cs-1",
                Topic: "/domains/orders-domain/topics/tenant-alpha")
        ]);
        Assert.Single(fakeTransport.Calls);
        var ceJson = fakeTransport.Calls[0].Events[0];
        using var doc = JsonDocument.Parse(ceJson);
        Assert.Equal("tenant-alpha", doc.RootElement.GetProperty("egdomaintopic").GetString());
        Assert.Equal("alice@contoso.com", doc.RootElement.GetProperty("actorsubject").GetString());
        Assert.Contains("alice@contoso.com", fakeTransport.Calls[0].Reason);

        await baseClient.WithAuditActorAsync(new AuditActor { Actor = "ctx@contoso.com" }, async () =>
        {
            await baseClient.SendCloudEventsAsync([new CloudEventRecord("/acme", "com.acme.ce", new { ok = true })]);
        });
        Assert.Contains("ctx@contoso.com", fakeTransport.Calls[1].Events[0]);

        await Assert.ThrowsAsync<EventGridPayloadTooLargeException>(() =>
            baseClient.SendCloudEventsAsync([new CloudEventRecord("/big", "com.acme.big", new { b = new string('X', GcpEventGridPublisherClient.MaxEventBytes + 64) })]));

        fakeTransport.NextError = new RpcException(new Status(StatusCode.NotFound, "missing bus"));
        await Assert.ThrowsAsync<EventGridResourceNotFoundException>(() =>
            baseClient.SendCloudEventsAsync([new CloudEventRecord("/s", "t")]));

        // Safe double Dispose()
        scoped.Dispose();
        scoped.Dispose();
        baseClient.Dispose();
        baseClient.Dispose();
    }

    [Fact]
    public async Task NamespacePullLifecycleAndStrictEnvelopeAndSafeDoubleDispose()
    {
        var fakeNs = new FakeNamespaceTransport();
        using var rx = new GcpEventGridReceiverClient(new GcpEventGridOptions
        {
            ProjectId = "proj-cs",
            TopicName = "orders-ns",
            SubscriptionName = "orders-pull-sub",
            SchemaMode = SchemaMode.StrictEnvelope,
            NamespaceTransport = fakeNs,
        });
        Assert.IsAssignableFrom<SubscriberServiceApiClient>(rx.NativeClient);

        using var scopedRx = rx.ForAuditActor(new AuditActor { Actor = "worker@contoso.com" });
        var pubIds = await scopedRx.PublishCloudEventsAsync([
            new CloudEventRecord("/ns", "com.acme.ns", new { amount = 250 }, Id: "ns-cs-1", Subject: "/orders/us/1"),
            new CloudEventRecord("/ns", "com.acme.ns", new { amount = 300 }, Id: "ns-cs-2", Subject: "/orders/us/2"),
        ]);
        Assert.Equal(2, pubIds.Count);
        Assert.Equal("worker@contoso.com", fakeNs.Published[0].Msg.Attributes[AuditSanitizer.AttrCeActorSubject]);

        var recv = await scopedRx.ReceiveAsync(2);
        Assert.Equal(2, recv.Value.Count);
        var tok1 = recv.Value[0].BrokerProperties.LockToken;
        var tok2 = recv.Value[1].BrokerProperties.LockToken;
        Assert.StartsWith("EgV1.", tok1);

        var ren = await scopedRx.RenewLocksAsync([tok1]);
        Assert.Single(ren.SucceededLockTokens);

        var rel = await scopedRx.ReleaseAsync([tok1], releaseDelayInSeconds: 10);
        Assert.Single(rel.SucceededLockTokens);
        Assert.Contains(("ack-cs-1", 10), fakeNs.ModAcks);

        var rej = await scopedRx.RejectAsync([tok2, "EgV1.bogus"]);
        Assert.Equal([tok2], rej.SucceededLockTokens);
        Assert.Single(rej.FailedLockTokens);
        Assert.Equal("TokenLost", rej.FailedLockTokens[0].Error.Code);
        Assert.Equal("true", fakeNs.Published[^1].Msg.Attributes["_eg_rejected"]);

        // Safe double Dispose()
        scopedRx.Dispose();
        scopedRx.Dispose();
        rx.Dispose();
        rx.Dispose();
    }

    [Fact]
    public async Task NamespacePreservesExtensionsEnforcesArrayLimitAndRetainsLockOnTransientFailure()
    {
        var fakeNs = new FakeNamespaceTransport();
        using var rx = new GcpEventGridReceiverClient(new GcpEventGridOptions
        {
            ProjectId = "proj-cs",
            TopicName = "orders-ns",
            SubscriptionName = "orders-pull-sub",
            NamespaceTransport = fakeNs,
        });

        await rx.PublishCloudEventsAsync([
            new CloudEventRecord(
                Source: "/domains/orders-domain",
                Type: "com.acme.domain",
                Data: new { ok = true },
                Id: "ext-cs-1",
                Extensions: new Dictionary<string, object?> { ["egdomaintopic"] = "tenant-alpha", ["customext"] = "abc" }),
        ]);
        Assert.Equal("tenant-alpha", fakeNs.Published[0].Msg.Attributes["egdomaintopic"]);
        var ceText = fakeNs.Published[0].Msg.Data.ToStringUtf8();
        using (var doc = JsonDocument.Parse(ceText))
        {
            Assert.Equal("tenant-alpha", doc.RootElement.GetProperty("egdomaintopic").GetString());
            Assert.Equal("abc", doc.RootElement.GetProperty("customext").GetString());
        }

        // Exact JSON-array 1 MiB boundary enforcement
        var half = new string('A', (GcpEventGridPublisherClient.MaxEventBytes / 2) + 64);
        await Assert.ThrowsAsync<EventGridPayloadTooLargeException>(() =>
            rx.PublishCloudEventsAsync([
                new CloudEventRecord("/ns", "t", new { p = half }, Id: "b1"),
                new CloudEventRecord("/ns", "t", new { p = half }, Id: "b2"),
            ]));

        // Transient Unavailable retains lockToken for retry
        var recv = await rx.ReceiveAsync(1);
        var tok = recv.Value[0].BrokerProperties.LockToken;
        fakeNs.NextAckError = new RpcException(new Status(StatusCode.Unavailable, "transient"));

        var res1 = await rx.AcknowledgeAsync([tok]);
        Assert.Empty(res1.SucceededLockTokens);
        Assert.Single(res1.FailedLockTokens);
        Assert.Equal("ServiceUnavailable", res1.FailedLockTokens[0].Error.Code);

        var res2 = await rx.AcknowledgeAsync([tok]);
        Assert.Equal([tok], res2.SucceededLockTokens);
        Assert.Empty(res2.FailedLockTokens);
    }
}
