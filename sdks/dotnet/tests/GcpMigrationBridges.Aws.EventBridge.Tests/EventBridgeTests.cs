using System.Text.Json;
using GcpMigrationBridges.Aws.EventBridge;
using GcpMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using Xunit;

namespace GcpMigrationBridges.Aws.EventBridge.Tests;

internal sealed class FakeEventBridgeTransport : IEventBridgeTransport
{
    public sealed record PublishedRecord(string TopicPath, ByteString Data, IReadOnlyDictionary<string, string> Attributes);

    public List<PublishedRecord> Published { get; } = [];
    public HashSet<string> Topics { get; } = ["projects/proj-dotnet/topics/eb-default"];
    public Exception? NextException { get; set; }

    public Task<string> PublishAsync(
        string topicPath,
        ByteString data,
        IReadOnlyDictionary<string, string> attributes,
        CallSettings callSettings,
        CancellationToken ct)
    {
        if (NextException is not null) throw NextException;
        if (!Topics.Contains(topicPath))
        {
            throw new RpcException(new Status(StatusCode.NotFound, "missing topic"));
        }
        Published.Add(new PublishedRecord(topicPath, data, new Dictionary<string, string>(attributes)));
        return Task.FromResult($"dotnet-eb-{Published.Count}");
    }

    public Task<bool> TopicExistsAsync(string topicPath, CallSettings callSettings, CancellationToken ct)
    {
        if (!Topics.Contains(topicPath))
        {
            throw new RpcException(new Status(StatusCode.NotFound, "missing bus"));
        }
        return Task.FromResult(true);
    }
}

public class EventBridgeTests
{
    [Fact]
    public async Task NativeClientAuditActorDoubleDisposeAndCloudEvents()
    {
        var transport = new FakeEventBridgeTransport();
        using var baseClient = new GcpAmazonEventBridgeClient(new GcpEventBridgeOptions
        {
            ProjectId = "proj-dotnet",
            Transport = transport,
        });
        Assert.IsAssignableFrom<PublisherServiceApiClient>(baseClient.NativeClient);

        var actor = new AuditActor
        {
            Actor = "arn:aws:sts::123456789012:assumed-role/app/dotnet",
            OidcToken = "eyJhbGciOiJSUzI1NiJ9.dotnet-secret",
            AuthMode = AuthMode.FederatedPrincipal,
            Reason = "checkout",
        };
        using var scoped = baseClient.ForAuditActor(actor);
        Assert.NotSame(baseClient, scoped);

        var res = await scoped.PutEventsAsync([
            new EventBridgePutEventsRequestEntry(
                Source: "com.acme.checkout",
                DetailType: "Order Completed",
                Detail: "{\"orderId\":\"ord-1\"}",
                Time: DateTimeOffset.FromUnixTimeSeconds(1764266400),
                Resources: ["arn:aws:s3:::orders"],
                EventBusName: "default",
                TraceHeader: "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7;Parent=53995c3f42cd8ad8;Sampled=1"),
        ]);

        Assert.Equal(0, res.FailedEntryCount);
        Assert.Single(res.Entries);
        Assert.Equal("dotnet-eb-1", res.Entries[0].EventId);

        var rec = transport.Published[0];
        Assert.Equal(actor.Actor, rec.Attributes[AuditSanitizer.AttrCeActorSubject]);
        Assert.Equal("eb.com.acme.checkout.Order_Completed", rec.Attributes["ce-type"]);
        Assert.Equal("Order Completed", rec.Attributes["ebdetailtype"]);
        Assert.Contains("67475e2012a4b8c9d0e1f2a3b4c5d6e7", rec.Attributes["traceparent"]);
        Assert.DoesNotContain("dotnet-secret", actor.ToString());

        await baseClient.WithAuditActorAsync(new AuditActor { Actor = "ctx@corp.com" }, async () =>
        {
            await baseClient.PutEventsAsync([
                new EventBridgePutEventsRequestEntry("s", "t", "{\"ok\":true}"),
            ]);
        });
        Assert.Equal("ctx@corp.com", transport.Published[1].Attributes[AuditSanitizer.AttrCeActorSubject]);

        // Safe double Dispose()
        scoped.Dispose();
        scoped.Dispose();
    }

    [Fact]
    public async Task LimitsPartialFailureStrictEnvelopePatternAndErrors()
    {
        var transport = new FakeEventBridgeTransport();
        using var client = new GcpAmazonEventBridgeClient(new GcpEventBridgeOptions
        {
            ProjectId = "proj-dotnet",
            SchemaMode = SchemaMode.StrictEnvelope,
            Transport = transport,
        });

        var baseEntry = new EventBridgePutEventsRequestEntry(
            Source: "com.acme.limit",
            DetailType: "SizeBoundary",
            Detail: "{\"p\":\"\"}",
            Time: DateTimeOffset.FromUnixTimeSeconds(1764266400),
            Resources: ["arn:aws:s3:::b"],
            EventBusName: "default",
            TraceHeader: "Root=1-67475e20-12a4b8c9d0e1f2a3b4c5d6e7");
        var pad = GcpAmazonEventBridgeClient.MaxPutEventsBytes - GcpAmazonEventBridgeClient.EntryByteSize(baseEntry);
        var exactOk = baseEntry with { Detail = "{\"p\":\"" + new string('A', pad) + "\"}" };
        Assert.Equal(262_144, GcpAmazonEventBridgeClient.EntryByteSize(exactOk));

        var okOut = await client.PutEventsAsync([exactOk]);
        Assert.Equal(0, okOut.FailedEntryCount);
        using var doc = JsonDocument.Parse(transport.Published[0].Data.ToByteArray());
        Assert.Equal("0", doc.RootElement.GetProperty("version").GetString());

        var over = baseEntry with { Detail = "{\"p\":\"" + new string('A', pad + 1) + "\"}" };
        await Assert.ThrowsAsync<ValidationException>(() => client.PutEventsAsync([over]));
        await Assert.ThrowsAsync<ValidationException>(() => client.PutEventsAsync([]));
        await Assert.ThrowsAsync<ValidationException>(() =>
            client.PutEventsAsync(Enumerable.Range(0, 11).Select(_ => new EventBridgePutEventsRequestEntry("s", "t", "{}")).ToList()));

        var partial = await client.PutEventsAsync([
            new EventBridgePutEventsRequestEntry("com.acme.ok", "Good", "{\"ok\":true}"),
            new EventBridgePutEventsRequestEntry("com.acme.bad", "Bad", "NOT_JSON"),
            new EventBridgePutEventsRequestEntry("", "MissingSource", "{\"x\":1}"),
        ]);
        Assert.Equal(2, partial.FailedEntryCount);
        Assert.Null(partial.Entries[0].ErrorCode);
        Assert.Equal("MalformedDetail", partial.Entries[1].ErrorCode);
        Assert.Equal("InvalidArgument", partial.Entries[2].ErrorCode);

        Assert.True(client.TestEventPattern(
            "{\"$or\":[{\"detail\":{\"amount\":[{\"numeric\":[\">=\",10,\"<\",50]}],\"ip\":[{\"cidr\":\"10.0.0.0/8\"}],\"env\":[{\"anything-but\":[\"dev\"]}]}},{\"detail\":{\"vip\":[true]}}]}",
            "{\"detail\":{\"amount\":25,\"ip\":\"10.1.2.3\",\"env\":\"prod\"}}"));
        Assert.False(client.TestEventPattern(
            "{\"detail\":{\"coupon\":[{\"exists\":false}]}}",
            "{\"detail\":{\"coupon\":\"SAVE\"}}"));

        Assert.Throws<InvalidEventPatternException>(() => client.TestEventPattern("{bad", "{}"));
        Assert.Throws<InvalidEventPatternException>(() =>
            client.TestEventPattern("{\"detail\":{\"x\":[{\"bogus-op\":1}]}}", "{\"detail\":{\"x\":1}}"));
        Assert.Throws<InvalidEventPatternException>(() =>
            client.TestEventPattern("{\"detail\":{\"x\":[{\"numeric\":[\"==\",\"bad\"]}]}}", "{\"detail\":{\"x\":1}}"));
        Assert.Throws<InvalidEventPatternException>(() =>
            client.TestEventPattern("{\"detail\":{\"x\":[{\"numeric\":[\"=\",1e309]}]}}", "{\"detail\":{\"x\":1}}"));
        Assert.Throws<InvalidEventPatternException>(() =>
            client.TestEventPattern("{\"detail\":{\"x\":[{\"numeric\":[\">\",0,\"<\",1e309]}]}}", "{\"detail\":{\"x\":1}}"));

        Assert.Equal("default", (await client.DescribeEventBusAsync("default")).Name);
        await Assert.ThrowsAsync<ResourceNotFoundException>(() => client.DescribeEventBusAsync("missing-bus"));

        transport.NextException = new RpcException(new Status(StatusCode.Unavailable, "down"));
        await Assert.ThrowsAsync<TransientServiceException>(() =>
            client.PutEventsAsync([new EventBridgePutEventsRequestEntry("s", "t", "{}")]));
    }

    [Fact]
    public void UnicodeCaseFoldingAndIpv4MappedIpv6Cidr()
    {
        // Kelvin sign U+212A <-> 'k' case-folding parity across all ignore-case operators
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"v\":[{\"prefix\":{\"equals-ignore-case\":\"\\u212A\"}}]}}",
            "{\"detail\":{\"v\":\"k12\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"v\":[{\"prefix\":{\"equals-ignore-case\":\"k\"}}]}}",
            "{\"detail\":{\"v\":\"\\u212A12\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"v\":[{\"suffix\":{\"equals-ignore-case\":\"\\u212A\"}}]}}",
            "{\"detail\":{\"v\":\"12k\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"v\":[{\"suffix\":{\"equals-ignore-case\":\"k\"}}]}}",
            "{\"detail\":{\"v\":\"12\\u212A\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"v\":[{\"equals-ignore-case\":\"\\u212A\"}]}}",
            "{\"detail\":{\"v\":\"k\"}}"));
        Assert.False(EventPatternMatcher.Matches(
            "{\"detail\":{\"v\":[{\"anything-but\":{\"equals-ignore-case\":\"\\u212A\"}}]}}",
            "{\"detail\":{\"v\":\"k\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"v\":[{\"anything-but\":{\"equals-ignore-case\":\"\\u212A\"}}]}}",
            "{\"detail\":{\"v\":\"x\"}}"));

        // IPv4-mapped IPv6 CIDR sanity
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:192.0.2.0/120\"}]}}",
            "{\"detail\":{\"ip\":\"::ffff:192.0.2.1\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:192.0.2.0/120\"}]}}",
            "{\"detail\":{\"ip\":\"::ffff:c000:0201\"}}"));
        Assert.False(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:192.0.2.0/120\"}]}}",
            "{\"detail\":{\"ip\":\"::ffff:192.0.3.1\"}}"));
        Assert.False(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:192.0.2.0/120\"}]}}",
            "{\"detail\":{\"ip\":\"192.0.2.1\"}}"));

        // Exact net/netip CIDR parity checks
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"::ffff:0:0/96\"}]}}",
            "{\"detail\":{\"ip\":\"::ffff:192.0.2.1\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"::/0\"}]}}",
            "{\"detail\":{\"ip\":\"2001:db8::1\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"64:ff9b::/96\"}]}}",
            "{\"detail\":{\"ip\":\"64:ff9b::192.0.2.1\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"64:ff9b::/96\"}]}}",
            "{\"detail\":{\"ip\":\"64:ff9b::c000:0201\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"0.0.0.0/0\"}]}}",
            "{\"detail\":{\"ip\":\"10.0.0.1\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"192.0.2.1/32\"}]}}",
            "{\"detail\":{\"ip\":\"192.0.2.1\"}}"));
        Assert.True(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"2001:db8::1/128\"}]}}",
            "{\"detail\":{\"ip\":\"2001:db8::1\"}}"));

        Assert.False(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"fe80::/64\"}]}}",
            "{\"detail\":{\"ip\":\"fe80::1%eth0\"}}"));
        Assert.False(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"8.0.0.0/8\"}]}}",
            "{\"detail\":{\"ip\":\"010.0.0.1\"}}"));
        Assert.False(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"10.0.0.0/8\"}]}}",
            "{\"detail\":{\"ip\":\"010.0.0.1\"}}"));
        Assert.False(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"10.0.0.0/8\"}]}}",
            "{\"detail\":{\"ip\":\"10.1\"}}"));
        Assert.False(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"0.0.0.0/8\"}]}}",
            "{\"detail\":{\"ip\":\"12345\"}}"));
        Assert.False(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"10.0.0.0/8\"}]}}",
            "{\"detail\":{\"ip\":\"::ffff:10.1.2.3\"}}"));
        Assert.False(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"::/0\"}]}}",
            "{\"detail\":{\"ip\":\"10.0.0.1\"}}"));
        Assert.False(EventPatternMatcher.Matches(
            "{\"detail\":{\"ip\":[{\"cidr\":\"0.0.0.0/0\"}]}}",
            "{\"detail\":{\"ip\":\"::1\"}}"));

        string[] badCidrs =
        [
            "::ffff:192.0.2.0/129",
            ":::/64",
            "1::2::3/64",
            "1:2:3:4:5:6:7::8/64",
            "fe80::1%eth0/64",
            "localhost/32",
            "192.0.2.1",
            "192.0.2.0/+24",
            "010.0.0.0/8",
            "12345/32",
            "10.1/16",
            "10.0.0.0/08",
            "10.0.0.0/00",
            "192.0.2.0/255.255.255.0",
        ];
        foreach (var badCidr in badCidrs)
        {
            Assert.Throws<InvalidEventPatternException>(() =>
                EventPatternMatcher.Validate($"{{\"detail\":{{\"ip\":[{{\"cidr\":\"{badCidr}\"}}]}}}}"));
        }
    }
}
