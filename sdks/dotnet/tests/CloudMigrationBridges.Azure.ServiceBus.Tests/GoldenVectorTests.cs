using System.Text;
using System.Text.Json;
using CloudMigrationBridges.Azure.ServiceBus;
using Xunit;

namespace CloudMigrationBridges.Azure.ServiceBus.Tests;

public sealed class GoldenVectorTests
{
    private static JsonDocument LoadVectors()
    {
        var cur = new DirectoryInfo(AppContext.BaseDirectory);
        for (int i = 0; i < 10 && cur is not null; i++, cur = cur.Parent)
        {
            var candidate = Path.Combine(cur.FullName, "conformance", "vectors", "tier-a", "azure-servicebus-queues.golden.json");
            if (File.Exists(candidate))
            {
                return JsonDocument.Parse(File.ReadAllText(candidate));
            }
        }
        throw new FileNotFoundException("azure-servicebus-queues.golden.json not found");
    }

    private static object? JsonScalar(JsonElement el) => el.ValueKind switch
    {
        JsonValueKind.Null => null,
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.Number when el.TryGetInt64(out long l) => l,
        JsonValueKind.Number => el.GetDouble(),
        JsonValueKind.String => el.GetString()!,
        _ => el.ToString(),
    };

    private static ServiceBusMessage ToMessage(JsonElement msgEl)
    {
        string? msgId = msgEl.TryGetProperty("messageId", out var pMid) ? pMid.GetString() : null;
        string? subject = msgEl.TryGetProperty("subject", out var pSubj) ? pSubj.GetString() : null;
        string? contentType = msgEl.TryGetProperty("contentType", out var pCt) ? pCt.GetString() : null;
        string? correlationId = msgEl.TryGetProperty("correlationId", out var pCid) ? pCid.GetString() : null;
        string? sessionId = msgEl.TryGetProperty("sessionId", out var pSid) ? pSid.GetString() : null;
        string? replyTo = msgEl.TryGetProperty("replyTo", out var pRt) ? pRt.GetString() : null;
        string? to = msgEl.TryGetProperty("to", out var pTo) ? pTo.GetString() : null;

        Dictionary<string, object>? appProps = null;
        if (msgEl.TryGetProperty("appProperties", out var apEl) && apEl.ValueKind == JsonValueKind.Object)
        {
            appProps = new Dictionary<string, object>(StringComparer.Ordinal);
            foreach (var prop in apEl.EnumerateObject())
            {
                object? val = JsonScalar(prop.Value);
                if (val is not null)
                {
                    appProps[prop.Name] = val;
                }
            }
        }

        return new ServiceBusMessage(
            Encoding.UTF8.GetBytes("golden"),
            MessageId: msgId,
            Subject: subject,
            ContentType: contentType,
            CorrelationId: correlationId,
            SessionId: sessionId,
            ReplyTo: replyTo,
            To: to,
            ApplicationProperties: appProps);
    }

    [Fact]
    public void TierAGoldenVectors()
    {
        using var doc = LoadVectors();
        var root = doc.RootElement;
        Assert.Equal("tier-a.vectors.v1", root.GetProperty("schemaVersion").GetString());
        Assert.Equal("azure-servicebus-queues", root.GetProperty("bridgeId").GetString());

        var guidNode = root.GetProperty("dotnetGuid");
        foreach (var c in guidNode.GetProperty("roundTrip").EnumerateArray())
        {
            var guid = Guid.Parse(c.GetProperty("uuid").GetString()!);
            byte[] bytes = DotNetGuidCodec.ToMixedEndianBytes(guid);
            Assert.Equal(c.GetProperty("expectedHex").GetString()!, Convert.ToHexString(bytes).ToLowerInvariant());
            Assert.Equal(guid, DotNetGuidCodec.FromMixedEndianBytes(bytes));
        }

        foreach (var c in guidNode.GetProperty("invalidBytesHex").EnumerateArray())
        {
            byte[] bad = Convert.FromHexString(c.GetProperty("hex").GetString()!);
            Assert.Throws<ArgumentException>(() => DotNetGuidCodec.FromMixedEndianBytes(bad));
        }

        var sqlFilter = root.GetProperty("sqlFilter");
        var filterMsg = ToMessage(sqlFilter.GetProperty("message"));
        foreach (var c in sqlFilter.GetProperty("cases").EnumerateArray())
        {
            Assert.Equal(
                c.GetProperty("expected").GetBoolean(),
                ServiceBusRuleEvaluator.MatchesSqlFilter(c.GetProperty("expr").GetString()!, filterMsg));
        }

        foreach (var c in root.GetProperty("sqlAction").GetProperty("cases").EnumerateArray())
        {
            string action = c.GetProperty("action").GetString()!;
            var msg = ToMessage(c.GetProperty("message"));
            if (c.GetProperty("expectError").GetBoolean())
            {
                Assert.Throws<InvalidArgumentException>(() => ServiceBusRuleEvaluator.ApplyRuleAction(action, msg));
                continue;
            }
            var updated = ServiceBusRuleEvaluator.ApplyRuleAction(action, msg);
            Assert.NotNull(updated.ApplicationProperties);
            foreach (var prop in c.GetProperty("expectedAppProperties").EnumerateObject())
            {
                Assert.True(updated.ApplicationProperties!.TryGetValue(prop.Name, out object? got), $"Missing {prop.Name}");
                Assert.Equal(JsonScalar(prop.Value), got);
            }
            if (c.TryGetProperty("removedKeys", out var removed))
            {
                foreach (var rk in removed.EnumerateArray())
                {
                    Assert.False(updated.ApplicationProperties!.ContainsKey(rk.GetString()!));
                }
            }
            if (c.TryGetProperty("expectedSubject", out var expSubj))
            {
                Assert.Equal(expSubj.GetString()!, updated.Subject);
            }
        }

        foreach (var c in root.GetProperty("reservedApplicationProperties").EnumerateArray())
        {
            Assert.Equal(
                c.GetProperty("isReserved").GetBoolean(),
                ServiceBusClient.IsReservedApplicationProperty(c.GetProperty("key").GetString()!));
        }
    }
}
