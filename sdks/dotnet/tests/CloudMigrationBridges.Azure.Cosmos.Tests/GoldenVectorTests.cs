using System.Text.Json;
using CloudMigrationBridges.Azure.Cosmos;
using Xunit;

namespace CloudMigrationBridges.Azure.Cosmos.Tests;

public sealed class GoldenVectorTests
{
    private static JsonDocument LoadVectors()
    {
        var cur = new DirectoryInfo(AppContext.BaseDirectory);
        for (int i = 0; i < 10 && cur is not null; i++, cur = cur.Parent)
        {
            var candidate = Path.Combine(cur.FullName, "conformance", "vectors", "tier-a", "azure-cosmos-nosql.golden.json");
            if (File.Exists(candidate))
            {
                return JsonDocument.Parse(File.ReadAllText(candidate));
            }
        }
        throw new FileNotFoundException("azure-cosmos-nosql.golden.json not found");
    }

    [Fact]
    public void TierAGoldenVectors()
    {
        using var doc = LoadVectors();
        var root = doc.RootElement;
        Assert.Equal("tier-a.vectors.v1", root.GetProperty("schemaVersion").GetString());
        Assert.Equal("azure-cosmos-nosql", root.GetProperty("bridgeId").GetString());

        foreach (var c in root.GetProperty("docKeyEncoding").EnumerateArray())
        {
            string pk = c.GetProperty("partitionKey").GetString()!;
            string itemId = c.GetProperty("itemId").GetString()!;
            Assert.Equal(c.GetProperty("pkIsPlainSafe").GetBoolean(), CosmosCodec.IsPlainSafeKey(pk));
            Assert.Equal(c.GetProperty("pkDocKey").GetString()!, CosmosCodec.EncodeDocKeyComponent(pk));
            Assert.Equal(c.GetProperty("pkOrderedKey").GetString()!, CosmosCodec.EncodeOrderedStringKey(pk));
            Assert.Equal(c.GetProperty("expectedCosmosDocId").GetString()!, CosmosCodec.CosmosDocId(pk, itemId));
        }

        var etagNode = root.GetProperty("etag");
        foreach (var c in etagNode.GetProperty("roundTrip").EnumerateArray())
        {
            long tsNs = c.GetProperty("tsNs").GetInt64();
            string etag = CosmosCodec.FormatCosmosEtag(tsNs);
            Assert.Equal(c.GetProperty("expectedEtag").GetString()!, etag);
            Assert.Equal(tsNs, CosmosCodec.ParseCosmosEtag(etag));
            Assert.Equal(tsNs, CosmosCodec.ParseCosmosEtag(c.GetProperty("weakEtag").GetString()!));
        }

        foreach (var c in etagNode.GetProperty("invalid").EnumerateArray())
        {
            string input = c.GetProperty("input").GetString()!;
            Assert.Throws<CosmosPreconditionFailedException>(() => CosmosCodec.ParseCosmosEtag(input));
        }

        foreach (var c in root.GetProperty("deterministicRid").EnumerateArray())
        {
            string dbId = c.GetProperty("databaseId").GetString()!;
            string collId = c.GetProperty("containerId").GetString()!;
            string docId = c.GetProperty("docId").GetString()!;
            var fields = CosmosCodec.DocumentFieldsToCosmosItem(
                new Dictionary<string, object?> { ["id"] = docId },
                dbId,
                collId,
                docId,
                1700000000123456789L);
            Assert.Equal(c.GetProperty("expectedStage1Rid").GetString()!, fields["_rid"]);
            Assert.Equal(24, ((string)fields["_rid"]!).Length);
        }

        foreach (var c in root.GetProperty("deterministicRidHierarchy").EnumerateArray())
        {
            var parts = c.GetProperty("parts").EnumerateArray().Select(p => p.GetString()!).ToArray();
            Assert.Equal(c.GetProperty("expectedRid").GetString()!, CosmosCodec.DeterministicRid(parts));
        }
    }
}
