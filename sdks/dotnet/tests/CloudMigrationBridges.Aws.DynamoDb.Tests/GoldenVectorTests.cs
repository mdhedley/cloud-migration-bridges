using System.Text.Json;
using CloudMigrationBridges.Aws.DynamoDb;
using CloudMigrationBridges.Core;
using Xunit;

namespace CloudMigrationBridges.Aws.DynamoDb.Tests;

public sealed class GoldenVectorTests
{
    private static JsonDocument LoadVectors()
    {
        var cur = new DirectoryInfo(AppContext.BaseDirectory);
        for (int i = 0; i < 10 && cur is not null; i++, cur = cur.Parent)
        {
            var candidate = Path.Combine(cur.FullName, "conformance", "vectors", "tier-a", "aws-dynamodb.golden.json");
            if (File.Exists(candidate))
            {
                return JsonDocument.Parse(File.ReadAllText(candidate));
            }
        }
        throw new FileNotFoundException("aws-dynamodb.golden.json not found");
    }

    private static DynamoAttributeValue FromJsonElement(JsonElement el)
    {
        if (el.TryGetProperty("S", out var s)) return DynamoAttributeValue.FromS(s.GetString()!);
        if (el.TryGetProperty("N", out var n)) return DynamoAttributeValue.FromN(n.GetString()!);
        if (el.TryGetProperty("B", out var b)) return DynamoAttributeValue.FromB(Convert.FromBase64String(b.GetString()!));
        if (el.TryGetProperty("BOOL", out var bo)) return DynamoAttributeValue.FromBool(bo.GetBoolean());
        if (el.TryGetProperty("NULL", out var nu)) return DynamoAttributeValue.FromNull(nu.GetBoolean());
        if (el.TryGetProperty("L", out var l)) return DynamoAttributeValue.FromL(l.EnumerateArray().Select(FromJsonElement));
        if (el.TryGetProperty("M", out var m))
        {
            var dict = m.EnumerateObject().ToDictionary(p => p.Name, p => FromJsonElement(p.Value));
            return DynamoAttributeValue.FromM(dict);
        }
        if (el.TryGetProperty("SS", out var ss)) return DynamoAttributeValue.FromSs(ss.EnumerateArray().Select(x => x.GetString()!));
        if (el.TryGetProperty("NS", out var ns)) return DynamoAttributeValue.FromNs(ns.EnumerateArray().Select(x => x.GetString()!));
        if (el.TryGetProperty("BS", out var bs)) return DynamoAttributeValue.FromBs(bs.EnumerateArray().Select(x => Convert.FromBase64String(x.GetString()!)));
        throw new ValidationException("Unsupported AttributeValue JSON");
    }

    private static Dictionary<string, DynamoAttributeValue> ParseItem(JsonElement itemEl)
    {
        var outMap = new Dictionary<string, DynamoAttributeValue>(StringComparer.Ordinal);
        foreach (var prop in itemEl.EnumerateObject())
        {
            outMap[prop.Name] = FromJsonElement(prop.Value);
        }
        return outMap;
    }

    private static string CanonicalWireJson(IReadOnlyDictionary<string, DynamoAttributeValue> item)
    {
        var sorted = new SortedDictionary<string, Dictionary<string, object?>>(StringComparer.Ordinal);
        foreach (var (k, v) in item)
        {
            sorted[k] = v.ToWireMap();
        }
        return JsonSerializer.Serialize(sorted);
    }

    [Fact]
    public void TierAGoldenVectors()
    {
        using var doc = LoadVectors();
        var root = doc.RootElement;
        Assert.Equal("tier-a.vectors.v1", root.GetProperty("schemaVersion").GetString());
        Assert.Equal("aws-dynamodb", root.GetProperty("bridgeId").GetString());

        foreach (var c in root.GetProperty("docKeyEncoding").EnumerateArray())
        {
            string input = c.GetProperty("input").GetString()!;
            Assert.Equal(c.GetProperty("isPlainSafe").GetBoolean(), DynamoDbCodec.IsPlainSafeKey(input));
            Assert.Equal(c.GetProperty("expectedDocKey").GetString()!, DynamoDbCodec.EncodeDocKeyComponent(input));
            Assert.Equal(c.GetProperty("expectedOrderedKey").GetString()!, DynamoDbCodec.EncodeOrderedStringKey(input));
        }

        foreach (var c in root.GetProperty("encodeElen").EnumerateArray())
        {
            string input = c.GetProperty("input").GetString()!;
            if (c.GetProperty("expectError").GetBoolean())
            {
                Assert.Throws<ValidationException>(() => DynamoDbCodec.EncodeElen(input));
            }
            else
            {
                Assert.Equal(c.GetProperty("expected").GetString()!, DynamoDbCodec.EncodeElen(input));
            }
        }

        var rt = root.GetProperty("itemBilingualRoundTrip");
        var item = ParseItem(rt.GetProperty("item"));
        DynamoDbCodec.ValidateItemSize(item, true);
        string expectedJson = CanonicalWireJson(item);

        foreach (var modeEl in rt.GetProperty("modes").EnumerateArray())
        {
            var mode = modeEl.GetString()! switch
            {
                "BILINGUAL_NATIVE" => SchemaMode.BilingualNative,
                "STRICT_ENVELOPE" => SchemaMode.StrictEnvelope,
                var other => throw new InvalidOperationException($"Unknown mode {other}"),
            };
            var fields = DynamoDbCodec.ItemToDocumentFields(item, mode, true);
            var restored = DynamoDbCodec.DocumentFieldsToItem(fields);
            Assert.Equal(expectedJson, CanonicalWireJson(restored));
        }

        foreach (var c in rt.GetProperty("invalidItems").EnumerateArray())
        {
            var badItem = ParseItem(c.GetProperty("item"));
            Assert.Throws<ValidationException>(() => DynamoDbCodec.ValidateItemSize(badItem, true));
        }

        foreach (var c in root.GetProperty("staleMetaCases").EnumerateArray())
        {
            var fields = (Dictionary<string, object?>)NormalizeJsonNode(c.GetProperty("fields"))!;
            var expected = ParseItem(c.GetProperty("expectedItem"));
            var got = DynamoDbCodec.DocumentFieldsToItem(fields);
            Assert.Equal(CanonicalWireJson(expected), CanonicalWireJson(got));
        }

        foreach (var c in root.GetProperty("setDedupCases").EnumerateArray())
        {
            var inItem = ParseItem(c.GetProperty("inputItem"));
            var expected = ParseItem(c.GetProperty("expectedItem"));
            var fields = DynamoDbCodec.ItemToDocumentFields(inItem, SchemaMode.BilingualNative, true);
            var got = DynamoDbCodec.DocumentFieldsToItem(fields);
            Assert.Equal(CanonicalWireJson(expected), CanonicalWireJson(got));
        }

        foreach (var c in root.GetProperty("floatFormattingCases").EnumerateArray())
        {
            double val = c.GetProperty("value").GetDouble();
            string expected = c.GetProperty("expected").GetString()!;
            Assert.Equal(expected, DynamoDbCodec.FormatFloatGoG(val));
            var got = DynamoDbCodec.DocumentFieldsToItem(new Dictionary<string, object?> { ["v"] = val });
            Assert.Equal(expected, got["v"].N);
        }

        var fltItem = ParseItem(root.GetProperty("floatRoundTripItem"));
        var fltFields = DynamoDbCodec.ItemToDocumentFields(fltItem, SchemaMode.BilingualNative, true);
        var fltRestored = DynamoDbCodec.DocumentFieldsToItem(fltFields);
        Assert.Equal(CanonicalWireJson(fltItem), CanonicalWireJson(fltRestored));

        foreach (var c in root.GetProperty("metaPathEscapingCases").EnumerateArray())
        {
            var escItem = ParseItem(c.GetProperty("item"));
            var escFields = DynamoDbCodec.ItemToDocumentFields(escItem, SchemaMode.BilingualNative, true);
            Assert.True(escFields.TryGetValue(DynamoDbCodec.DdbMetaField, out var gotMetaObj));
            var expectedMeta = CanonicalJsonElement(c.GetProperty("expectedMeta"));
            var actualMeta = CanonicalJsonElement(JsonSerializer.SerializeToElement(gotMetaObj));
            Assert.Equal(expectedMeta, actualMeta);
            var escRestored = DynamoDbCodec.DocumentFieldsToItem(escFields);
            Assert.Equal(CanonicalWireJson(escItem), CanonicalWireJson(escRestored));
            if (c.TryGetProperty("stage1Fields", out var stage1El))
            {
                var stage1Fields = (Dictionary<string, object?>)NormalizeJsonNode(stage1El)!;
                var decodedStage1 = DynamoDbCodec.DocumentFieldsToItem(stage1Fields);
                Assert.Equal(CanonicalWireJson(escItem), CanonicalWireJson(decodedStage1));
            }
        }
    }

    private static string CanonicalJsonElement(JsonElement el) => el.ValueKind switch
    {
        JsonValueKind.Object => "{" + string.Join(",", el.EnumerateObject()
            .OrderBy(p => p.Name, StringComparer.Ordinal)
            .Select(p => JsonSerializer.Serialize(p.Name) + ":" + CanonicalJsonElement(p.Value))) + "}",
        JsonValueKind.Array => "[" + string.Join(",", el.EnumerateArray().Select(CanonicalJsonElement)) + "]",
        _ => el.GetRawText(),
    };

    private static object? NormalizeJsonNode(JsonElement el) => el.ValueKind switch
    {
        JsonValueKind.Null or JsonValueKind.Undefined => null,
        JsonValueKind.True => true,
        JsonValueKind.False => false,
        JsonValueKind.Number => el.TryGetInt64(out long l) ? (object)l : el.GetDouble(),
        JsonValueKind.String => el.GetString(),
        JsonValueKind.Array => el.EnumerateArray().Select(NormalizeJsonNode).ToList(),
        JsonValueKind.Object => el.EnumerateObject().ToDictionary(p => p.Name, p => NormalizeJsonNode(p.Value), StringComparer.Ordinal),
        _ => el.ToString(),
    };
}
