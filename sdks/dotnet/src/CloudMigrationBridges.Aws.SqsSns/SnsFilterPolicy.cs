using CloudMigrationBridges.Core;

namespace CloudMigrationBridges.Aws.SqsSns;

public static class SnsFilterPolicy
{
    public const int MaxPubSubFilterBytes = 256;

    public static bool MatchesFilterPolicy(
        string? policyJson,
        IReadOnlyDictionary<string, SqsMessageAttributeValue>? attributes = null,
        string body = "",
        string scope = "MessageAttributes")
    {
        if (string.IsNullOrWhiteSpace(policyJson))
        {
            return true;
        }

        var fields = new List<BatchField>(5)
        {
            new("op", BatchValue.FromString("match")),
            new("policy", BatchValue.FromString(policyJson)),
            new("scope", BatchValue.FromString(string.IsNullOrEmpty(scope) ? "MessageAttributes" : scope)),
        };
        if (!string.IsNullOrEmpty(body))
        {
            fields.Add(new("body", BatchValue.FromString(body)));
        }
        if (attributes is { Count: > 0 })
        {
            var attrFields = new List<BatchField>(attributes.Count);
            foreach (var (k, v) in attributes)
            {
                var entry = new List<BatchField>(3)
                {
                    new("DataType", BatchValue.FromString(string.IsNullOrEmpty(v.DataType) ? "String" : v.DataType)),
                };
                if (v.StringValue is not null)
                {
                    entry.Add(new("StringValue", BatchValue.FromString(v.StringValue)));
                }
                if (v.BinaryValue is not null)
                {
                    entry.Add(new("BinaryValue", BatchValue.FromBytes(v.BinaryValue)));
                }
                attrFields.Add(new(k, BatchValue.FromObject(entry)));
            }
            fields.Add(new("attributes", BatchValue.FromObject(attrFields)));
        }

        try
        {
            return BridgeQueryKernel.Shared.EvalSnsFilterMatch(BatchValue.FromObject(fields));
        }
        catch (BridgeQueryException)
        {
            return false;
        }
    }

    public static string CompilePubSubFilter(string? policyJson, string scope = "MessageAttributes")
    {
        if (string.IsNullOrWhiteSpace(policyJson))
        {
            return string.Empty;
        }

        var req = BatchValue.FromObject([
            new("op", BatchValue.FromString("compile")),
            new("policy", BatchValue.FromString(policyJson)),
            new("scope", BatchValue.FromString(string.IsNullOrEmpty(scope) ? "MessageAttributes" : scope)),
        ]);

        try
        {
            var res = BridgeQueryKernel.Shared.CompileSnsFilter(req);
            return res.Ok ? res.Compiled : string.Empty;
        }
        catch (BridgeQueryException)
        {
            return string.Empty;
        }
    }
}
