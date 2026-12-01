using System.Text;
using System.Text.Json;
using Xunit;

namespace CloudMigrationBridges.Aws.SqsSns.Tests;

public class SnsQueryParityTests
{
    private static string FindRepoRoot()
    {
        var cur = new DirectoryInfo(AppContext.BaseDirectory);
        while (cur is not null)
        {
            if (Directory.Exists(Path.Combine(cur.FullName, "conformance")) &&
                Directory.Exists(Path.Combine(cur.FullName, "sdks")))
            {
                return cur.FullName;
            }
            cur = cur.Parent;
        }
        throw new InvalidOperationException("Could not locate repository root from " + AppContext.BaseDirectory);
    }

    private static Dictionary<string, string> EncodePubSubAttributes(IReadOnlyDictionary<string, SqsMessageAttributeValue> attrs)
    {
        var outMap = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (k, v) in attrs)
        {
            var dt = string.IsNullOrEmpty(v.DataType) ? "String" : v.DataType;
            outMap[$"_t.{k}"] = dt;
            outMap[k] = v.StringValue ?? "";
        }
        return outMap;
    }

    private sealed record PsTok(string Kind, string Lit);

    private static List<PsTok> TokenizePubSubFilter(string expr)
    {
        var outList = new List<PsTok>();
        int i = 0, n = expr.Length;
        while (i < n)
        {
            char c = expr[i];
            if (char.IsWhiteSpace(c)) { i++; continue; }
            if (c is '(' or ')' or ',' or ':' or '.' or '=')
            {
                outList.Add(new PsTok(c.ToString(), c.ToString()));
                i++;
                continue;
            }
            if (i + 1 < n && expr[i] == '!' && expr[i + 1] == '=')
            {
                outList.Add(new PsTok("!=", "!="));
                i += 2;
                continue;
            }
            if (c == '"')
            {
                int j = i + 1;
                bool esc = false;
                while (j < n)
                {
                    char ch = expr[j];
                    if (esc) { esc = false; j++; continue; }
                    if (ch == '\\') { esc = true; j++; continue; }
                    if (ch == '"') { j++; break; }
                    j++;
                }
                var unq = JsonSerializer.Deserialize<string>(expr[i..j]) ?? "";
                outList.Add(new PsTok("STR", unq));
                i = j;
                continue;
            }
            if (char.IsLetterOrDigit(c) || c is '_' or '-')
            {
                int start = i;
                while (i < n && (char.IsLetterOrDigit(expr[i]) || expr[i] is '_' or '-')) i++;
                outList.Add(new PsTok("ID", expr[start..i]));
                continue;
            }
            throw new InvalidOperationException($"Unexpected char '{c}' at {i}");
        }
        outList.Add(new PsTok("EOF", ""));
        return outList;
    }

    private sealed class PsParser(List<PsTok> toks)
    {
        private int _pos;

        private PsTok Peek() => _pos < toks.Count ? toks[_pos] : new PsTok("EOF", "");

        private PsTok Next()
        {
            var t = Peek();
            if (_pos < toks.Count - 1) _pos++;
            return t;
        }

        public Func<Dictionary<string, string>, bool> Parse()
        {
            var fn = ParseOr();
            Assert.Equal("EOF", Peek().Kind);
            return fn;
        }

        private Func<Dictionary<string, string>, bool> ParseOr()
        {
            var left = ParseAnd();
            while (Peek() is { Kind: "ID", Lit: "OR" })
            {
                Next();
                var right = ParseAnd();
                var prev = left;
                left = a => prev(a) || right(a);
            }
            return left;
        }

        private Func<Dictionary<string, string>, bool> ParseAnd()
        {
            var left = ParseNot();
            while (Peek() is { Kind: "ID", Lit: "AND" })
            {
                Next();
                var right = ParseNot();
                var prev = left;
                left = a => prev(a) && right(a);
            }
            return left;
        }

        private Func<Dictionary<string, string>, bool> ParseNot()
        {
            if (Peek() is { Kind: "ID", Lit: "NOT" })
            {
                Next();
                var inner = ParseNot();
                return a => !inner(a);
            }
            return ParsePrimary();
        }

        private Func<Dictionary<string, string>, bool> ParsePrimary()
        {
            var t = Peek();
            if (t.Kind == "(")
            {
                Next();
                var inner = ParseOr();
                Assert.Equal(")", Next().Kind);
                return inner;
            }
            if (t is { Kind: "ID", Lit: "hasPrefix" })
            {
                Next();
                Assert.Equal("(", Next().Kind);
                Assert.Equal("attributes", Next().Lit);
                Assert.Equal(".", Next().Kind);
                var kt = Next();
                Assert.Equal(",", Next().Kind);
                var st = Next();
                Assert.Equal(")", Next().Kind);
                return a => a.TryGetValue(kt.Lit, out var val) && val.StartsWith(st.Lit, StringComparison.Ordinal);
            }
            if (t is { Kind: "ID", Lit: "attributes" })
            {
                Next();
                var sep = Next();
                if (sep.Kind == ":")
                {
                    var kt = Next();
                    return a => a.ContainsKey(kt.Lit);
                }
                if (sep.Kind == ".")
                {
                    var kt = Next();
                    var op = Next();
                    var st = Next();
                    if (op.Kind == "=") return a => a.TryGetValue(kt.Lit, out var val) && val == st.Lit;
                    if (op.Kind == "!=") return a => a.TryGetValue(kt.Lit, out var val) && val != st.Lit;
                }
            }
            throw new InvalidOperationException($"Unexpected token {t}");
        }
    }

    private static bool EvalPubSubFilter(string expr, Dictionary<string, string> psAttrs)
    {
        if (string.IsNullOrWhiteSpace(expr)) return true;
        return new PsParser(TokenizePubSubFilter(expr)).Parse()(psAttrs);
    }

    [Fact]
    public async Task SnsFilterGoldenParityAndCompilePubSubSoundnessAsync()
    {
        var goldenPath = Path.Combine(
            FindRepoRoot(), "conformance", "vectors", "queries", "sns-eventbridge-pattern.golden.json");
        if (!File.Exists(goldenPath))
        {
            return;
        }
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(goldenPath));
        int executed = 0;
        foreach (var vec in doc.RootElement.GetProperty("vectors").EnumerateArray())
        {
            if (vec.GetProperty("subMode").GetString() != "sns-filter") continue;
            executed++;
            var vid = vec.GetProperty("id").GetString()!;
            var inp = vec.GetProperty("input");
            var polEl = inp.GetProperty("policy");
            string policyJson = polEl.ValueKind == JsonValueKind.String ? polEl.GetString()! : polEl.GetRawText();
            string scope = inp.TryGetProperty("scope", out var scEl) && scEl.ValueKind == JsonValueKind.String
                ? scEl.GetString()!
                : "MessageAttributes";
            string bodyStr = "";
            if (inp.TryGetProperty("messageBody", out var bodyEl) && bodyEl.ValueKind != JsonValueKind.Null)
            {
                bodyStr = bodyEl.ValueKind == JsonValueKind.String ? bodyEl.GetString()! : bodyEl.GetRawText();
            }
            var attrs = new Dictionary<string, SqsMessageAttributeValue>(StringComparer.Ordinal);
            if (inp.TryGetProperty("messageAttributes", out var attrsEl) && attrsEl.ValueKind == JsonValueKind.Object)
            {
                foreach (var prop in attrsEl.EnumerateObject())
                {
                    if (prop.Value.ValueKind == JsonValueKind.Object)
                    {
                        var dt = prop.Value.TryGetProperty("DataType", out var dtEl) ? dtEl.GetString() ?? "String" : "String";
                        var sv = prop.Value.TryGetProperty("StringValue", out var svEl) ? svEl.GetString() ?? "" : "";
                        attrs[prop.Name] = new SqsMessageAttributeValue(dt, sv);
                    }
                    else if (prop.Value.ValueKind == JsonValueKind.String)
                    {
                        attrs[prop.Name] = SqsMessageAttributeValue.FromString(prop.Value.GetString() ?? "");
                    }
                    else
                    {
                        attrs[prop.Name] = SqsMessageAttributeValue.FromNumber(prop.Value.GetRawText());
                    }
                }
            }

            bool got = SnsFilterPolicy.MatchesFilterPolicy(policyJson, attrs, bodyStr, scope);
            bool want = vec.GetProperty("expected").GetProperty("matched").GetBoolean();
            Assert.True(got == want, $"[{vid}] policy={policyJson} got={got} want={want}");

            var compiled = SnsFilterPolicy.CompilePubSubFilter(policyJson, scope);
            if (!string.IsNullOrEmpty(compiled))
            {
                Assert.True(Encoding.UTF8.GetByteCount(compiled) <= 256);
                bool psMatch = EvalPubSubFilter(compiled, EncodePubSubAttributes(attrs));
                Assert.False(got && !psMatch, $"[{vid}] soundness violation: {compiled}");
            }
        }
        Assert.Equal(100, executed);

        // Explicit checks for wildcard, anything-but wildcard, exists, key quoting, numeric, >256B
        Assert.True(SnsFilterPolicy.MatchesFilterPolicy(
            "{\"event\":[{\"wildcard\":\"order.*.created\"}],\"sku\":[{\"anything-but\":{\"wildcard\":\"test-*\"}}]}",
            new Dictionary<string, SqsMessageAttributeValue>
            {
                ["event"] = SqsMessageAttributeValue.FromString("order.eu.created"),
                ["sku"] = SqsMessageAttributeValue.FromString("prod-123"),
            }));
        Assert.False(SnsFilterPolicy.MatchesFilterPolicy(
            "{\"sku\":[{\"anything-but\":{\"wildcard\":\"test-*\"}}]}",
            new Dictionary<string, SqsMessageAttributeValue>
            {
                ["sku"] = SqsMessageAttributeValue.FromString("test-999"),
            }));
        Assert.Equal("", SnsFilterPolicy.CompilePubSubFilter("{\"price\":[10]}"));
        Assert.Equal(
            "attributes:\"my-key\" AND ((attributes:status AND attributes.status != \"closed\") OR attributes.\"_t.status\" = \"String.Array\")",
            SnsFilterPolicy.CompilePubSubFilter("{\"my-key\":[{\"exists\":true}],\"status\":[{\"anything-but\":[\"closed\"]}]}"));
        Assert.Equal("", SnsFilterPolicy.CompilePubSubFilter($"{{\"k\":[\"{new string('a', 250)}\"]}}"));
    }
}
