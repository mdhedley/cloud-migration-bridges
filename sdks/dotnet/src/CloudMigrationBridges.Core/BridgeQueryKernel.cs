using System.Globalization;
using System.Text;

namespace CloudMigrationBridges.Core;

public sealed record ResidualBatchResult(
    bool HasIndices,
    int[] MatchedIndices,
    IReadOnlyList<BatchValue> Items);

public sealed record CompiledPubSubFilterResult(string Compiled, bool Ok);

/// <summary>
/// High-level typed wrapper over <see cref="KernelPool"/> implementing
/// <c>compile_query</c>, chunked projected <c>eval_residual_batch</c> with
/// <c>BRIDGE_MAX_RESIDUAL_SCAN_DOCS</c>, <c>eval_cosmos_patch</c>,
/// <c>eval_sns_filter</c>, and <c>eval_sb_sql_filter</c>.
/// </summary>
public sealed class BridgeQueryKernel
{
    public const string EnvMaxResidualScanDocs = "BRIDGE_MAX_RESIDUAL_SCAN_DOCS";
    public const int DefaultMaxResidualScanDocs = 10_000;
    public const int DefaultResidualChunkSize = 256;

    public static BridgeQueryKernel Shared { get; } = new(KernelPool.Shared);

    public KernelPool Pool { get; }

    public BridgeQueryKernel(KernelPool pool)
    {
        Pool = pool ?? throw new ArgumentNullException(nameof(pool));
    }

    public static int MaxResidualScanDocsFromEnv()
    {
        string? raw = Environment.GetEnvironmentVariable(EnvMaxResidualScanDocs);
        if (string.IsNullOrWhiteSpace(raw))
        {
            return DefaultMaxResidualScanDocs;
        }
        if (!int.TryParse(raw.Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out int n) || n < 0)
        {
            return DefaultMaxResidualScanDocs;
        }
        return n;
    }

    public static void EnforceResidualScanCeiling(int candidateCount, int? maxScanDocsOverride = null)
    {
        int limit = maxScanDocsOverride ?? MaxResidualScanDocsFromEnv();
        if (limit > 0 && candidateCount > limit)
        {
            throw new BridgeQueryException(
                400,
                "BadRequest",
                0,
                false,
                "bridge-semantic-strict",
                "invalid_argument",
                $"Query residual scan exceeded {EnvMaxResidualScanDocs} ({limit}); add a partition key or selective indexed predicate.");
        }
    }

    public QueryCompileResult CompileQuery(BatchValue request)
    {
        ArgumentNullException.ThrowIfNull(request);
        byte[] reqBytes = BatchCodec.EncodeValue(request);
        byte[] resp = Pool.Invoke(KernelOp.CompileQuery, reqBytes);
        return BatchCodec.DecodeCompileResult(resp);
    }

    public ResidualBatchResult EvalResidualBatch(BatchValue request)
    {
        ArgumentNullException.ThrowIfNull(request);
        byte[] reqBytes = BatchCodec.EncodeValue(request);
        byte[] resp = Pool.Invoke(KernelOp.EvalResidualBatch, reqBytes);
        if (resp.Length >= 2 && resp[0] == (byte)'Q' && resp[1] == (byte)'I')
        {
            return new ResidualBatchResult(true, BatchCodec.DecodeMatchedIndices(resp), Array.Empty<BatchValue>());
        }
        if (resp.Length >= 2 && resp[0] == (byte)'Q' && resp[1] == (byte)'B')
        {
            return new ResidualBatchResult(false, Array.Empty<int>(), BatchCodec.DecodeBatch(resp));
        }
        throw new FormatException("eval_residual_batch returned unknown binary frame header");
    }

    /// <summary>
    /// Evaluates a compiled filter/query over <paramref name="docs"/> using
    /// <see cref="EnvMaxResidualScanDocs"/> enforcement, <c>ReferencedFields</c> projection split,
    /// and 128-256 doc chunking when safe. Returns matched <see cref="BatchValue"/> items or
    /// projected/scalar/aggregate items.
    /// </summary>
    public IReadOnlyList<BatchValue> EvalProjectedResidualScan(
        string dialect,
        string query,
        QueryCompileResult compiled,
        IReadOnlyList<IReadOnlyDictionary<string, object?>> docs,
        IReadOnlyList<BatchField> extraRequestFields,
        Func<object?, BatchValue>? valueConverter = null,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        int chunkSize = DefaultResidualChunkSize,
        int? maxScanDocsOverride = null,
        bool canChunk = true)
    {
        ArgumentNullException.ThrowIfNull(compiled);
        ArgumentNullException.ThrowIfNull(docs);
        EnforceResidualScanCeiling(docs.Count, maxScanDocsOverride);

        if (docs.Count == 0 && compiled.SelectKind != QuerySelectKind.Aggregate)
        {
            return Array.Empty<BatchValue>();
        }

        int effectiveChunk = Math.Clamp(chunkSize, 128, 256);
        bool projectAll = compiled.ReferencedFields.Any(f => f == "*");
        HashSet<string>? refSet = projectAll
            ? null
            : new HashSet<string>(compiled.ReferencedFields, StringComparer.Ordinal);

        BatchValue ProjectDoc(IReadOnlyDictionary<string, object?> doc)
        {
            if (refSet is null)
            {
                return ConvertDict(doc, valueConverter);
            }
            var fields = new List<BatchField>(refSet.Count + 2);
            if (schemaMode == SchemaMode.StrictEnvelope)
            {
                foreach (var (k, v) in doc)
                {
                    if (k is "_cosmos_raw" or "_ddb_raw" or "id" or "PK" or "SK" || refSet.Contains(k))
                    {
                        fields.Add(new BatchField(k, valueConverter is not null ? valueConverter(v) : BatchValue.FromClrObject(v)));
                    }
                }
                return BatchValue.FromObject(fields);
            }
            foreach (var f in refSet)
            {
                if (doc.TryGetValue(f, out var v))
                {
                    fields.Add(new BatchField(f, valueConverter is not null ? valueConverter(v) : BatchValue.FromClrObject(v)));
                }
            }
            return BatchValue.FromObject(fields);
        }

        if (!canChunk || compiled.SelectKind == QuerySelectKind.Aggregate || docs.Count <= effectiveChunk)
        {
            var projected = new BatchValue[docs.Count];
            for (int i = 0; i < docs.Count; i++)
            {
                projected[i] = ProjectDoc(docs[i]);
            }
            var res = InvokeEvalResidual(dialect, query, projected, extraRequestFields, schemaMode);
            if (res.HasIndices)
            {
                var matched = new BatchValue[res.MatchedIndices.Length];
                for (int i = 0; i < res.MatchedIndices.Length; i++)
                {
                    matched[i] = ConvertDict(docs[res.MatchedIndices[i]], valueConverter);
                }
                return matched;
            }
            return res.Items;
        }

        var output = new List<BatchValue>();
        for (int offset = 0; offset < docs.Count; offset += effectiveChunk)
        {
            int count = Math.Min(effectiveChunk, docs.Count - offset);
            var chunkDocs = new BatchValue[count];
            for (int i = 0; i < count; i++)
            {
                chunkDocs[i] = ProjectDoc(docs[offset + i]);
            }
            var res = InvokeEvalResidual(dialect, query, chunkDocs, extraRequestFields, schemaMode);
            if (res.HasIndices)
            {
                for (int i = 0; i < res.MatchedIndices.Length; i++)
                {
                    output.Add(ConvertDict(docs[offset + res.MatchedIndices[i]], valueConverter));
                }
            }
            else
            {
                for (int i = 0; i < res.Items.Count; i++)
                {
                    output.Add(res.Items[i]);
                }
            }
        }
        return output;
    }

    /// <summary>
    /// Evaluates a compiled filter/query over <paramref name="docs"/> and returns the 0-based
    /// indices of matching documents in chunks of 128-256 docs with <c>ReferencedFields</c> projection.
    /// </summary>
    public int[] EvalProjectedResidualIndices(
        string dialect,
        string query,
        QueryCompileResult compiled,
        IReadOnlyList<IReadOnlyDictionary<string, object?>> docs,
        IReadOnlyList<BatchField> extraRequestFields,
        Func<object?, BatchValue>? valueConverter = null,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        int chunkSize = DefaultResidualChunkSize,
        int? maxScanDocsOverride = null)
    {
        ArgumentNullException.ThrowIfNull(compiled);
        ArgumentNullException.ThrowIfNull(docs);
        EnforceResidualScanCeiling(docs.Count, maxScanDocsOverride);

        if (docs.Count == 0)
        {
            return Array.Empty<int>();
        }

        int effectiveChunk = Math.Clamp(chunkSize, 128, 256);
        bool projectAll = compiled.ReferencedFields.Any(f => f == "*");
        HashSet<string>? refSet = projectAll
            ? null
            : new HashSet<string>(compiled.ReferencedFields, StringComparer.Ordinal);

        BatchValue ProjectDoc(IReadOnlyDictionary<string, object?> doc)
        {
            if (refSet is null)
            {
                return ConvertDict(doc, valueConverter);
            }
            var fields = new List<BatchField>(refSet.Count + 2);
            if (schemaMode == SchemaMode.StrictEnvelope)
            {
                foreach (var (k, v) in doc)
                {
                    if (k is "_cosmos_raw" or "_ddb_raw" or "id" or "PK" or "SK" || refSet.Contains(k))
                    {
                        fields.Add(new BatchField(k, valueConverter is not null ? valueConverter(v) : BatchValue.FromClrObject(v)));
                    }
                }
                return BatchValue.FromObject(fields);
            }
            foreach (var f in refSet)
            {
                if (doc.TryGetValue(f, out var v))
                {
                    fields.Add(new BatchField(f, valueConverter is not null ? valueConverter(v) : BatchValue.FromClrObject(v)));
                }
            }
            return BatchValue.FromObject(fields);
        }

        var matched = new List<int>();
        for (int offset = 0; offset < docs.Count; offset += effectiveChunk)
        {
            int count = Math.Min(effectiveChunk, docs.Count - offset);
            var chunkDocs = new BatchValue[count];
            for (int i = 0; i < count; i++)
            {
                chunkDocs[i] = ProjectDoc(docs[offset + i]);
            }
            var res = InvokeEvalResidual(dialect, query, chunkDocs, extraRequestFields, schemaMode);
            if (!res.HasIndices)
            {
                throw new InvalidOperationException($"Expected QI matched indices for dialect '{dialect}', received QB items");
            }
            for (int i = 0; i < res.MatchedIndices.Length; i++)
            {
                matched.Add(offset + res.MatchedIndices[i]);
            }
        }
        return matched.ToArray();
    }

    public static bool HasGlobalCosmosSqlClause(string? query)
    {
        if (string.IsNullOrWhiteSpace(query)) return false;
        // Scan outside single/double quoted strings for ORDER BY, GROUP BY, DISTINCT, TOP, OFFSET, LIMIT, JOIN, or aggregates.
        var sb = new StringBuilder(query.Length);
        char quote = '\0';
        for (int i = 0; i < query.Length; i++)
        {
            char c = query[i];
            if (quote != '\0')
            {
                if (c == '\\' && i + 1 < query.Length)
                {
                    i++;
                    continue;
                }
                if (c == quote) quote = '\0';
                sb.Append(' ');
            }
            else if (c is '\'' or '"')
            {
                quote = c;
                sb.Append(' ');
            }
            else
            {
                sb.Append(char.ToUpperInvariant(c));
            }
        }
        string u = sb.ToString();
        return ContainsSqlKeyword(u, "ORDER")
            || ContainsSqlKeyword(u, "GROUP")
            || ContainsSqlKeyword(u, "DISTINCT")
            || ContainsSqlKeyword(u, "TOP")
            || ContainsSqlKeyword(u, "OFFSET")
            || ContainsSqlKeyword(u, "LIMIT")
            || ContainsSqlKeyword(u, "JOIN")
            || ContainsSqlKeyword(u, "COUNT")
            || ContainsSqlKeyword(u, "SUM")
            || ContainsSqlKeyword(u, "MIN")
            || ContainsSqlKeyword(u, "MAX")
            || ContainsSqlKeyword(u, "AVG");
    }

    private static bool ContainsSqlKeyword(string upper, string kw)
    {
        int idx = 0;
        while ((idx = upper.IndexOf(kw, idx, StringComparison.Ordinal)) >= 0)
        {
            bool leftOk = idx == 0 || !(char.IsLetterOrDigit(upper[idx - 1]) || upper[idx - 1] == '_' || upper[idx - 1] == '.');
            int end = idx + kw.Length;
            bool rightOk = end >= upper.Length || !(char.IsLetterOrDigit(upper[end]) || upper[end] == '_');
            if (leftOk && rightOk) return true;
            idx = end;
        }
        return false;
    }

    private ResidualBatchResult InvokeEvalResidual(
        string dialect,
        string query,
        IReadOnlyList<BatchValue> chunkDocs,
        IReadOnlyList<BatchField> extraRequestFields,
        SchemaMode schemaMode)
    {
        byte[] qb = BatchCodec.EncodeBatch(chunkDocs);
        var fields = new List<BatchField>(4 + extraRequestFields.Count)
        {
            new("dialect", BatchValue.FromString(dialect)),
            new("query", BatchValue.FromString(query)),
            new("schemaMode", BatchValue.FromString(schemaMode.ToWireValue())),
            new("docs", BatchValue.FromBytes(qb)),
        };
        for (int i = 0; i < extraRequestFields.Count; i++)
        {
            fields.Add(extraRequestFields[i]);
        }
        return EvalResidualBatch(BatchValue.FromObject(fields));
    }

    private static BatchValue ConvertDict(IReadOnlyDictionary<string, object?> dict, Func<object?, BatchValue>? converter)
    {
        var fields = new List<BatchField>(dict.Count);
        foreach (var (k, v) in dict)
        {
            fields.Add(new BatchField(k, converter is not null ? converter(v) : BatchValue.FromClrObject(v)));
        }
        return BatchValue.FromObject(fields);
    }

    public BatchValue EvalCosmosPatch(BatchValue request)
    {
        ArgumentNullException.ThrowIfNull(request);
        byte[] reqBytes = BatchCodec.EncodeValue(request);
        byte[] resp = Pool.Invoke(KernelOp.EvalCosmosPatch, reqBytes);
        return BatchCodec.DecodeValue(resp);
    }

    public bool EvalSnsFilterMatch(BatchValue request)
    {
        ArgumentNullException.ThrowIfNull(request);
        byte[] reqBytes = BatchCodec.EncodeValue(request);
        byte[] resp = Pool.Invoke(KernelOp.EvalSnsFilter, reqBytes);
        var val = BatchCodec.DecodeValue(resp);
        return val.Kind == BatchValueKind.Bool && val.BoolVal;
    }

    public int[] EvalSnsFilterBatch(BatchValue request)
    {
        ArgumentNullException.ThrowIfNull(request);
        byte[] reqBytes = BatchCodec.EncodeValue(request);
        byte[] resp = Pool.Invoke(KernelOp.EvalSnsFilter, reqBytes);
        return BatchCodec.DecodeMatchedIndices(resp);
    }

    public CompiledPubSubFilterResult CompileSnsFilter(BatchValue request)
    {
        ArgumentNullException.ThrowIfNull(request);
        byte[] reqBytes = BatchCodec.EncodeValue(request);
        byte[] resp = Pool.Invoke(KernelOp.EvalSnsFilter, reqBytes);
        var val = BatchCodec.DecodeValue(resp);
        string compiled = val.TryGet("compiled", out var c) && c.Kind == BatchValueKind.String ? (c.StringVal ?? string.Empty) : string.Empty;
        bool ok = val.TryGet("ok", out var o) && o.Kind == BatchValueKind.Bool && o.BoolVal;
        return new CompiledPubSubFilterResult(compiled, ok);
    }

    public bool EvalSbSqlFilterMatch(BatchValue request)
    {
        ArgumentNullException.ThrowIfNull(request);
        byte[] reqBytes = BatchCodec.EncodeValue(request);
        byte[] resp = Pool.Invoke(KernelOp.EvalSbSqlFilter, reqBytes);
        var val = BatchCodec.DecodeValue(resp);
        return val.Kind == BatchValueKind.Bool && val.BoolVal;
    }

    public int[] EvalSbSqlFilterBatch(BatchValue request)
    {
        ArgumentNullException.ThrowIfNull(request);
        byte[] reqBytes = BatchCodec.EncodeValue(request);
        byte[] resp = Pool.Invoke(KernelOp.EvalSbSqlFilter, reqBytes);
        return BatchCodec.DecodeMatchedIndices(resp);
    }

    public BatchValue ApplySbRuleAction(BatchValue request)
    {
        ArgumentNullException.ThrowIfNull(request);
        byte[] reqBytes = BatchCodec.EncodeValue(request);
        byte[] resp = Pool.Invoke(KernelOp.EvalSbSqlFilter, reqBytes);
        return BatchCodec.DecodeValue(resp);
    }

    public CompiledPubSubFilterResult CompileSbFilter(BatchValue request)
    {
        ArgumentNullException.ThrowIfNull(request);
        byte[] reqBytes = BatchCodec.EncodeValue(request);
        byte[] resp = Pool.Invoke(KernelOp.EvalSbSqlFilter, reqBytes);
        var val = BatchCodec.DecodeValue(resp);
        string compiled = val.TryGet("compiled", out var c) && c.Kind == BatchValueKind.String ? (c.StringVal ?? string.Empty) : string.Empty;
        bool ok = val.TryGet("ok", out var o) && o.Kind == BatchValueKind.Bool && o.BoolVal;
        return new CompiledPubSubFilterResult(compiled, ok);
    }
}
