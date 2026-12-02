using CloudMigrationBridges.Core;

namespace CloudMigrationBridges.Azure.ServiceBus;

public sealed record CorrelationFilter(
    string? CorrelationId = null,
    string? MessageId = null,
    string? To = null,
    string? ReplyTo = null,
    string? Subject = null,
    string? SessionId = null,
    string? ReplyToSessionId = null,
    string? ContentType = null,
    IReadOnlyDictionary<string, object?>? Properties = null);

public sealed record ServiceBusRuleDefinition(
    string Name,
    string FilterType = "SqlFilter",
    string? SqlExpression = null,
    CorrelationFilter? CorrelationFilter = null,
    string? Action = null);

/// <summary>
/// Evaluates and compiles Azure Service Bus SQL-92 filters, <see cref="CorrelationFilter"/>,
/// and <c>SqlRuleAction</c> expressions via the Wasm <c>eval_sb_sql_filter</c> kernel.
/// </summary>
public static class ServiceBusRuleEvaluator
{
    public static bool MatchesSqlFilter(string sqlExpression, ServiceBusMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        return InvokeMatch(
        [
            new("op", BatchValue.FromString("match")),
            new("expr", BatchValue.FromString(sqlExpression ?? string.Empty)),
            new("message", MessageToBatchValue(message)),
        ]);
    }

    public static bool MatchesSqlFilter(string sqlExpression, ServiceBusReceivedMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        return InvokeMatch(
        [
            new("op", BatchValue.FromString("match")),
            new("expr", BatchValue.FromString(sqlExpression ?? string.Empty)),
            new("message", ReceivedMessageToBatchValue(message)),
        ]);
    }

    public static int[] EvalSqlFilterBatch(string sqlExpression, IReadOnlyList<ServiceBusMessage> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);
        BridgeQueryKernel.EnforceResidualScanCeiling(messages.Count);
        if (messages.Count == 0)
        {
            return Array.Empty<int>();
        }

        const int chunkSize = BridgeQueryKernel.DefaultResidualChunkSize;
        var matched = new List<int>();
        for (int offset = 0; offset < messages.Count; offset += chunkSize)
        {
            int count = Math.Min(chunkSize, messages.Count - offset);
            var chunk = new BatchValue[count];
            for (int i = 0; i < count; i++)
            {
                chunk[i] = MessageToBatchValue(messages[offset + i]);
            }
            var req = BatchValue.FromObject([
                new("op", BatchValue.FromString("batch")),
                new("expr", BatchValue.FromString(sqlExpression ?? string.Empty)),
                new("messages", BatchValue.FromBytes(BatchCodec.EncodeBatch(chunk))),
            ]);
            try
            {
                int[] chunkIdx = BridgeQueryKernel.Shared.EvalSbSqlFilterBatch(req);
                for (int i = 0; i < chunkIdx.Length; i++)
                {
                    matched.Add(offset + chunkIdx[i]);
                }
            }
            catch (BridgeQueryException ex)
            {
                throw new InvalidArgumentException(ex.DiagnosticMessage, ex);
            }
        }
        return matched.ToArray();
    }

    public static bool MatchesCorrelationFilter(CorrelationFilter filter, ServiceBusMessage message)
    {
        ArgumentNullException.ThrowIfNull(filter);
        ArgumentNullException.ThrowIfNull(message);
        return InvokeMatch(
        [
            new("op", BatchValue.FromString("match")),
            new("filterType", BatchValue.FromString("CorrelationFilter")),
            new("correlationFilter", CorrelationFilterToBatchValue(filter)),
            new("message", MessageToBatchValue(message)),
        ]);
    }

    public static bool MatchesCorrelationFilter(CorrelationFilter filter, ServiceBusReceivedMessage message)
    {
        ArgumentNullException.ThrowIfNull(filter);
        ArgumentNullException.ThrowIfNull(message);
        return InvokeMatch(
        [
            new("op", BatchValue.FromString("match")),
            new("filterType", BatchValue.FromString("CorrelationFilter")),
            new("correlationFilter", CorrelationFilterToBatchValue(filter)),
            new("message", ReceivedMessageToBatchValue(message)),
        ]);
    }

    public static bool MatchesRule(ServiceBusRuleDefinition rule, ServiceBusMessage message)
    {
        ArgumentNullException.ThrowIfNull(rule);
        ArgumentNullException.ThrowIfNull(message);
        return InvokeMatch(
        [
            new("op", BatchValue.FromString("match")),
            new("rule", RuleToBatchValue(rule)),
            new("message", MessageToBatchValue(message)),
        ]);
    }

    public static ServiceBusMessage ApplyRuleAction(string sqlAction, ServiceBusMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        var req = BatchValue.FromObject([
            new("op", BatchValue.FromString("action")),
            new("action", BatchValue.FromString(sqlAction ?? string.Empty)),
            new("message", MessageToBatchValue(message)),
        ]);
        try
        {
            var updated = BridgeQueryKernel.Shared.ApplySbRuleAction(req);
            return BatchValueToMessage(updated, message);
        }
        catch (BridgeQueryException ex)
        {
            throw new InvalidArgumentException(ex.DiagnosticMessage, ex);
        }
    }

    public static string CompileSqlFilterToPubSub(string sqlExpression)
    {
        var req = BatchValue.FromObject([
            new("op", BatchValue.FromString("compile")),
            new("expr", BatchValue.FromString(sqlExpression ?? string.Empty)),
        ]);
        try
        {
            var res = BridgeQueryKernel.Shared.CompileSbFilter(req);
            return res.Ok ? res.Compiled : string.Empty;
        }
        catch (BridgeQueryException ex)
        {
            throw new InvalidArgumentException(ex.DiagnosticMessage, ex);
        }
    }

    public static string CompileCorrelationFilterToPubSub(CorrelationFilter filter)
    {
        ArgumentNullException.ThrowIfNull(filter);
        var req = BatchValue.FromObject([
            new("op", BatchValue.FromString("compile")),
            new("filterType", BatchValue.FromString("CorrelationFilter")),
            new("correlationFilter", CorrelationFilterToBatchValue(filter)),
        ]);
        try
        {
            var res = BridgeQueryKernel.Shared.CompileSbFilter(req);
            return res.Ok ? res.Compiled : string.Empty;
        }
        catch (BridgeQueryException ex)
        {
            throw new InvalidArgumentException(ex.DiagnosticMessage, ex);
        }
    }

    public static string CompileRuleToPubSub(ServiceBusRuleDefinition rule)
    {
        ArgumentNullException.ThrowIfNull(rule);
        var req = BatchValue.FromObject([
            new("op", BatchValue.FromString("compile")),
            new("rule", RuleToBatchValue(rule)),
        ]);
        try
        {
            var res = BridgeQueryKernel.Shared.CompileSbFilter(req);
            return res.Ok ? res.Compiled : string.Empty;
        }
        catch (BridgeQueryException ex)
        {
            throw new InvalidArgumentException(ex.DiagnosticMessage, ex);
        }
    }

    private static bool InvokeMatch(IReadOnlyList<BatchField> fields)
    {
        try
        {
            return BridgeQueryKernel.Shared.EvalSbSqlFilterMatch(BatchValue.FromObject(fields));
        }
        catch (BridgeQueryException ex)
        {
            throw new InvalidArgumentException(ex.DiagnosticMessage, ex);
        }
    }

    private static BatchValue MessageToBatchValue(ServiceBusMessage msg)
    {
        var fields = new List<BatchField>(10);
        if (msg.MessageId is not null) fields.Add(new("messageId", BatchValue.FromString(msg.MessageId)));
        if (msg.Subject is not null) fields.Add(new("subject", BatchValue.FromString(msg.Subject)));
        if (msg.ContentType is not null) fields.Add(new("contentType", BatchValue.FromString(msg.ContentType)));
        if (msg.CorrelationId is not null) fields.Add(new("correlationId", BatchValue.FromString(msg.CorrelationId)));
        if (msg.SessionId is not null) fields.Add(new("sessionId", BatchValue.FromString(msg.SessionId)));
        if (msg.PartitionKey is not null) fields.Add(new("partitionKey", BatchValue.FromString(msg.PartitionKey)));
        if (msg.ReplyTo is not null) fields.Add(new("replyTo", BatchValue.FromString(msg.ReplyTo)));
        if (msg.To is not null) fields.Add(new("to", BatchValue.FromString(msg.To)));
        if (msg.Body.Length > 0) fields.Add(new("body", BatchValue.FromBytes(msg.Body)));
        if (msg.ApplicationProperties is { Count: > 0 })
        {
            var appFields = new List<BatchField>(msg.ApplicationProperties.Count);
            foreach (var (k, v) in msg.ApplicationProperties)
            {
                appFields.Add(new(k, BatchValue.FromClrObject(v)));
            }
            fields.Add(new("appProperties", BatchValue.FromObject(appFields)));
        }
        return BatchValue.FromObject(fields);
    }

    private static BatchValue ReceivedMessageToBatchValue(ServiceBusReceivedMessage msg)
    {
        var fields = new List<BatchField>(8)
        {
            new("messageId", BatchValue.FromString(msg.MessageId)),
            new("sequenceNumber", BatchValue.FromInt64(msg.SequenceNumber)),
            new("deliveryCount", BatchValue.FromInt64(msg.DeliveryCount)),
        };
        if (msg.Subject is not null) fields.Add(new("subject", BatchValue.FromString(msg.Subject)));
        if (msg.ContentType is not null) fields.Add(new("contentType", BatchValue.FromString(msg.ContentType)));
        if (msg.CorrelationId is not null) fields.Add(new("correlationId", BatchValue.FromString(msg.CorrelationId)));
        if (msg.SessionId is not null) fields.Add(new("sessionId", BatchValue.FromString(msg.SessionId)));
        if (msg.Body.Length > 0) fields.Add(new("body", BatchValue.FromBytes(msg.Body)));
        if (msg.ApplicationProperties is { Count: > 0 })
        {
            var appFields = new List<BatchField>(msg.ApplicationProperties.Count);
            foreach (var (k, v) in msg.ApplicationProperties)
            {
                appFields.Add(new(k, BatchValue.FromString(v)));
            }
            fields.Add(new("appProperties", BatchValue.FromObject(appFields)));
        }
        return BatchValue.FromObject(fields);
    }

    private static BatchValue CorrelationFilterToBatchValue(CorrelationFilter cf)
    {
        var fields = new List<BatchField>(9);
        if (!string.IsNullOrEmpty(cf.CorrelationId)) fields.Add(new("correlationId", BatchValue.FromString(cf.CorrelationId)));
        if (!string.IsNullOrEmpty(cf.MessageId)) fields.Add(new("messageId", BatchValue.FromString(cf.MessageId)));
        if (!string.IsNullOrEmpty(cf.To)) fields.Add(new("to", BatchValue.FromString(cf.To)));
        if (!string.IsNullOrEmpty(cf.ReplyTo)) fields.Add(new("replyTo", BatchValue.FromString(cf.ReplyTo)));
        if (!string.IsNullOrEmpty(cf.Subject)) fields.Add(new("subject", BatchValue.FromString(cf.Subject)));
        if (!string.IsNullOrEmpty(cf.SessionId)) fields.Add(new("sessionId", BatchValue.FromString(cf.SessionId)));
        if (!string.IsNullOrEmpty(cf.ReplyToSessionId)) fields.Add(new("replyToSessionId", BatchValue.FromString(cf.ReplyToSessionId)));
        if (!string.IsNullOrEmpty(cf.ContentType)) fields.Add(new("contentType", BatchValue.FromString(cf.ContentType)));
        if (cf.Properties is { Count: > 0 })
        {
            fields.Add(new("properties", BatchValue.FromClrObject(cf.Properties)));
        }
        return BatchValue.FromObject(fields);
    }

    private static BatchValue RuleToBatchValue(ServiceBusRuleDefinition rule)
    {
        var fields = new List<BatchField>(5)
        {
            new("name", BatchValue.FromString(rule.Name)),
            new("filterType", BatchValue.FromString(rule.FilterType)),
        };
        if (rule.SqlExpression is not null) fields.Add(new("sqlExpression", BatchValue.FromString(rule.SqlExpression)));
        if (rule.Action is not null) fields.Add(new("action", BatchValue.FromString(rule.Action)));
        if (rule.CorrelationFilter is not null)
        {
            fields.Add(new("correlationFilter", CorrelationFilterToBatchValue(rule.CorrelationFilter)));
        }
        return BatchValue.FromObject(fields);
    }

    private static ServiceBusMessage BatchValueToMessage(BatchValue val, ServiceBusMessage original)
    {
        string? msgId = val.TryGet("messageId", out var mid) && mid.Kind == BatchValueKind.String ? mid.StringVal : original.MessageId;
        string? contentType = val.TryGet("contentType", out var ct) && ct.Kind == BatchValueKind.String ? ct.StringVal : original.ContentType;
        string? subject = original.Subject;
        string? corrId = original.CorrelationId;
        string? sessionId = original.SessionId;
        string? partKey = original.PartitionKey;
        string? replyTo = original.ReplyTo;
        string? to = original.To;

        if (val.TryGet("properties", out var props) && props.Kind == BatchValueKind.Object)
        {
            if (props.TryGet("Label", out var lbl) && lbl.Kind == BatchValueKind.String) subject = lbl.StringVal;
            if (props.TryGet("Subject", out var subj) && subj.Kind == BatchValueKind.String) subject = subj.StringVal;
            if (props.TryGet("CorrelationId", out var cid) && cid.Kind == BatchValueKind.String) corrId = cid.StringVal;
            if (props.TryGet("SessionId", out var sid) && sid.Kind == BatchValueKind.String) sessionId = sid.StringVal;
            if (props.TryGet("PartitionKey", out var pk) && pk.Kind == BatchValueKind.String) partKey = pk.StringVal;
            if (props.TryGet("ReplyTo", out var rt) && rt.Kind == BatchValueKind.String) replyTo = rt.StringVal;
            if (props.TryGet("To", out var t) && t.Kind == BatchValueKind.String) to = t.StringVal;
            if (props.TryGet("ContentType", out var pct) && pct.Kind == BatchValueKind.String) contentType = pct.StringVal;
        }

        IReadOnlyDictionary<string, object>? appProps = null;
        if (val.TryGet("appProperties", out var ap) && ap.Kind == BatchValueKind.Object && ap.ObjectVal is not null)
        {
            var dict = new Dictionary<string, object>(ap.ObjectVal.Count, StringComparer.Ordinal);
            foreach (var f in ap.ObjectVal)
            {
                object? clr = f.Value.ToClrObject();
                if (clr is not null)
                {
                    dict[f.Key] = clr;
                }
            }
            appProps = dict;
        }

        return new ServiceBusMessage(
            original.Body,
            msgId,
            subject,
            contentType,
            corrId,
            sessionId,
            partKey,
            replyTo,
            to,
            appProps);
    }
}
