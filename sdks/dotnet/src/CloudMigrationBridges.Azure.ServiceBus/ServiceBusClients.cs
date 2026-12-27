using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using CloudMigrationBridges.Core;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;

namespace CloudMigrationBridges.Azure.ServiceBus;

public interface IPubSubTransport
{
    Task CreateTopicAsync(string topicName, CallSettings? callSettings, CancellationToken ct);
    Task CreateSubscriptionAsync(string subscriptionName, string topicName, bool enableOrdering, CallSettings? callSettings, CancellationToken ct);
    Task<string> PublishAsync(string topicName, ByteString data, IReadOnlyDictionary<string, string> attributes, string? orderingKey, CallSettings? callSettings, CancellationToken ct);
    Task<IReadOnlyList<ReceivedMessage>> PullAsync(string subscriptionName, int maxMessages, CallSettings? callSettings, CancellationToken ct);
    Task ModifyAckDeadlineAsync(string subscriptionName, IEnumerable<string> ackIds, int ackDeadlineSeconds, CallSettings? callSettings, CancellationToken ct);
    Task AcknowledgeAsync(string subscriptionName, IEnumerable<string> ackIds, CallSettings? callSettings, CancellationToken ct);
}

internal sealed class GrpcPubSubTransport(PublisherServiceApiClient publisher, SubscriberServiceApiClient subscriber) : IPubSubTransport
{
    public async Task CreateTopicAsync(string topicName, CallSettings? callSettings, CancellationToken ct)
    {
        await publisher.CreateTopicAsync(new Topic { Name = topicName }, callSettings).ConfigureAwait(false);
    }

    public async Task CreateSubscriptionAsync(string subscriptionName, string topicName, bool enableOrdering, CallSettings? callSettings, CancellationToken ct)
    {
        await subscriber.CreateSubscriptionAsync(new Subscription
        {
            Name = subscriptionName,
            Topic = topicName,
            EnableMessageOrdering = enableOrdering,
        }, callSettings).ConfigureAwait(false);
    }

    public async Task<string> PublishAsync(
        string topicName,
        ByteString data,
        IReadOnlyDictionary<string, string> attributes,
        string? orderingKey,
        CallSettings? callSettings,
        CancellationToken ct)
    {
        var msg = new PubsubMessage { Data = data };
        foreach (var (k, v) in attributes)
        {
            msg.Attributes[k] = v;
        }
        if (!string.IsNullOrEmpty(orderingKey))
        {
            msg.OrderingKey = orderingKey;
        }
        var resp = await publisher.PublishAsync(topicName, new[] { msg }, callSettings).ConfigureAwait(false);
        return resp.MessageIds.FirstOrDefault() ?? Guid.NewGuid().ToString("D");
    }

    public async Task<IReadOnlyList<ReceivedMessage>> PullAsync(string subscriptionName, int maxMessages, CallSettings? callSettings, CancellationToken ct)
    {
        var resp = await subscriber.PullAsync(new PullRequest
        {
            Subscription = subscriptionName,
            MaxMessages = maxMessages,
        }, callSettings).ConfigureAwait(false);
        return resp.ReceivedMessages.ToList();
    }

    public async Task ModifyAckDeadlineAsync(string subscriptionName, IEnumerable<string> ackIds, int ackDeadlineSeconds, CallSettings? callSettings, CancellationToken ct)
    {
        await subscriber.ModifyAckDeadlineAsync(subscriptionName, ackIds, ackDeadlineSeconds, callSettings).ConfigureAwait(false);
    }

    public async Task AcknowledgeAsync(string subscriptionName, IEnumerable<string> ackIds, CallSettings? callSettings, CancellationToken ct)
    {
        await subscriber.AcknowledgeAsync(subscriptionName, ackIds, callSettings).ConfigureAwait(false);
    }
}

public sealed record ServiceBusMessage(
    byte[] Body,
    string? MessageId = null,
    string? Subject = null,
    string? ContentType = null,
    string? CorrelationId = null,
    string? SessionId = null,
    string? PartitionKey = null,
    string? ReplyTo = null,
    string? To = null,
    IReadOnlyDictionary<string, object>? ApplicationProperties = null)
{
    public ServiceBusMessage(string body) : this(System.Text.Encoding.UTF8.GetBytes(body)) { }
}

public sealed record ServiceBusReceivedMessage(
    byte[] Body,
    string MessageId,
    string LockToken,
    byte[] DeliveryTag,
    long SequenceNumber,
    int DeliveryCount,
    string? Subject,
    string? ContentType,
    string? CorrelationId,
    string? SessionId,
    IReadOnlyDictionary<string, string> ApplicationProperties);

public sealed record QueueMessage(string MessageId, string MessageText, string PopReceipt, int DequeueCount);

internal static class ServiceBusClientHelpers
{
    internal static PublisherServiceApiClient CreateOfflineSafePublisher()
    {
        var emu = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
        if (!string.IsNullOrEmpty(emu))
        {
            return new PublisherServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.Build();
        }
        return new PublisherServiceApiClientBuilder
        {
            Endpoint = "localhost:8085",
            ChannelCredentials = ChannelCredentials.Insecure,
        }.Build();
    }

    internal static SubscriberServiceApiClient CreateOfflineSafeSubscriber()
    {
        var emu = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
        if (!string.IsNullOrEmpty(emu))
        {
            return new SubscriberServiceApiClientBuilder { EmulatorDetection = EmulatorDetection.EmulatorOrProduction }.Build();
        }
        return new SubscriberServiceApiClientBuilder
        {
            Endpoint = "localhost:8085",
            ChannelCredentials = ChannelCredentials.Insecure,
        }.Build();
    }

    internal static string SanitizeId(string name) =>
        name.Trim().ToLowerInvariant().Replace('.', '-').Replace('/', '-').Replace('$', '-');
}

public class ServiceBusClient : BridgeClient<PublisherServiceApiClient>, IDisposable
{
    public const int MaxMessageBytes = 1_048_576;
    public const int MaxPubSubAckDeadlineSeconds = 600;
    public const int DefaultLockDurationSeconds = 60;
    public const int MaxPubSubAttrValueBytes = 1024;

    internal static byte[] EncodeStrictEnvelope(ServiceBusMessage msg, string messageId)
    {
        var props = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["MessageId"] = messageId,
        };
        if (!string.IsNullOrEmpty(msg.Subject))
        {
            props["Subject"] = msg.Subject;
            props["Label"] = msg.Subject;
        }
        if (!string.IsNullOrEmpty(msg.ContentType)) props["ContentType"] = msg.ContentType;
        if (!string.IsNullOrEmpty(msg.CorrelationId)) props["CorrelationId"] = msg.CorrelationId;
        if (!string.IsNullOrEmpty(msg.SessionId)) props["SessionId"] = msg.SessionId;
        if (!string.IsNullOrEmpty(msg.PartitionKey)) props["PartitionKey"] = msg.PartitionKey;
        if (!string.IsNullOrEmpty(msg.ReplyTo)) props["ReplyTo"] = msg.ReplyTo;
        if (!string.IsNullOrEmpty(msg.To)) props["To"] = msg.To;

        var envelope = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["body_b64"] = Convert.ToBase64String(msg.Body),
            ["properties"] = props,
            ["app_props"] = msg.ApplicationProperties ?? new Dictionary<string, object>(),
        };
        return JsonSerializer.SerializeToUtf8Bytes(envelope);
    }

    internal static (byte[] Body, Dictionary<string, JsonElement> Properties, Dictionary<string, JsonElement> AppProps)
        DecodeStrictEnvelope(byte[] rawData)
    {
        JsonDocument doc;
        try
        {
            doc = JsonDocument.Parse(rawData);
        }
        catch (JsonException ex)
        {
            throw new InvalidArgumentException($"Invalid STRICT_ENVELOPE payload: {ex.Message}", ex);
        }

        using (doc)
        {
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                throw new InvalidArgumentException("Invalid STRICT_ENVELOPE payload: expected JSON object.");
            }
            if (!doc.RootElement.TryGetProperty("body_b64", out var bodyProp) || bodyProp.ValueKind != JsonValueKind.String)
            {
                throw new InvalidArgumentException("Invalid STRICT_ENVELOPE payload: missing or non-string body_b64.");
            }
            var bodyB64 = bodyProp.GetString() ?? "";
            byte[] body;
            try
            {
                body = Convert.FromBase64String(bodyB64);
            }
            catch (FormatException ex)
            {
                throw new InvalidArgumentException($"Invalid STRICT_ENVELOPE payload: invalid base64 body_b64: {ex.Message}", ex);
            }
            var props = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
            if (doc.RootElement.TryGetProperty("properties", out var propsEl) && propsEl.ValueKind == JsonValueKind.Object)
            {
                foreach (var p in propsEl.EnumerateObject())
                {
                    props[p.Name] = p.Value.Clone();
                }
            }
            var appProps = new Dictionary<string, JsonElement>(StringComparer.Ordinal);
            if (doc.RootElement.TryGetProperty("app_props", out var appEl) && appEl.ValueKind == JsonValueKind.Object)
            {
                foreach (var p in appEl.EnumerateObject())
                {
                    appProps[p.Name] = p.Value.Clone();
                }
            }
            return (body, props, appProps);
        }
    }

    internal static string? GetStringProp(Dictionary<string, JsonElement>? props, string key)
    {
        if (props is not null && props.TryGetValue(key, out var el) && el.ValueKind == JsonValueKind.String)
        {
            var s = el.GetString();
            return string.IsNullOrEmpty(s) ? null : s;
        }
        return null;
    }

    internal static long GetPositiveLongProp(Dictionary<string, JsonElement>? props, string key)
    {
        if (props is not null && props.TryGetValue(key, out var el))
        {
            if (el.ValueKind == JsonValueKind.Number && el.TryGetInt64(out var n) && n > 0) return n;
            if (el.ValueKind == JsonValueKind.String && long.TryParse(el.GetString(), out var s) && s > 0) return s;
        }
        return 0;
    }

    private readonly SubscriberServiceApiClient _subscriber;
    private readonly IPubSubTransport _transport;
    private readonly ConcurrentDictionary<string, (string SubscriptionPath, string AckId)> _locks;
    private readonly bool _ownsClient;
    private int _disposed;

    public string ProjectId { get; }
    public SubscriberServiceApiClient NativeSubscriber => _subscriber;

    public ServiceBusClient(
        PublisherServiceApiClient? publisherClient = null,
        SubscriberServiceApiClient? subscriberClient = null,
        IPubSubTransport? transport = null,
        string projectId = "cloud-migration-bridges",
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
        : this(
            publisherClient ?? ServiceBusClientHelpers.CreateOfflineSafePublisher(),
            subscriberClient ?? ServiceBusClientHelpers.CreateOfflineSafeSubscriber(),
            transport,
            projectId,
            schemaMode ?? SchemaModeExtensions.FromEnvironment(),
            boundAuditActor,
            new ConcurrentDictionary<string, (string, string)>(),
            ownsClient: publisherClient is null && transport is null)
    {
    }

    protected ServiceBusClient(
        PublisherServiceApiClient publisherClient,
        SubscriberServiceApiClient subscriberClient,
        IPubSubTransport? transport,
        string projectId,
        SchemaMode schemaMode,
        AuditActor? boundAuditActor,
        ConcurrentDictionary<string, (string SubscriptionPath, string AckId)> locks,
        bool ownsClient)
        : base(publisherClient, schemaMode, boundAuditActor)
    {
        _subscriber = subscriberClient ?? throw new ArgumentNullException(nameof(subscriberClient));
        _transport = transport ?? new GrpcPubSubTransport(publisherClient, subscriberClient);
        ProjectId = projectId;
        _locks = locks;
        _ownsClient = ownsClient;
    }

    public static int ClampAckDeadline(int seconds) => seconds switch
    {
        < 10 => 10,
        > MaxPubSubAckDeadlineSeconds => MaxPubSubAckDeadlineSeconds,
        _ => seconds,
    };

    public static bool IsReservedApplicationProperty(string? key) =>
        key is not null && (
            key.StartsWith("_sb_", StringComparison.Ordinal)
            || key.StartsWith("_bridge_", StringComparison.Ordinal)
            || key.StartsWith("googclient_", StringComparison.Ordinal)
            || key.StartsWith("x-bridge-", StringComparison.Ordinal)
            || key.StartsWith("_t.", StringComparison.Ordinal)
            || key.StartsWith("_qs_", StringComparison.Ordinal)
            || key is "ce-actorsubject" or "ce-id" or "ce-subject" or "content-type" or "correlation-id");

    public new ServiceBusClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return CloneWithActor(actor);
    }

    protected virtual ServiceBusClient CloneWithActor(AuditActor actor) =>
        new ServiceBusClient(
            NativeClient,
            _subscriber,
            _transport,
            ProjectId,
            SchemaMode,
            actor,
            _locks,
            ownsClient: false);

    internal CallSettings CreateCallSettings(string op, CancellationToken ct = default)
    {
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = $"servicebus.{op}" });
        if (string.IsNullOrEmpty(headers.RequestReason))
        {
            return CallSettings.FromCancellationToken(ct);
        }
        return CallSettings.FromCancellationToken(ct)
            .WithHeader(AuditSanitizer.MetadataRequestReason, headers.RequestReason);
    }

    internal Dictionary<string, string> StampAttributes(Dictionary<string, string> attrs, string op)
    {
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = $"servicebus.{op}" });
        foreach (var (k, v) in headers.PubSubAttributes)
        {
            attrs[k] = v;
        }
        return attrs;
    }

    internal void RegisterLock(string lockToken, string subPath, string ackId) => _locks[lockToken] = (subPath, ackId);
    internal bool TryGetLock(string lockToken, out (string SubscriptionPath, string AckId) info) => _locks.TryGetValue(lockToken, out info);
    internal bool TryConsumeLock(string lockToken, out (string SubscriptionPath, string AckId) info) => _locks.TryRemove(lockToken, out info);
    internal IPubSubTransport Transport => _transport;

    public async Task<string> EnsureQueueAsync(string queueName, bool requiresSession = false, CancellationToken ct = default)
    {
        var shortName = $"sb-{ServiceBusClientHelpers.SanitizeId(queueName)}";
        var topicPath = $"projects/{ProjectId}/topics/{shortName}";
        var subPath = $"projects/{ProjectId}/subscriptions/{shortName}-sub";
        var callSettings = CreateCallSettings("CreateQueue", ct);
        try
        {
            await _transport.CreateTopicAsync(topicPath, callSettings, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (PubSubErrorMapper.IsAlreadyExists(ex))
        {
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }

        try
        {
            await _transport.CreateSubscriptionAsync(subPath, topicPath, requiresSession, callSettings, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (PubSubErrorMapper.IsAlreadyExists(ex))
        {
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }

        return topicPath;
    }

    public ServiceBusSender CreateSender(string queueOrTopicName) => new(this, queueOrTopicName);

    public ServiceBusReceiver CreateReceiver(string queueName, int lockDurationSeconds = DefaultLockDurationSeconds, string? sessionId = null) =>
        new(this, queueName, null, lockDurationSeconds, sessionId);

    public ServiceBusReceiver CreateReceiver(string topicName, string subscriptionName, int lockDurationSeconds = DefaultLockDurationSeconds, string? sessionId = null) =>
        new(this, topicName, subscriptionName, lockDurationSeconds, sessionId);

    protected virtual void Dispose(bool disposing)
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }
        if (disposing && _ownsClient)
        {
            // gRPC channel references are owned cleanly without throwing on repeat disposal
        }
    }

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }
}

public sealed class ServiceBusSender(ServiceBusClient client, string entityName)
{
    private readonly string _entity = entityName.Trim('/');

    public async Task<IReadOnlyList<string>> SendMessagesAsync(IEnumerable<ServiceBusMessage> messages, CancellationToken ct = default)
    {
        var batch = messages as IReadOnlyList<ServiceBusMessage> ?? messages.ToList();
        foreach (var msg in batch)
        {
            if (msg.ApplicationProperties is not null)
            {
                foreach (var k in msg.ApplicationProperties.Keys)
                {
                    if (ServiceBusClient.IsReservedApplicationProperty(k))
                    {
                        throw new InvalidArgumentException($"ApplicationProperty '{k}' is reserved for internal bridge metadata.");
                    }
                }
            }
        }
        var total = batch.Sum(m => m.Body.Length);
        if (total > ServiceBusClient.MaxMessageBytes)
        {
            throw new MessageSizeExceededException($"Batch payload {total} exceeds {ServiceBusClient.MaxMessageBytes} bytes.");
        }
        var topicPath = $"projects/{client.ProjectId}/topics/sb-{ServiceBusClientHelpers.SanitizeId(_entity)}";
        var callSettings = client.CreateCallSettings("SendMessage", ct);
        var ids = new List<string>(batch.Count);
        foreach (var msg in batch)
        {
            if (msg.Body.Length > ServiceBusClient.MaxMessageBytes)
            {
                throw new MessageSizeExceededException($"Message payload {msg.Body.Length} exceeds {ServiceBusClient.MaxMessageBytes} bytes.");
            }
            var mid = msg.MessageId ?? Guid.NewGuid().ToString("D");
            var attrs = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["ce-id"] = mid,
                ["_sb_id"] = mid,
            };
            if (msg.Subject is not null)
            {
                attrs["ce-subject"] = msg.Subject;
                attrs["_sb_subject"] = msg.Subject;
            }
            if (msg.ContentType is not null) attrs["content-type"] = msg.ContentType;
            if (msg.CorrelationId is not null) attrs["correlation-id"] = msg.CorrelationId;
            if (msg.SessionId is not null) attrs["_sb_session_id"] = msg.SessionId;
            if (msg.ReplyTo is not null) attrs["_sb_reply_to"] = msg.ReplyTo;
            if (msg.To is not null) attrs["_sb_to"] = msg.To;
            bool strictMode = client.SchemaMode == SchemaMode.StrictEnvelope;
            if (msg.ApplicationProperties is not null)
            {
                foreach (var (k, v) in msg.ApplicationProperties)
                {
                    var valStr = Convert.ToString(v) ?? "";
                    if (strictMode && System.Text.Encoding.UTF8.GetByteCount(valStr) > ServiceBusClient.MaxPubSubAttrValueBytes)
                    {
                        continue;
                    }
                    attrs[k] = valStr;
                }
            }
            byte[] payload = msg.Body;
            if (strictMode)
            {
                payload = ServiceBusClient.EncodeStrictEnvelope(msg, mid);
                attrs["_bridge_envelope"] = "strict";
            }
            client.StampAttributes(attrs, "SendMessage");
            try
            {
                var id = await client.Transport.PublishAsync(
                    topicPath,
                    ByteString.CopyFrom(payload),
                    attrs,
                    msg.SessionId ?? msg.PartitionKey,
                    callSettings,
                    ct).ConfigureAwait(false);
                ids.Add(id);
            }
            catch (Exception ex)
            {
                throw PubSubErrorMapper.Map(ex);
            }
        }
        return ids;
    }
}

public sealed class ServiceBusReceiver(
    ServiceBusClient client,
    string entityName,
    string? subscriptionName = null,
    int lockDurationSeconds = ServiceBusClient.DefaultLockDurationSeconds,
    string? sessionId = null)
{
    private readonly string _entity = entityName.Trim('/');
    private readonly string? _sub = subscriptionName?.Trim('/');

    private string SubPath(bool dlq = false)
    {
        var baseName = $"sb-{ServiceBusClientHelpers.SanitizeId(_entity)}";
        var name = _sub is not null
            ? $"{baseName}-sub-{ServiceBusClientHelpers.SanitizeId(_sub)}{(dlq ? "-dlq-sub" : "")}"
            : (dlq ? $"{baseName}-dlq-sub" : $"{baseName}-sub");
        return $"projects/{client.ProjectId}/subscriptions/{name}";
    }

    private string DlqTopicPath()
    {
        var baseName = $"sb-{ServiceBusClientHelpers.SanitizeId(_entity)}";
        var name = _sub is not null
            ? $"{baseName}-sub-{ServiceBusClientHelpers.SanitizeId(_sub)}-dlq"
            : $"{baseName}-dlq";
        return $"projects/{client.ProjectId}/topics/{name}";
    }

    public async Task<IReadOnlyList<ServiceBusReceivedMessage>> ReceiveMessagesAsync(int maxMessages = 1, CancellationToken ct = default)
    {
        if (maxMessages <= 0) throw new InvalidArgumentException("maxMessages must be > 0.");
        var subPath = SubPath();
        var callSettings = client.CreateCallSettings("ReceiveMessages", ct);
        IReadOnlyList<ReceivedMessage> pulled;
        try
        {
            pulled = await client.Transport.PullAsync(subPath, maxMessages, callSettings, ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }

        var clamped = ServiceBusClient.ClampAckDeadline(lockDurationSeconds);
        var outMsgs = new List<ServiceBusReceivedMessage>(pulled.Count);
        foreach (var rm in pulled)
        {
            var attrs = rm.Message.Attributes;
            byte[] body = rm.Message.Data.ToByteArray();
            Dictionary<string, JsonElement>? envProps = null;
            Dictionary<string, JsonElement>? envAppProps = null;
            if (attrs.TryGetValue("_bridge_envelope", out var envFlag) && string.Equals(envFlag, "strict", StringComparison.Ordinal))
            {
                (body, envProps, envAppProps) = ServiceBusClient.DecodeStrictEnvelope(body);
            }
            var envSession = ServiceBusClient.GetStringProp(envProps, "SessionId");
            var msgSession = attrs.TryGetValue("_sb_session_id", out var sid) && !string.IsNullOrEmpty(sid)
                ? sid
                : (!string.IsNullOrEmpty(envSession) ? envSession : rm.Message.OrderingKey);
            if (!string.IsNullOrEmpty(sessionId) && msgSession != sessionId)
            {
                try
                {
                    await client.Transport.ModifyAckDeadlineAsync(subPath, new[] { rm.AckId }, 0, callSettings, ct).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    throw PubSubErrorMapper.Map(ex);
                }
                continue;
            }
            try
            {
                await client.Transport.ModifyAckDeadlineAsync(subPath, new[] { rm.AckId }, clamped, callSettings, ct).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                throw PubSubErrorMapper.Map(ex);
            }

            var lockGuid = Guid.NewGuid();
            var lockToken = lockGuid.ToString("D");
            var deliveryTag = DotNetGuidCodec.ToMixedEndianBytes(lockGuid);
            client.RegisterLock(lockToken, subPath, rm.AckId);

            var appProps = new Dictionary<string, string>(StringComparer.Ordinal);
            if (envAppProps is not null)
            {
                foreach (var (k, v) in envAppProps)
                {
                    if (!ServiceBusClient.IsReservedApplicationProperty(k))
                    {
                        appProps[k] = v.ValueKind == JsonValueKind.String ? (v.GetString() ?? "") : v.GetRawText();
                    }
                }
            }
            foreach (var (k, v) in attrs)
            {
                if (!ServiceBusClient.IsReservedApplicationProperty(k) && !appProps.ContainsKey(k))
                {
                    appProps[k] = v;
                }
            }

            long seqNum = ServiceBusClient.GetPositiveLongProp(envProps, "SequenceNumber");
            if (seqNum <= 0 && attrs.TryGetValue("_sb_seq", out var seqStr) && long.TryParse(seqStr, out var parsedSeq) && parsedSeq > 0)
            {
                seqNum = parsedSeq;
            }
            if (seqNum <= 0)
            {
                seqNum = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
            }

            var msgId = ServiceBusClient.GetStringProp(envProps, "MessageId")
                ?? (attrs.TryGetValue("_sb_id", out var sbId) ? sbId : null)
                ?? (attrs.TryGetValue("ce-id", out var ceId) ? ceId : null)
                ?? rm.Message.MessageId;
            var subject = ServiceBusClient.GetStringProp(envProps, "Subject")
                ?? ServiceBusClient.GetStringProp(envProps, "Label")
                ?? attrs.GetValueOrDefault("_sb_subject")
                ?? attrs.GetValueOrDefault("ce-subject");
            var contentType = ServiceBusClient.GetStringProp(envProps, "ContentType") ?? attrs.GetValueOrDefault("content-type");
            var correlationId = ServiceBusClient.GetStringProp(envProps, "CorrelationId") ?? attrs.GetValueOrDefault("correlation-id");

            outMsgs.Add(new ServiceBusReceivedMessage(
                body,
                msgId,
                lockToken,
                deliveryTag,
                seqNum,
                Math.Max(1, rm.DeliveryAttempt),
                subject,
                contentType,
                correlationId,
                string.IsNullOrEmpty(msgSession) ? null : msgSession,
                appProps));
        }
        return outMsgs;
    }

    public async Task CompleteMessageAsync(ServiceBusReceivedMessage message, CancellationToken ct = default)
    {
        if (!client.TryConsumeLock(message.LockToken, out var info))
        {
            throw new MessageLockLostException();
        }
        try
        {
            await client.Transport.AcknowledgeAsync(info.SubscriptionPath, new[] { info.AckId }, client.CreateCallSettings("CompleteMessage", ct), ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }
    }

    public async Task AbandonMessageAsync(ServiceBusReceivedMessage message, CancellationToken ct = default)
    {
        if (!client.TryConsumeLock(message.LockToken, out var info))
        {
            throw new MessageLockLostException();
        }
        try
        {
            await client.Transport.ModifyAckDeadlineAsync(info.SubscriptionPath, new[] { info.AckId }, 0, client.CreateCallSettings("AbandonMessage", ct), ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }
    }

    public async Task DeadLetterMessageAsync(ServiceBusReceivedMessage message, string? reason = null, string? errorDescription = null, CancellationToken ct = default)
    {
        if (!client.TryConsumeLock(message.LockToken, out var info))
        {
            throw new MessageLockLostException();
        }
        var attrs = new Dictionary<string, string>(StringComparer.Ordinal) { ["_sb_id"] = message.MessageId };
        if (reason is not null) attrs["DeadLetterReason"] = reason;
        if (errorDescription is not null) attrs["DeadLetterErrorDescription"] = errorDescription;
        client.StampAttributes(attrs, "DeadLetterMessage");
        var callSettings = client.CreateCallSettings("DeadLetterMessage", ct);
        try
        {
            await client.Transport.PublishAsync(DlqTopicPath(), ByteString.CopyFrom(message.Body), attrs, null, callSettings, ct).ConfigureAwait(false);
            await client.Transport.AcknowledgeAsync(info.SubscriptionPath, new[] { info.AckId }, callSettings, ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }
    }

    public async Task RenewMessageLockAsync(ServiceBusReceivedMessage message, int lockDurationSecondsOverride = ServiceBusClient.DefaultLockDurationSeconds, CancellationToken ct = default)
    {
        if (!client.TryGetLock(message.LockToken, out var info))
        {
            throw new MessageLockLostException();
        }
        try
        {
            await client.Transport.ModifyAckDeadlineAsync(
                info.SubscriptionPath,
                new[] { info.AckId },
                ServiceBusClient.ClampAckDeadline(lockDurationSecondsOverride),
                client.CreateCallSettings("RenewMessageLock", ct),
                ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }
    }
}

public class QueueClient : BridgeClient<PublisherServiceApiClient>, IDisposable
{
    public const int MaxMessageBytes = 65_536;

    private readonly SubscriberServiceApiClient _subscriber;
    private readonly IPubSubTransport _transport;
    private readonly ConcurrentDictionary<string, (string SubscriptionPath, string AckId)> _popReceipts;
    private readonly bool _ownsClient;
    private int _disposed;

    public string ProjectId { get; }
    public string AccountName { get; }
    public string QueueName { get; }

    public QueueClient(
        PublisherServiceApiClient? publisherClient = null,
        SubscriberServiceApiClient? subscriberClient = null,
        IPubSubTransport? transport = null,
        string projectId = "cloud-migration-bridges",
        string accountName = "devstoreaccount1",
        string queueName = "workitems",
        SchemaMode? schemaMode = null,
        AuditActor? boundAuditActor = null)
        : this(
            publisherClient ?? ServiceBusClientHelpers.CreateOfflineSafePublisher(),
            subscriberClient ?? ServiceBusClientHelpers.CreateOfflineSafeSubscriber(),
            transport,
            projectId,
            accountName,
            queueName,
            schemaMode ?? SchemaModeExtensions.FromEnvironment(),
            boundAuditActor,
            new ConcurrentDictionary<string, (string, string)>(),
            ownsClient: publisherClient is null && transport is null)
    {
    }

    protected QueueClient(
        PublisherServiceApiClient publisherClient,
        SubscriberServiceApiClient subscriberClient,
        IPubSubTransport? transport,
        string projectId,
        string accountName,
        string queueName,
        SchemaMode schemaMode,
        AuditActor? boundAuditActor,
        ConcurrentDictionary<string, (string SubscriptionPath, string AckId)> popReceipts,
        bool ownsClient)
        : base(publisherClient, schemaMode, boundAuditActor)
    {
        _subscriber = subscriberClient ?? throw new ArgumentNullException(nameof(subscriberClient));
        _transport = transport ?? new GrpcPubSubTransport(publisherClient, subscriberClient);
        ProjectId = projectId;
        AccountName = accountName;
        QueueName = queueName;
        _popReceipts = popReceipts;
        _ownsClient = ownsClient;
    }

    public new QueueClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return CloneWithActor(actor);
    }

    protected virtual QueueClient CloneWithActor(AuditActor actor) =>
        new QueueClient(
            NativeClient,
            _subscriber,
            _transport,
            ProjectId,
            AccountName,
            QueueName,
            SchemaMode,
            actor,
            _popReceipts,
            ownsClient: false);

    private string TopicPath() =>
        $"projects/{ProjectId}/topics/azq-{ServiceBusClientHelpers.SanitizeId(AccountName)}-{ServiceBusClientHelpers.SanitizeId(QueueName)}";

    private string SubPath() =>
        $"projects/{ProjectId}/subscriptions/azq-{ServiceBusClientHelpers.SanitizeId(AccountName)}-{ServiceBusClientHelpers.SanitizeId(QueueName)}-sub";

    private CallSettings CreateCallSettings(string op, CancellationToken ct)
    {
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = $"storagequeue.{op}" });
        if (string.IsNullOrEmpty(headers.RequestReason))
        {
            return CallSettings.FromCancellationToken(ct);
        }
        return CallSettings.FromCancellationToken(ct)
            .WithHeader(AuditSanitizer.MetadataRequestReason, headers.RequestReason);
    }

    public async Task CreateAsync(CancellationToken ct = default)
    {
        var cs = CreateCallSettings("CreateQueue", ct);
        try { await _transport.CreateTopicAsync(TopicPath(), cs, ct).ConfigureAwait(false); }
        catch (Exception ex) when (PubSubErrorMapper.IsAlreadyExists(ex)) { }
        catch (Exception ex) { throw PubSubErrorMapper.Map(ex); }

        try { await _transport.CreateSubscriptionAsync(SubPath(), TopicPath(), false, cs, ct).ConfigureAwait(false); }
        catch (Exception ex) when (PubSubErrorMapper.IsAlreadyExists(ex)) { }
        catch (Exception ex) { throw PubSubErrorMapper.Map(ex); }
    }

    public async Task<QueueMessage> SendMessageAsync(string content, CancellationToken ct = default)
    {
        var raw = System.Text.Encoding.UTF8.GetBytes(content);
        if (raw.Length > MaxMessageBytes)
        {
            throw new MessageSizeExceededException($"Queue message {raw.Length} exceeds {MaxMessageBytes} bytes.");
        }
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "storagequeue.SendMessage" });
        var attrs = new Dictionary<string, string>(headers.PubSubAttributes, StringComparer.Ordinal)
        {
            ["_qs_queue"] = QueueName,
        };
        try
        {
            var id = await _transport.PublishAsync(TopicPath(), ByteString.CopyFrom(raw), attrs, null, CreateCallSettings("SendMessage", ct), ct).ConfigureAwait(false);
            return new QueueMessage(id, content, $"pop-{Guid.NewGuid():N}", 0);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }
    }

    public async Task<IReadOnlyList<QueueMessage>> ReceiveMessagesAsync(int maxMessages = 1, int visibilityTimeoutSeconds = 30, CancellationToken ct = default)
    {
        if (maxMessages is < 1 or > 32) throw new InvalidArgumentException("maxMessages must be 1..32.");
        var sp = SubPath();
        var cs = CreateCallSettings("ReceiveMessages", ct);
        IReadOnlyList<ReceivedMessage> pulled;
        try
        {
            pulled = await _transport.PullAsync(sp, maxMessages, cs, ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }
        var clamped = ServiceBusClient.ClampAckDeadline(visibilityTimeoutSeconds);
        var outMsgs = new List<QueueMessage>(pulled.Count);
        foreach (var rm in pulled)
        {
            try
            {
                await _transport.ModifyAckDeadlineAsync(sp, new[] { rm.AckId }, clamped, cs, ct).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                throw PubSubErrorMapper.Map(ex);
            }
            var pop = $"pop-{Guid.NewGuid():N}";
            _popReceipts[$"{rm.Message.MessageId}:{pop}"] = (sp, rm.AckId);
            outMsgs.Add(new QueueMessage(rm.Message.MessageId, rm.Message.Data.ToStringUtf8(), pop, Math.Max(1, rm.DeliveryAttempt)));
        }
        return outMsgs;
    }

    public async Task<string> UpdateMessageAsync(string messageId, string popReceipt, int visibilityTimeoutSeconds = 30, CancellationToken ct = default)
    {
        if (!_popReceipts.TryRemove($"{messageId}:{popReceipt}", out var info))
        {
            throw new PopReceiptMismatchException();
        }
        try
        {
            await _transport.ModifyAckDeadlineAsync(info.SubscriptionPath, new[] { info.AckId }, ServiceBusClient.ClampAckDeadline(visibilityTimeoutSeconds), CreateCallSettings("UpdateMessage", ct), ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }
        var nextPop = $"pop-{Guid.NewGuid():N}";
        _popReceipts[$"{messageId}:{nextPop}"] = info;
        return nextPop;
    }

    public async Task DeleteMessageAsync(string messageId, string popReceipt, CancellationToken ct = default)
    {
        if (!_popReceipts.TryRemove($"{messageId}:{popReceipt}", out var info))
        {
            throw new PopReceiptMismatchException();
        }
        try
        {
            await _transport.AcknowledgeAsync(info.SubscriptionPath, new[] { info.AckId }, CreateCallSettings("DeleteMessage", ct), ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }
    }

    protected virtual void Dispose(bool disposing)
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }
        if (disposing && _ownsClient)
        {
            // No unmanaged resources to tear down synchronously
        }
    }

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }
}
