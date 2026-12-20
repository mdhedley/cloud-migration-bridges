using System.Collections.Concurrent;
using System.Text;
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
            if (msg.ApplicationProperties is not null)
            {
                foreach (var (k, v) in msg.ApplicationProperties)
                {
                    attrs[k] = Convert.ToString(v) ?? "";
                }
            }
            client.StampAttributes(attrs, "SendMessage");
            try
            {
                var id = await client.Transport.PublishAsync(
                    topicPath,
                    ByteString.CopyFrom(msg.Body),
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
            var msgSession = attrs.TryGetValue("_sb_session_id", out var sid) ? sid : rm.Message.OrderingKey;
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
            foreach (var (k, v) in attrs)
            {
                if (!ServiceBusClient.IsReservedApplicationProperty(k))
                {
                    appProps[k] = v;
                }
            }

            outMsgs.Add(new ServiceBusReceivedMessage(
                rm.Message.Data.ToByteArray(),
                attrs.TryGetValue("_sb_id", out var sbId) ? sbId : rm.Message.MessageId,
                lockToken,
                deliveryTag,
                DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                Math.Max(1, rm.DeliveryAttempt),
                attrs.GetValueOrDefault("_sb_subject"),
                attrs.GetValueOrDefault("content-type"),
                attrs.GetValueOrDefault("correlation-id"),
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
