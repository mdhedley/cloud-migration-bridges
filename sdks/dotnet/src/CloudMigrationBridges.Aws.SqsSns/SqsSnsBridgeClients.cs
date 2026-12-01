using System.Collections.Concurrent;
using System.Text;
using CloudMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Apis.Auth.OAuth2;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;

namespace CloudMigrationBridges.Aws.SqsSns;

public interface IPubSubTransport
{
    Task<string> PublishAsync(
        string topicPath,
        ByteString data,
        IReadOnlyDictionary<string, string> attributes,
        string? orderingKey,
        CallSettings callSettings,
        CancellationToken ct);

    Task<IReadOnlyList<ReceivedMessage>> PullAsync(
        string subscriptionPath,
        int maxMessages,
        CallSettings callSettings,
        CancellationToken ct);

    Task AcknowledgeAsync(
        string subscriptionPath,
        IEnumerable<string> ackIds,
        CallSettings callSettings,
        CancellationToken ct);

    Task ModifyAckDeadlineAsync(
        string subscriptionPath,
        IEnumerable<string> ackIds,
        int ackDeadlineSeconds,
        CallSettings callSettings,
        CancellationToken ct);
}

internal sealed class GcpPubSubTransport(
    PublisherServiceApiClient publisher,
    SubscriberServiceApiClient subscriber) : IPubSubTransport
{
    public async Task<string> PublishAsync(
        string topicPath,
        ByteString data,
        IReadOnlyDictionary<string, string> attributes,
        string? orderingKey,
        CallSettings callSettings,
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
        var resp = await publisher.PublishAsync(
            new PublishRequest { Topic = topicPath, Messages = { msg } },
            callSettings.WithCancellationToken(ct)).ConfigureAwait(false);
        return resp.MessageIds.Count > 0 ? resp.MessageIds[0] : Guid.NewGuid().ToString("N");
    }

    public async Task<IReadOnlyList<ReceivedMessage>> PullAsync(
        string subscriptionPath,
        int maxMessages,
        CallSettings callSettings,
        CancellationToken ct)
    {
        var resp = await subscriber.PullAsync(
            new PullRequest { Subscription = subscriptionPath, MaxMessages = maxMessages },
            callSettings.WithCancellationToken(ct)).ConfigureAwait(false);
        return resp.ReceivedMessages;
    }

    public Task AcknowledgeAsync(
        string subscriptionPath,
        IEnumerable<string> ackIds,
        CallSettings callSettings,
        CancellationToken ct) =>
        subscriber.AcknowledgeAsync(
            new AcknowledgeRequest { Subscription = subscriptionPath, AckIds = { ackIds } },
            callSettings.WithCancellationToken(ct));

    public Task ModifyAckDeadlineAsync(
        string subscriptionPath,
        IEnumerable<string> ackIds,
        int ackDeadlineSeconds,
        CallSettings callSettings,
        CancellationToken ct) =>
        subscriber.ModifyAckDeadlineAsync(
            new ModifyAckDeadlineRequest
            {
                Subscription = subscriptionPath,
                AckIds = { ackIds },
                AckDeadlineSeconds = ackDeadlineSeconds,
            },
            callSettings.WithCancellationToken(ct));
}

public sealed class SqsSnsBridgeOptions
{
    public string ProjectId { get; init; } = "local-project";
    public SchemaMode SchemaMode { get; init; } = SchemaMode.BilingualNative;
    public AuditActor? BoundAuditActor { get; init; }
    public PublisherServiceApiClient? PublisherClient { get; init; }
    public SubscriberServiceApiClient? SubscriberClient { get; init; }
    public IPubSubTransport? Transport { get; init; }
    public string ReceiptSecret { get; init; } = "cloud-migration-bridges-stage2-sqs-receipt-secret";
    public string EndpointBaseUrl { get; init; } = "http://localhost:8083/000000000000";
}

public sealed record SqsSendMessageResult(
    string MessageId,
    string MD5OfMessageBody,
    string? MD5OfMessageAttributes,
    string? SequenceNumber);

public sealed record SqsBatchEntry(
    string Id,
    string MessageBody,
    IReadOnlyDictionary<string, SqsMessageAttributeValue>? MessageAttributes = null,
    string? MessageGroupId = null,
    string? MessageDeduplicationId = null,
    int DelaySeconds = 0);

public sealed record SqsBatchSuccess(
    string Id,
    string MessageId,
    string MD5OfMessageBody,
    string? MD5OfMessageAttributes,
    string? SequenceNumber);

public sealed record SqsBatchFailure(string Id, bool SenderFault, string Code, string Message);

public sealed record SqsSendMessageBatchResult(
    IReadOnlyList<SqsBatchSuccess> Successful,
    IReadOnlyList<SqsBatchFailure> Failed);

public sealed record SqsReceivedMessage(
    string MessageId,
    string ReceiptHandle,
    string Body,
    string MD5OfBody,
    IReadOnlyDictionary<string, SqsMessageAttributeValue> MessageAttributes,
    string? MD5OfMessageAttributes,
    IReadOnlyDictionary<string, string> Attributes);

public class SqsBridgeClient : BridgeClient<PublisherServiceApiClient>, IDisposable
{
    public const int MaxMessageBytes = 262_144;
    public const int MaxBatchEntries = 10;
    public const int MaxVisibilityTimeoutSeconds = 43_200;
    public const int MaxWaitTimeSeconds = 20;
    private const long PurgeCooldownMs = 60_000;

    private readonly SqsSnsBridgeOptions _options;
    private readonly IPubSubTransport _transport;
    private readonly ReceiptCodec _codec;
    private readonly string _endpointBaseUrl;
    private readonly ConcurrentDictionary<string, long> _purgeTimestamps;
    private bool _disposed;

    public string ProjectId { get; }
    public SubscriberServiceApiClient NativeSubscriberClient { get; }

    public SqsBridgeClient(SqsSnsBridgeOptions? options = null)
        : this(
            options ?? new SqsSnsBridgeOptions(),
            null,
            null,
            null,
            new ConcurrentDictionary<string, long>(StringComparer.Ordinal))
    {
    }

    private SqsBridgeClient(
        SqsSnsBridgeOptions options,
        PublisherServiceApiClient? sharedPub,
        SubscriberServiceApiClient? sharedSub,
        IPubSubTransport? sharedTransport,
        ConcurrentDictionary<string, long> purgeTimestamps)
        : base(
            sharedPub ?? options.PublisherClient ?? CreateOfflinePublisher(options),
            options.SchemaMode,
            options.BoundAuditActor)
    {
        _options = options;
        ProjectId = options.ProjectId;
        NativeSubscriberClient = sharedSub ?? options.SubscriberClient ?? CreateOfflineSubscriber(options);
        _transport = sharedTransport ?? options.Transport ?? new GcpPubSubTransport(NativeClient, NativeSubscriberClient);
        _codec = new ReceiptCodec(options.ReceiptSecret);
        _endpointBaseUrl = options.EndpointBaseUrl.TrimEnd('/');
        _purgeTimestamps = purgeTimestamps;
    }

    internal static PublisherServiceApiClient CreateOfflinePublisher(SqsSnsBridgeOptions _) =>
        new PublisherServiceApiClientBuilder
        {
            Credential = GoogleCredential.FromAccessToken("offline-stage2-placeholder"),
        }.Build();

    internal static SubscriberServiceApiClient CreateOfflineSubscriber(SqsSnsBridgeOptions _) =>
        new SubscriberServiceApiClientBuilder
        {
            Credential = GoogleCredential.FromAccessToken("offline-stage2-placeholder"),
        }.Build();

    public new SqsBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new SqsBridgeClient(
            new SqsSnsBridgeOptions
            {
                ProjectId = ProjectId,
                SchemaMode = SchemaMode,
                BoundAuditActor = actor,
                PublisherClient = NativeClient,
                SubscriberClient = NativeSubscriberClient,
                Transport = _transport,
                ReceiptSecret = _options.ReceiptSecret,
                EndpointBaseUrl = _endpointBaseUrl,
            },
            NativeClient,
            NativeSubscriberClient,
            _transport,
            _purgeTimestamps);
    }

    public string GetQueueUrl(string queueName) => $"{_endpointBaseUrl}/{ExtractQueueName(queueName)}";

    public async Task<SqsSendMessageResult> SendMessageAsync(
        string queueUrl,
        string messageBody,
        IReadOnlyDictionary<string, SqsMessageAttributeValue>? messageAttributes = null,
        string? messageGroupId = null,
        string? messageDeduplicationId = null,
        int delaySeconds = 0,
        CancellationToken ct = default)
    {
        var qName = ExtractQueueName(queueUrl);
        var isFifo = qName.EndsWith(".fifo", StringComparison.Ordinal);
        if (!isFifo && (!string.IsNullOrEmpty(messageGroupId) || !string.IsNullOrEmpty(messageDeduplicationId)))
        {
            throw new InvalidParameterValueException("MessageGroupId/MessageDeduplicationId only allowed for .fifo queues.");
        }
        if (isFifo && string.IsNullOrWhiteSpace(messageGroupId))
        {
            throw new InvalidParameterValueException("MessageGroupId is required for .fifo queues.");
        }
        if (delaySeconds is < 0 or > 900)
        {
            throw new InvalidParameterValueException("DelaySeconds must be between 0 and 900.");
        }
        var body = messageBody ?? "";
        var totalBytes = System.Text.Encoding.UTF8.GetByteCount(body) + AttrByteSize(messageAttributes);
        if (totalBytes > MaxMessageBytes)
        {
            throw new InvalidParameterValueException($"Message length {totalBytes} exceeds maximum {MaxMessageBytes} bytes.");
        }

        var attrs = EncodeAttributes(messageAttributes);
        if (delaySeconds > 0)
        {
            attrs["_sqs_deliver_after_ms"] = DateTimeOffset.UtcNow.AddSeconds(delaySeconds).ToUnixTimeMilliseconds().ToString();
        }
        if (!string.IsNullOrEmpty(messageDeduplicationId))
        {
            attrs["_dedup_id"] = messageDeduplicationId;
        }
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "sqs.SendMessage" });
        var stamped = StampAuditAttributes(attrs, headers);
        var callSettings = CreateCallSettings(headers);

        try
        {
            var msgId = await _transport.PublishAsync(
                TopicPath(qName),
                ByteString.CopyFromUtf8(body),
                stamped,
                messageGroupId,
                callSettings,
                ct).ConfigureAwait(false);
            var attrMd5 = SqsMd5.Md5OfMessageAttributes(messageAttributes);
            return new SqsSendMessageResult(
                msgId,
                SqsMd5.Md5OfMessageBody(body),
                string.IsNullOrEmpty(attrMd5) ? null : attrMd5,
                isFifo ? DateTimeOffset.UtcNow.Ticks.ToString() : null);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex, isSns: false);
        }
    }

    public async Task<SqsSendMessageBatchResult> SendMessageBatchAsync(
        string queueUrl,
        IReadOnlyList<SqsBatchEntry> entries,
        CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(entries);
        if (entries.Count == 0)
        {
            throw new EmptyBatchRequestException();
        }
        if (entries.Count > MaxBatchEntries)
        {
            throw new TooManyEntriesInBatchRequestException();
        }
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var totalBytes = 0;
        foreach (var entry in entries)
        {
            if (string.IsNullOrEmpty(entry.Id) || !seen.Add(entry.Id))
            {
                throw new BatchEntryIdsNotDistinctException($"Duplicate or empty batch Id: {entry.Id}");
            }
            totalBytes += System.Text.Encoding.UTF8.GetByteCount(entry.MessageBody ?? "") + AttrByteSize(entry.MessageAttributes);
        }
        if (totalBytes > MaxMessageBytes)
        {
            throw new BatchRequestTooLongException();
        }

        var successful = new List<SqsBatchSuccess>(entries.Count);
        var failed = new List<SqsBatchFailure>();
        foreach (var entry in entries)
        {
            try
            {
                var res = await SendMessageAsync(
                    queueUrl,
                    entry.MessageBody,
                    entry.MessageAttributes,
                    entry.MessageGroupId,
                    entry.MessageDeduplicationId,
                    entry.DelaySeconds,
                    ct).ConfigureAwait(false);
                successful.Add(new SqsBatchSuccess(
                    entry.Id, res.MessageId, res.MD5OfMessageBody, res.MD5OfMessageAttributes, res.SequenceNumber));
            }
            catch (InvalidParameterValueException ex)
            {
                failed.Add(new SqsBatchFailure(entry.Id, true, ex.Code, ex.Message));
            }
        }
        return new SqsSendMessageBatchResult(successful, failed);
    }

    public async Task<IReadOnlyList<SqsReceivedMessage>> ReceiveMessageAsync(
        string queueUrl,
        int maxNumberOfMessages = 1,
        int visibilityTimeout = 30,
        int waitTimeSeconds = 0,
        IReadOnlyList<string>? messageAttributeNames = null,
        IReadOnlyList<string>? attributeNames = null,
        CancellationToken ct = default)
    {
        if (maxNumberOfMessages is < 1 or > MaxBatchEntries)
        {
            throw new InvalidParameterValueException("MaxNumberOfMessages must be between 1 and 10.");
        }
        if (visibilityTimeout is < 0 or > MaxVisibilityTimeoutSeconds)
        {
            throw new InvalidParameterValueException("VisibilityTimeout must be between 0 and 43200.");
        }
        if (waitTimeSeconds is < 0 or > MaxWaitTimeSeconds)
        {
            throw new InvalidParameterValueException("WaitTimeSeconds must be between 0 and 20.");
        }

        var qName = ExtractQueueName(queueUrl);
        var subPath = SubscriptionPath(qName);
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "sqs.ReceiveMessage" });
        var callSettings = CreateCallSettings(headers);

        try
        {
            var pulled = await _transport.PullAsync(subPath, maxNumberOfMessages, callSettings, ct).ConfigureAwait(false);
            var wantSys = attributeNames is not null &&
                (attributeNames.Contains("All") || attributeNames.Contains("ApproximateReceiveCount"));
            var outMsgs = new List<SqsReceivedMessage>(pulled.Count);
            foreach (var rm in pulled)
            {
                var msg = rm.Message;
                var body = msg.Data.ToStringUtf8();
                var userAttrs = DecodeAttributes(msg.Attributes, messageAttributeNames);
                var rh = _codec.Encode(new ReceiptPayload(
                    qName,
                    Guid.NewGuid().ToString("N"),
                    DateTimeOffset.UtcNow.AddSeconds(visibilityTimeout).ToUnixTimeMilliseconds(),
                    rm.AckId));
                if (visibilityTimeout != 30)
                {
                    await _transport.ModifyAckDeadlineAsync(
                        subPath, [rm.AckId], Math.Min(visibilityTimeout, 600), callSettings, ct).ConfigureAwait(false);
                }
                var attrMd5 = SqsMd5.Md5OfMessageAttributes(userAttrs);
                var actorSub = AuditSanitizer.ExtractPubSubActorSubject(msg.Attributes);
                var sysAttrs = new Dictionary<string, string>(StringComparer.Ordinal);
                if (wantSys)
                {
                    sysAttrs["ApproximateReceiveCount"] = Math.Max(1, rm.DeliveryAttempt).ToString();
                    if (!string.IsNullOrEmpty(actorSub))
                    {
                        sysAttrs["AWSTraceHeader"] = actorSub;
                    }
                }
                outMsgs.Add(new SqsReceivedMessage(
                    msg.MessageId,
                    rh,
                    body,
                    SqsMd5.Md5OfMessageBody(body),
                    userAttrs,
                    string.IsNullOrEmpty(attrMd5) ? null : attrMd5,
                    sysAttrs));
            }
            return outMsgs;
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex, isSns: false);
        }
    }

    public async Task DeleteMessageAsync(string queueUrl, string receiptHandle, CancellationToken ct = default)
    {
        var qName = ExtractQueueName(queueUrl);
        var payload = _codec.Decode(receiptHandle, qName);
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "sqs.DeleteMessage" });
        try
        {
            await _transport.AcknowledgeAsync(
                SubscriptionPath(qName), [payload.AckId], CreateCallSettings(headers), ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex, isSns: false);
        }
    }

    public async Task ChangeMessageVisibilityAsync(
        string queueUrl,
        string receiptHandle,
        int visibilityTimeout,
        CancellationToken ct = default)
    {
        if (visibilityTimeout is < 0 or > MaxVisibilityTimeoutSeconds)
        {
            throw new InvalidParameterValueException("VisibilityTimeout must be between 0 and 43200.");
        }
        var qName = ExtractQueueName(queueUrl);
        var payload = _codec.Decode(receiptHandle, qName);
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "sqs.ChangeMessageVisibility" });
        try
        {
            await _transport.ModifyAckDeadlineAsync(
                SubscriptionPath(qName),
                [payload.AckId],
                Math.Min(visibilityTimeout, 600),
                CreateCallSettings(headers),
                ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex, isSns: false);
        }
    }

    public void PurgeQueue(string queueUrl)
    {
        var qName = ExtractQueueName(queueUrl);
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        if (_purgeTimestamps.TryGetValue(qName, out var last) && (now - last) < PurgeCooldownMs)
        {
            throw new PurgeQueueInProgressException();
        }
        _purgeTimestamps[qName] = now;
    }

    private Dictionary<string, string> StampAuditAttributes(Dictionary<string, string> attrs, AuditHeaders headers)
    {
        var actor = EffectiveAuditActor;
        if (actor is not null && !string.IsNullOrWhiteSpace(actor.Actor))
        {
            return AuditSanitizer.InjectPubSubAuditAttributes(attrs, actor.Actor);
        }
        foreach (var (k, v) in headers.PubSubAttributes)
        {
            attrs[k] = v;
        }
        return attrs;
    }

    private static CallSettings CreateCallSettings(AuditHeaders headers)
    {
        if (string.IsNullOrEmpty(headers.RequestReason))
        {
            return CallSettings.FromCancellationToken(CancellationToken.None);
        }
        return CallSettings.FromHeaderMutation(md =>
        {
            if (!md.Any(e => string.Equals(e.Key, AuditSanitizer.MetadataRequestReason, StringComparison.OrdinalIgnoreCase)))
            {
                md.Add(AuditSanitizer.MetadataRequestReason, headers.RequestReason);
            }
        });
    }

    private string TopicPath(string queueName) => $"projects/{ProjectId}/topics/sqs-{queueName.Replace('.', '-')}";
    private string SubscriptionPath(string queueName) => $"projects/{ProjectId}/subscriptions/sqs-{queueName.Replace('.', '-')}";

    private static string ExtractQueueName(string queueUrlOrName)
    {
        var trimmed = (queueUrlOrName ?? "").Trim().TrimEnd('/');
        var idx = trimmed.LastIndexOf('/');
        return idx >= 0 ? trimmed[(idx + 1)..] : trimmed;
    }

    private static Dictionary<string, string> EncodeAttributes(
        IReadOnlyDictionary<string, SqsMessageAttributeValue>? attrs)
    {
        var output = new Dictionary<string, string>(StringComparer.Ordinal);
        if (attrs is null) return output;
        foreach (var (k, v) in attrs)
        {
            if (SqsMd5.IsInternalSqsAttribute(k)) continue;
            var dt = string.IsNullOrEmpty(v.DataType) ? "String" : v.DataType;
            output[$"_t.{k}"] = dt;
            output[k] = dt.StartsWith("Binary", StringComparison.Ordinal)
                ? Convert.ToBase64String(v.BinaryValue ?? [])
                : (v.StringValue ?? "");
        }
        return output;
    }

    private static Dictionary<string, SqsMessageAttributeValue> DecodeAttributes(
        IReadOnlyDictionary<string, string>? attrs,
        IReadOnlyList<string>? requestedNames)
    {
        var decoded = new Dictionary<string, SqsMessageAttributeValue>(StringComparer.Ordinal);
        if (attrs is null || attrs.Count == 0) return decoded;
        foreach (var (k, v) in attrs)
        {
            if (SqsMd5.IsInternalSqsAttribute(k)) continue;
            var dt = attrs.TryGetValue($"_t.{k}", out var t) ? t : "String";
            decoded[k] = dt.StartsWith("Binary", StringComparison.Ordinal)
                ? new SqsMessageAttributeValue(dt, null, Convert.FromBase64String(v))
                : new SqsMessageAttributeValue(dt, v, null);
        }
        if (requestedNames is null || requestedNames.Count == 0 || requestedNames.Contains("All") || requestedNames.Contains(".*"))
        {
            return decoded;
        }
        var filtered = new Dictionary<string, SqsMessageAttributeValue>(StringComparer.Ordinal);
        foreach (var (k, v) in decoded)
        {
            if (requestedNames.Any(p => p == k || (p.EndsWith(".*", StringComparison.Ordinal) && k.StartsWith(p[..^2], StringComparison.Ordinal))))
            {
                filtered[k] = v;
            }
        }
        return filtered;
    }

    private static int AttrByteSize(IReadOnlyDictionary<string, SqsMessageAttributeValue>? attrs)
    {
        if (attrs is null) return 0;
        var total = 0;
        foreach (var (k, v) in attrs)
        {
            total += System.Text.Encoding.UTF8.GetByteCount(k) + System.Text.Encoding.UTF8.GetByteCount(v.DataType);
            total += v.DataType.StartsWith("Binary", StringComparison.Ordinal)
                ? (v.BinaryValue?.Length ?? 0)
                : System.Text.Encoding.UTF8.GetByteCount(v.StringValue ?? "");
        }
        return total;
    }

    protected virtual void Dispose(bool disposing)
    {
        if (_disposed) return;
        _disposed = true;
    }

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }
}

public class SnsBridgeClient : BridgeClient<PublisherServiceApiClient>, IDisposable
{
    private readonly SqsSnsBridgeOptions _options;
    private readonly IPubSubTransport _transport;
    private bool _disposed;

    public string ProjectId { get; }

    public SnsBridgeClient(SqsSnsBridgeOptions? options = null)
        : this(options ?? new SqsSnsBridgeOptions(), null, null)
    {
    }

    private SnsBridgeClient(
        SqsSnsBridgeOptions options,
        PublisherServiceApiClient? sharedPub,
        IPubSubTransport? sharedTransport)
        : base(
            sharedPub ?? options.PublisherClient ?? SqsBridgeClient.CreateOfflinePublisher(options),
            options.SchemaMode,
            options.BoundAuditActor)
    {
        _options = options;
        ProjectId = options.ProjectId;
        if (sharedTransport is not null)
        {
            _transport = sharedTransport;
        }
        else if (options.Transport is not null)
        {
            _transport = options.Transport;
        }
        else
        {
            var sub = options.SubscriberClient ?? SqsBridgeClient.CreateOfflineSubscriber(options);
            _transport = new GcpPubSubTransport(NativeClient, sub);
        }
    }

    public new SnsBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new SnsBridgeClient(
            new SqsSnsBridgeOptions
            {
                ProjectId = ProjectId,
                SchemaMode = SchemaMode,
                BoundAuditActor = actor,
                PublisherClient = NativeClient,
                Transport = _transport,
            },
            NativeClient,
            _transport);
    }

    public async Task<string> PublishAsync(
        string topicArn,
        string message,
        string? subject = null,
        IReadOnlyDictionary<string, SqsMessageAttributeValue>? messageAttributes = null,
        string? messageGroupId = null,
        CancellationToken ct = default)
    {
        var topicName = ExtractTopicName(topicArn);
        if (string.IsNullOrEmpty(topicName))
        {
            throw new InvalidParameterValueException("TopicArn is required.");
        }
        var attrs = new Dictionary<string, string>(StringComparer.Ordinal);
        if (!string.IsNullOrEmpty(subject))
        {
            attrs["Subject"] = subject;
        }
        if (messageAttributes is not null)
        {
            foreach (var (k, v) in messageAttributes)
            {
                if (SqsMd5.IsInternalSqsAttribute(k)) continue;
                var dt = string.IsNullOrEmpty(v.DataType) ? "String" : v.DataType;
                attrs[$"_t.{k}"] = dt;
                attrs[k] = dt.StartsWith("Binary", StringComparison.Ordinal)
                    ? Convert.ToBase64String(v.BinaryValue ?? [])
                    : (v.StringValue ?? "");
            }
        }

        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "sns.Publish" });
        var actor = EffectiveAuditActor;
        if (actor is not null && !string.IsNullOrWhiteSpace(actor.Actor))
        {
            attrs = AuditSanitizer.InjectPubSubAuditAttributes(attrs, actor.Actor);
        }
        else
        {
            foreach (var (k, v) in headers.PubSubAttributes)
            {
                attrs[k] = v;
            }
        }

        var callSettings = string.IsNullOrEmpty(headers.RequestReason)
            ? CallSettings.FromCancellationToken(ct)
            : CallSettings.FromHeaderMutation(md => md.Add(AuditSanitizer.MetadataRequestReason, headers.RequestReason));

        try
        {
            return await _transport.PublishAsync(
                $"projects/{ProjectId}/topics/sns-{topicName.Replace('.', '-')}",
                ByteString.CopyFromUtf8(message ?? ""),
                attrs,
                messageGroupId,
                callSettings,
                ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex, isSns: true);
        }
    }

    private static string ExtractTopicName(string arnOrName)
    {
        var trimmed = (arnOrName ?? "").Trim();
        var colon = trimmed.LastIndexOf(':');
        if (colon >= 0) return trimmed[(colon + 1)..];
        var slash = trimmed.LastIndexOf('/');
        return slash >= 0 ? trimmed[(slash + 1)..] : trimmed;
    }

    protected virtual void Dispose(bool disposing)
    {
        if (_disposed) return;
        _disposed = true;
    }

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }
}
