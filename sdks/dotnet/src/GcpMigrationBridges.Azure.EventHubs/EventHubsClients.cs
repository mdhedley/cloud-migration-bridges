using System.Collections.Concurrent;
using System.Text;
using GcpMigrationBridges.Core;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;

namespace GcpMigrationBridges.Azure.EventHubs;

public sealed record EventData(
    ReadOnlyMemory<byte> Body,
    string? ContentType = null,
    string? MessageId = null,
    string? CorrelationId = null,
    IReadOnlyDictionary<string, string>? Properties = null)
{
    public EventData(string body)
        : this(System.Text.Encoding.UTF8.GetBytes(body), "text/plain; charset=utf-8")
    {
    }
}

public enum EventPositionKind
{
    Earliest,
    Latest,
    Offset,
    SequenceNumber,
    EnqueuedTime,
}

public sealed record EventPosition(
    EventPositionKind Kind,
    string? Offset = null,
    long? SequenceNumber = null,
    DateTimeOffset? EnqueuedTime = null,
    bool IsInclusive = true)
{
    public static EventPosition Earliest { get; } = new(EventPositionKind.Earliest, IsInclusive: true);
    public static EventPosition Latest { get; } = new(EventPositionKind.Latest, IsInclusive: false);
    public static EventPosition FromOffset(string offset, bool isInclusive = true) =>
        new(EventPositionKind.Offset, Offset: offset, IsInclusive: isInclusive);
    public static EventPosition FromSequenceNumber(long sequenceNumber, bool isInclusive = true) =>
        new(EventPositionKind.SequenceNumber, SequenceNumber: sequenceNumber, IsInclusive: isInclusive);
    public static EventPosition FromEnqueuedTime(DateTimeOffset enqueuedTime) =>
        new(EventPositionKind.EnqueuedTime, EnqueuedTime: enqueuedTime, IsInclusive: true);
}

public sealed record ReceivedEvent(
    ReadOnlyMemory<byte> Body,
    long SequenceNumber,
    string Offset,
    DateTimeOffset EnqueuedTime,
    string PartitionId,
    string? PartitionKey,
    string? MessageId,
    string? CorrelationId,
    string? ContentType,
    IReadOnlyDictionary<string, string> Properties,
    string AckId,
    string SubscriptionPath)
{
    public string BodyAsString() => System.Text.Encoding.UTF8.GetString(Body.Span);
}

public sealed record PartitionProperties(
    string EventHubName,
    string Id,
    long BeginningSequenceNumber,
    long LastEnqueuedSequenceNumber,
    string LastEnqueuedOffset,
    DateTimeOffset LastEnqueuedTime,
    bool IsEmpty);

public interface IEventHubsPubSubTransport
{
    Task<IReadOnlyList<string>> PublishAsync(
        string topicName,
        IReadOnlyList<PubsubMessage> messages,
        CallSettings? callSettings,
        CancellationToken ct);

    Task SeekAsync(string subscriptionName, DateTimeOffset time, CallSettings? callSettings, CancellationToken ct);

    Task<IReadOnlyList<ReceivedMessage>> PullAsync(
        string subscriptionName,
        int maxMessages,
        CallSettings? callSettings,
        CancellationToken ct);

    Task AcknowledgeAsync(
        string subscriptionName,
        IEnumerable<string> ackIds,
        CallSettings? callSettings,
        CancellationToken ct);
}

internal sealed class GcpEventHubsPubSubTransport(
    PublisherServiceApiClient publisher,
    SubscriberServiceApiClient subscriber) : IEventHubsPubSubTransport
{
    public async Task<IReadOnlyList<string>> PublishAsync(
        string topicName,
        IReadOnlyList<PubsubMessage> messages,
        CallSettings? callSettings,
        CancellationToken ct)
    {
        var cs = MergeCt(callSettings, ct);
        var resp = await publisher.PublishAsync(topicName, messages, cs).ConfigureAwait(false);
        return resp.MessageIds.ToList();
    }

    public async Task SeekAsync(
        string subscriptionName,
        DateTimeOffset time,
        CallSettings? callSettings,
        CancellationToken ct)
    {
        var req = new SeekRequest
        {
            Subscription = subscriptionName,
            Time = Timestamp.FromDateTimeOffset(time),
        };
        await subscriber.SeekAsync(req, MergeCt(callSettings, ct)).ConfigureAwait(false);
    }

    public async Task<IReadOnlyList<ReceivedMessage>> PullAsync(
        string subscriptionName,
        int maxMessages,
        CallSettings? callSettings,
        CancellationToken ct)
    {
        var req = new PullRequest
        {
            Subscription = subscriptionName,
            MaxMessages = maxMessages,
        };
        var resp = await subscriber.PullAsync(req, MergeCt(callSettings, ct)).ConfigureAwait(false);
        return resp.ReceivedMessages.ToList();
    }

    public async Task AcknowledgeAsync(
        string subscriptionName,
        IEnumerable<string> ackIds,
        CallSettings? callSettings,
        CancellationToken ct)
    {
        var req = new AcknowledgeRequest { Subscription = subscriptionName };
        req.AckIds.AddRange(ackIds);
        await subscriber.AcknowledgeAsync(req, MergeCt(callSettings, ct)).ConfigureAwait(false);
    }

    private static CallSettings MergeCt(CallSettings? callSettings, CancellationToken ct) =>
        callSettings is null ? CallSettings.FromCancellationToken(ct) : callSettings.WithCancellationToken(ct);
}

public sealed record EventHubsBridgeOptions
{
    public string ProjectId { get; init; } = "gcp-migration-bridges";
    public int PartitionCount { get; init; } = EventHubsBridgeClient.DefaultPartitionCount;
    public int MaxBatchBytes { get; init; } = EventHubsBridgeClient.DefaultMaxBatchBytes;
    public SchemaMode SchemaMode { get; init; } = SchemaModeExtensions.FromEnvironment();
    public AuditActor? BoundAuditActor { get; init; }
    public PublisherServiceApiClient? PublisherClient { get; init; }
    public SubscriberServiceApiClient? SubscriberClient { get; init; }
    public IEventHubsPubSubTransport? Transport { get; init; }
}

public sealed class EventDataBatch
{
    private readonly List<EventData> _events = [];

    internal EventDataBatch(string eventHubName, string? partitionId, string? partitionKey, int maxSizeInBytes)
    {
        EventHubName = eventHubName;
        PartitionId = partitionId;
        PartitionKey = partitionKey;
        MaxSizeInBytes = maxSizeInBytes;
    }

    public string EventHubName { get; }
    public string? PartitionId { get; }
    public string? PartitionKey { get; }
    public int MaxSizeInBytes { get; }
    public int Count => _events.Count;
    public int SizeInBytes { get; private set; }
    public IReadOnlyList<EventData> Events => _events;

    public bool TryAdd(EventData eventData)
    {
        ArgumentNullException.ThrowIfNull(eventData);
        var delta = eventData.Body.Length + 64;
        if (SizeInBytes + delta > MaxSizeInBytes)
        {
            return false;
        }
        _events.Add(eventData);
        SizeInBytes += delta;
        return true;
    }
}

public class EventHubsBridgeClient : BridgeClient<PublisherServiceApiClient>, IDisposable
{
    public const int DefaultPartitionCount = 4;
    public const int DefaultMaxBatchBytes = 1_048_576;
    public const string DefaultConsumerGroup = "$Default";
    private static readonly long EhEpochMs = new DateTimeOffset(2020, 1, 1, 0, 0, 0, TimeSpan.Zero).ToUnixTimeMilliseconds();

    private readonly EventHubsBridgeOptions _options;
    private readonly IEventHubsPubSubTransport _transport;
    private int _rrCounter;
    private long _seqCounter;
    private int _disposed;

    public string ProjectId { get; }
    public int PartitionCount { get; }
    public int MaxBatchBytes { get; }
    public SubscriberServiceApiClient NativeSubscriberClient { get; }

    public EventHubsBridgeClient(EventHubsBridgeOptions? options = null)
        : this(options ?? new EventHubsBridgeOptions(), null, null, null, null)
    {
    }

    protected EventHubsBridgeClient(
        EventHubsBridgeOptions options,
        PublisherServiceApiClient? sharedPub,
        SubscriberServiceApiClient? sharedSub,
        IEventHubsPubSubTransport? sharedTransport,
        AuditActor? boundActor)
        : base(
            sharedPub ?? options.PublisherClient ?? CreateOfflinePublisher(),
            options.SchemaMode,
            boundActor ?? options.BoundAuditActor)
    {
        if (options.PartitionCount < 1 || options.PartitionCount > 32)
        {
            throw new InvalidArgumentException($"PartitionCount must be between 1 and 32 (got {options.PartitionCount}).");
        }
        if (options.MaxBatchBytes < 65)
        {
            throw new InvalidArgumentException($"MaxBatchBytes must be >= 65 (got {options.MaxBatchBytes}).");
        }
        _options = options;
        ProjectId = options.ProjectId;
        PartitionCount = options.PartitionCount;
        MaxBatchBytes = options.MaxBatchBytes;
        NativeSubscriberClient = sharedSub ?? options.SubscriberClient ?? CreateOfflineSubscriber();
        _transport = sharedTransport ?? options.Transport ?? new GcpEventHubsPubSubTransport(NativeClient, NativeSubscriberClient);
    }

    internal static PublisherServiceApiClient CreateOfflinePublisher()
    {
        var emu = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
        if (!string.IsNullOrWhiteSpace(emu))
        {
            return new PublisherServiceApiClientBuilder
            {
                EmulatorDetection = EmulatorDetection.EmulatorOnly,
            }.Build();
        }
        return new PublisherServiceApiClientBuilder
        {
            Endpoint = "127.0.0.1:1",
            ChannelCredentials = ChannelCredentials.Insecure,
        }.Build();
    }

    internal static SubscriberServiceApiClient CreateOfflineSubscriber()
    {
        var emu = Environment.GetEnvironmentVariable("PUBSUB_EMULATOR_HOST");
        if (!string.IsNullOrWhiteSpace(emu))
        {
            return new SubscriberServiceApiClientBuilder
            {
                EmulatorDetection = EmulatorDetection.EmulatorOnly,
            }.Build();
        }
        return new SubscriberServiceApiClientBuilder
        {
            Endpoint = "127.0.0.1:1",
            ChannelCredentials = ChannelCredentials.Insecure,
        }.Build();
    }

    public new EventHubsBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return CloneWithActor(actor);
    }

    protected virtual EventHubsBridgeClient CloneWithActor(AuditActor actor) =>
        new(_options, NativeClient, NativeSubscriberClient, _transport, actor);

    public string TopicPath(string eventHubName) =>
        $"projects/{ProjectId}/topics/eh-{SanitizePubSubId(NormalizeSegment(eventHubName, nameof(eventHubName)))}";

    public string SubscriptionPath(string eventHubName, string consumerGroup, string partitionId)
    {
        var hub = NormalizeSegment(eventHubName, nameof(eventHubName));
        var cg = NormalizeConsumerGroup(consumerGroup);
        var pid = ValidatePartitionId(partitionId);
        return $"projects/{ProjectId}/subscriptions/eh-{SanitizePubSubId(hub)}-cg-{cg}-p{pid}";
    }

    public IReadOnlyList<string> GetPartitionIds(string eventHubName)
    {
        NormalizeSegment(eventHubName, nameof(eventHubName));
        return Enumerable.Range(0, PartitionCount).Select(i => i.ToString()).ToList();
    }

    public PartitionProperties GetPartitionProperties(string eventHubName, string partitionId)
    {
        var hub = NormalizeSegment(eventHubName, nameof(eventHubName));
        var pid = ValidatePartitionId(partitionId);
        var last = Volatile.Read(ref _seqCounter);
        return new PartitionProperties(hub, pid, 0L, last, last.ToString(), DateTimeOffset.UtcNow, last == 0L);
    }

    public EventDataBatch CreateBatch(
        string eventHubName,
        string? partitionId = null,
        string? partitionKey = null,
        int? maxSizeInBytes = null)
    {
        var hub = NormalizeSegment(eventHubName, nameof(eventHubName));
        var pid = !string.IsNullOrEmpty(partitionId) ? ValidatePartitionId(partitionId) : null;
        var cap = maxSizeInBytes is > 0 ? Math.Min(maxSizeInBytes.Value, MaxBatchBytes) : MaxBatchBytes;
        return new EventDataBatch(hub, pid, partitionKey, cap);
    }

    public Task<IReadOnlyList<string>> SendBatchAsync(EventDataBatch batch, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(batch);
        return batch.Count == 0
            ? Task.FromResult<IReadOnlyList<string>>([])
            : SendAsync(batch.EventHubName, batch.Events, batch.PartitionId, batch.PartitionKey, ct);
    }

    public async Task<IReadOnlyList<string>> SendAsync(
        string eventHubName,
        IEnumerable<EventData> events,
        string? partitionId = null,
        string? partitionKey = null,
        CancellationToken ct = default)
    {
        var hub = NormalizeSegment(eventHubName, nameof(eventHubName));
        var batch = events as IReadOnlyList<EventData> ?? events.ToList();
        if (batch.Count == 0)
        {
            return [];
        }

        string resolvedPartition;
        if (!string.IsNullOrEmpty(partitionId))
        {
            resolvedPartition = ValidatePartitionId(partitionId);
        }
        else if (!string.IsNullOrEmpty(partitionKey))
        {
            resolvedPartition = RoutePartitionKey(partitionKey);
        }
        else
        {
            var next = Interlocked.Increment(ref _rrCounter) - 1;
            resolvedPartition = (((next % PartitionCount) + PartitionCount) % PartitionCount).ToString();
        }

        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "eventhubs.SendBatch" });
        var callSettings = CreateCallSettings(headers, ct);
        var totalBytes = 0;
        var messages = new List<PubsubMessage>(batch.Count);

        foreach (var ev in batch)
        {
            totalBytes += ev.Body.Length + 64;
            if (totalBytes > MaxBatchBytes)
            {
                throw new MessageSizeExceededException($"Event batch exceeds maximum size of {MaxBatchBytes} bytes.");
            }
            var msg = new PubsubMessage
            {
                Data = ByteString.CopyFrom(ev.Body.Span),
            };
            foreach (var (k, v) in headers.PubSubAttributes)
            {
                msg.Attributes[k] = v;
            }
            msg.Attributes["_eh_hub"] = hub;
            msg.Attributes["_eh_part"] = resolvedPartition;
            if (!string.IsNullOrEmpty(ev.ContentType)) msg.Attributes["content-type"] = ev.ContentType;
            if (!string.IsNullOrEmpty(ev.MessageId)) msg.Attributes["ce-id"] = ev.MessageId;
            if (!string.IsNullOrEmpty(ev.CorrelationId)) msg.Attributes["correlation-id"] = ev.CorrelationId;
            if (ev.Properties is not null)
            {
                foreach (var (k, v) in ev.Properties)
                {
                    if (!string.IsNullOrEmpty(k) && !IsInternalAttr(k))
                    {
                        msg.Attributes[k] = v;
                    }
                }
            }
            if (!string.IsNullOrEmpty(partitionKey))
            {
                msg.Attributes["_eh_pk"] = partitionKey;
                msg.OrderingKey = partitionKey;
            }
            messages.Add(msg);
        }

        try
        {
            return await _transport.PublishAsync(TopicPath(hub), messages, callSettings, ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw EventHubsErrorMapper.Map(ex);
        }
    }

    public async Task<IReadOnlyList<ReceivedEvent>> ReceiveFromPartitionAsync(
        string eventHubName,
        string consumerGroup,
        string partitionId,
        int maxEventCount = 100,
        EventPosition? startingPosition = null,
        CancellationToken ct = default)
    {
        var hub = NormalizeSegment(eventHubName, nameof(eventHubName));
        var pid = ValidatePartitionId(partitionId);
        var subPath = SubscriptionPath(hub, consumerGroup, pid);
        var limit = maxEventCount > 0 ? maxEventCount : 100;

        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "eventhubs.ReceivePartition" });
        var callSettings = CreateCallSettings(headers, ct);

        if (startingPosition is not null)
        {
            var target = ResolveSeekTime(startingPosition);
            if (target.HasValue)
            {
                try
                {
                    await _transport.SeekAsync(subPath, target.Value, callSettings, ct).ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    throw EventHubsErrorMapper.Map(ex);
                }
            }
        }

        IReadOnlyList<ReceivedMessage> pulled;
        try
        {
            pulled = await _transport.PullAsync(subPath, limit, callSettings, ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            var mapped = EventHubsErrorMapper.Map(ex);
            if (mapped is ServiceTimeoutException)
            {
                return [];
            }
            throw mapped;
        }

        var output = new List<ReceivedEvent>(pulled.Count);
        foreach (var rm in pulled)
        {
            var msg = rm.Message;
            if (msg.Attributes.TryGetValue("_eh_part", out var msgPart) &&
                !string.IsNullOrEmpty(msgPart) &&
                !string.Equals(msgPart, pid, StringComparison.Ordinal))
            {
                continue;
            }
            var enqueued = msg.PublishTime is not null
                ? msg.PublishTime.ToDateTimeOffset()
                : DateTimeOffset.UtcNow;
            var seq = msg.Attributes.TryGetValue("_eh_seq", out var rawSeq) &&
                      long.TryParse(rawSeq, out var parsedSeq) &&
                      parsedSeq > 0
                ? parsedSeq
                : NextSeq(enqueued);
            var offset = msg.Attributes.TryGetValue("_eh_offset", out var rawOff)
                ? rawOff
                : seq.ToString("D19");

            if (startingPosition is not null && !MatchesPosition(startingPosition, seq, offset, enqueued))
            {
                continue;
            }

            var userProps = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var (k, v) in msg.Attributes)
            {
                if (k.StartsWith("_eh_prop_", StringComparison.Ordinal))
                {
                    var propKey = k["_eh_prop_".Length..];
                    if (!string.IsNullOrEmpty(propKey))
                    {
                        userProps[propKey] = v;
                    }
                }
                else if (!IsInternalAttr(k))
                {
                    userProps[k] = v;
                }
            }

            var pk = msg.Attributes.TryGetValue("_eh_pk", out var rawPk) ? rawPk : msg.OrderingKey;
            if (!msg.Attributes.TryGetValue("ce-id", out var mid))
            {
                msg.Attributes.TryGetValue("_eh_mid", out mid);
            }
            if (!msg.Attributes.TryGetValue("correlation-id", out var cid))
            {
                msg.Attributes.TryGetValue("_eh_cid", out cid);
            }
            if (!msg.Attributes.TryGetValue("content-type", out var contentType))
            {
                msg.Attributes.TryGetValue("_eh_ct", out contentType);
            }

            output.Add(new ReceivedEvent(
                msg.Data.ToByteArray(),
                seq,
                offset,
                enqueued,
                pid,
                string.IsNullOrEmpty(pk) ? null : pk,
                mid,
                cid,
                contentType,
                userProps,
                rm.AckId,
                subPath));
        }

        return output;
    }

    public async Task UpdateCheckpointAsync(ReceivedEvent receivedEvent, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(receivedEvent);
        if (string.IsNullOrEmpty(receivedEvent.AckId) || string.IsNullOrEmpty(receivedEvent.SubscriptionPath))
        {
            return;
        }
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "eventhubs.Checkpoint" });
        var callSettings = CreateCallSettings(headers, ct);
        try
        {
            await _transport.AcknowledgeAsync(receivedEvent.SubscriptionPath, [receivedEvent.AckId], callSettings, ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            throw EventHubsErrorMapper.Map(ex);
        }
    }

    public EventHubProducerClient CreateProducerClient(string eventHubName) => new(this, eventHubName);

    public EventHubConsumerClient CreateConsumerClient(
        string eventHubName,
        string consumerGroup = DefaultConsumerGroup) => new(this, eventHubName, consumerGroup);

    private CallSettings? CreateCallSettings(AuditHeaders headers, CancellationToken ct)
    {
        var meta = headers.ToGrpcMetadata(includeGcs: false);
        var cs = CallSettings.FromCancellationToken(ct);
        foreach (var (k, v) in meta)
        {
            cs = cs.WithHeader(k, v);
        }
        return cs;
    }

    private string RoutePartitionKey(string key)
    {
        var crc = Crc32Ieee(System.Text.Encoding.UTF8.GetBytes(key));
        return ((int)(crc % (uint)PartitionCount)).ToString();
    }

    private long NextSeq(DateTimeOffset enqueued)
    {
        var ms = Math.Max(0L, enqueued.ToUnixTimeMilliseconds() - EhEpochMs);
        var low19 = Interlocked.Increment(ref _seqCounter) & 0x7FFFFL;
        return (ms << 19) | low19;
    }

    private static uint Crc32Ieee(ReadOnlySpan<byte> data)
    {
        uint crc = 0xFFFF_FFFFu;
        foreach (var b in data)
        {
            crc ^= b;
            for (var i = 0; i < 8; i++)
            {
                crc = (crc & 1u) != 0 ? (crc >> 1) ^ 0xEDB8_8320u : crc >> 1;
            }
        }
        return ~crc;
    }

    private static DateTimeOffset? ResolveSeekTime(EventPosition pos) =>
        pos.Kind switch
        {
            EventPositionKind.Earliest => DateTimeOffset.UnixEpoch,
            EventPositionKind.Latest => DateTimeOffset.UtcNow,
            EventPositionKind.EnqueuedTime => pos.EnqueuedTime,
            EventPositionKind.Offset => SeekTimeFromSeq(ParseLongOrDefault(pos.Offset)),
            EventPositionKind.SequenceNumber => SeekTimeFromSeq(pos.SequenceNumber ?? 0L),
            _ => null,
        };

    private static DateTimeOffset SeekTimeFromSeq(long seq)
    {
        if (seq < 0)
        {
            return DateTimeOffset.UnixEpoch;
        }
        var ms = seq == 0 ? EhEpochMs : ((seq >> 19) + EhEpochMs);
        return DateTimeOffset.FromUnixTimeMilliseconds(Math.Max(0L, ms - 1L));
    }

    private static bool IsInternalAttr(string key) =>
        key.StartsWith("_eh_", StringComparison.Ordinal) ||
        key.StartsWith("_bridge_", StringComparison.Ordinal) ||
        key.StartsWith("_t.", StringComparison.Ordinal) ||
        key.StartsWith("googclient_", StringComparison.Ordinal) ||
        key.StartsWith("x-bridge-", StringComparison.Ordinal) ||
        string.Equals(key, "ce-id", StringComparison.Ordinal) ||
        string.Equals(key, "ce-actorsubject", StringComparison.Ordinal) ||
        string.Equals(key, "content-type", StringComparison.Ordinal) ||
        string.Equals(key, "correlation-id", StringComparison.Ordinal);

    private static bool MatchesPosition(
        EventPosition pos, long seq, string offset, DateTimeOffset enqueued) =>
        pos.Kind switch
        {
            EventPositionKind.SequenceNumber => pos.IsInclusive
                ? seq >= (pos.SequenceNumber ?? 0L)
                : seq > (pos.SequenceNumber ?? 0L),
            EventPositionKind.Offset => pos.IsInclusive
                ? ParseLongOrDefault(offset) >= ParseLongOrDefault(pos.Offset)
                : ParseLongOrDefault(offset) > ParseLongOrDefault(pos.Offset),
            EventPositionKind.EnqueuedTime => enqueued >= (pos.EnqueuedTime ?? DateTimeOffset.MinValue),
            _ => true,
        };

    private static long ParseLongOrDefault(string? raw) =>
        long.TryParse(raw, out var val) ? val : -1L;

    private static string NormalizeSegment(string raw, string paramName)
    {
        if (string.IsNullOrWhiteSpace(raw))
        {
            throw new InvalidArgumentException($"{paramName} must not be blank.");
        }
        return raw.Trim();
    }

    private static string NormalizeConsumerGroup(string? raw)
    {
        if (string.IsNullOrWhiteSpace(raw) || string.Equals(raw.Trim(), DefaultConsumerGroup, StringComparison.OrdinalIgnoreCase))
        {
            return "default";
        }
        return SanitizePubSubId(raw.Trim().TrimStart('$'));
    }

    private static string SanitizePubSubId(string raw)
    {
        var lower = raw.Trim().ToLowerInvariant();
        var sb = new StringBuilder(lower.Length);
        foreach (var ch in lower)
        {
            if ((ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch is '-' or '_' or '.')
            {
                sb.Append(ch);
            }
            else
            {
                sb.Append('-');
            }
        }
        var res = sb.ToString().Trim('-');
        return string.IsNullOrEmpty(res) ? "default" : res;
    }

    private string ValidatePartitionId(string partitionId)
    {
        if (!int.TryParse(partitionId, out var idx) || idx < 0 || idx >= PartitionCount)
        {
            throw new InvalidArgumentException($"Invalid partitionId '{partitionId}' for {PartitionCount} partitions.");
        }
        return idx.ToString();
    }

    protected virtual void Dispose(bool disposing)
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }
    }

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }
}

public sealed class EventHubProducerClient(EventHubsBridgeClient bridge, string eventHubName) : IDisposable
{
    public IReadOnlyList<string> GetPartitionIds() => bridge.GetPartitionIds(eventHubName);

    public EventDataBatch CreateBatch(string? partitionId = null, string? partitionKey = null, int? maxSizeInBytes = null) =>
        bridge.CreateBatch(eventHubName, partitionId, partitionKey, maxSizeInBytes);

    public Task<IReadOnlyList<string>> SendAsync(EventDataBatch batch, CancellationToken ct = default) =>
        bridge.SendBatchAsync(batch, ct);

    public Task<IReadOnlyList<string>> SendAsync(IEnumerable<EventData> events, CancellationToken ct = default) =>
        bridge.SendAsync(eventHubName, events, null, null, ct);

    public void Dispose()
    {
    }
}

public sealed class EventHubConsumerClient(
    EventHubsBridgeClient bridge,
    string eventHubName,
    string consumerGroup = EventHubsBridgeClient.DefaultConsumerGroup) : IDisposable
{
    public IReadOnlyList<string> GetPartitionIds() => bridge.GetPartitionIds(eventHubName);

    public Task<IReadOnlyList<ReceivedEvent>> ReceiveFromPartitionAsync(
        string partitionId,
        int maxEventCount = 100,
        EventPosition? startingPosition = null,
        CancellationToken ct = default) =>
        bridge.ReceiveFromPartitionAsync(eventHubName, consumerGroup, partitionId, maxEventCount, startingPosition, ct);

    public Task UpdateCheckpointAsync(ReceivedEvent receivedEvent, CancellationToken ct = default) =>
        bridge.UpdateCheckpointAsync(receivedEvent, ct);

    public void Dispose()
    {
    }
}
