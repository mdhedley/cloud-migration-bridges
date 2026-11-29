using System.Collections.Concurrent;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using GcpMigrationBridges.Core;
using Google.Api.Gax;
using Google.Api.Gax.Grpc;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Grpc.Core;

namespace GcpMigrationBridges.Aws.Kinesis;

public interface IKinesisPubSubTransport
{
    Task<string> PublishAsync(
        string topicPath,
        ByteString data,
        IReadOnlyDictionary<string, string> attributes,
        string orderingKey,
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

    Task SeekAsync(
        string subscriptionPath,
        DateTimeOffset timestamp,
        CallSettings callSettings,
        CancellationToken ct);
}

internal sealed class GcpKinesisPubSubTransport(
    PublisherServiceApiClient publisher,
    SubscriberServiceApiClient subscriber) : IKinesisPubSubTransport
{
    public async Task<string> PublishAsync(
        string topicPath,
        ByteString data,
        IReadOnlyDictionary<string, string> attributes,
        string orderingKey,
        CallSettings callSettings,
        CancellationToken ct)
    {
        var msg = new PubsubMessage { Data = data, OrderingKey = orderingKey };
        foreach (var (k, v) in attributes)
        {
            msg.Attributes[k] = v;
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

    public Task SeekAsync(
        string subscriptionPath,
        DateTimeOffset timestamp,
        CallSettings callSettings,
        CancellationToken ct) =>
        subscriber.SeekAsync(
            new SeekRequest
            {
                Subscription = subscriptionPath,
                Time = Timestamp.FromDateTimeOffset(timestamp),
            },
            callSettings.WithCancellationToken(ct));
}

public sealed class KinesisBridgeOptions
{
    public string ProjectId { get; init; } = "gcp-migration-bridges";
    public string AwsRegion { get; init; } = "us-east-1";
    public string AwsAccountId { get; init; } = "000000000000";
    public int VirtualShardCount { get; init; } = 4;
    public int MaxRecordBytes { get; init; } = 1_048_576;
    public string ConsumerName { get; init; } = "default";
    public string IteratorSecret { get; init; } = "gcp-migration-bridges-stage2-kinesis-iter-secret";
    public SchemaMode SchemaMode { get; init; } = SchemaMode.BilingualNative;
    public AuditActor? BoundAuditActor { get; init; }
    public PublisherServiceApiClient? PublisherClient { get; init; }
    public SubscriberServiceApiClient? SubscriberClient { get; init; }
    public IKinesisPubSubTransport? Transport { get; init; }
}

public sealed record KinesisPutRecordResult(string ShardId, string SequenceNumber, string EncryptionType = "KMS");

public sealed record KinesisPutRecordsEntry(string PartitionKey, byte[] Data, string? ExplicitHashKey = null);

public sealed record KinesisPutRecordsResultEntry(
    string? ShardId,
    string? SequenceNumber,
    string? ErrorCode = null,
    string? ErrorMessage = null);

public sealed record KinesisPutRecordsResult(
    int FailedRecordCount,
    IReadOnlyList<KinesisPutRecordsResultEntry> Records,
    string EncryptionType = "KMS");

public sealed record KinesisRecord(
    string SequenceNumber,
    DateTimeOffset ApproximateArrivalTimestamp,
    byte[] Data,
    string PartitionKey,
    string EncryptionType = "KMS");

public sealed record KinesisGetRecordsResult(
    IReadOnlyList<KinesisRecord> Records,
    string NextShardIterator,
    long MillisBehindLatest);

public sealed record KinesisSubscribeToShardEvent(
    IReadOnlyList<KinesisRecord> Records,
    string ContinuationSequenceNumber,
    long MillisBehindLatest);

public sealed record KinesisStreamSummary(
    string StreamName,
    string StreamArn,
    string StreamStatus,
    int RetentionPeriodHours,
    int OpenShardCount,
    string EncryptionType = "KMS");

internal sealed record PendingAckBatch(string SubPath, IReadOnlyList<string> AckIds);

internal sealed record PreparedRecord(
    int ShardIndex,
    string ShardId,
    string PartitionKey,
    string ExplicitHashKey,
    byte[] Data);

internal sealed record IteratorPayload(
    int V,
    string S,
    string Sh,
    string C,
    string T,
    string Seq,
    string Ack,
    long Exp);

public class KinesisBridgeClient : BridgeClient<PublisherServiceApiClient>, IDisposable
{
    public const int MaxBatchRecords = 500;
    public const int MaxBatchBytes = 5 * 1024 * 1024;
    private const long IteratorTtlSeconds = 300;

    private readonly KinesisBridgeOptions _options;
    private readonly IKinesisPubSubTransport _transport;
    private readonly ShardRing _ring;
    private readonly byte[] _iteratorSecret;
    private readonly ConcurrentDictionary<string, PendingAckBatch> _pendingAcks;
    private long _seqCounter;
    private readonly bool _isClone;
    private bool _disposed;

    public string ProjectId { get; }
    public SubscriberServiceApiClient NativeSubscriberClient { get; }
    public ShardRing ShardRing => _ring;

    public KinesisBridgeClient(KinesisBridgeOptions? options = null)
        : this(
            options ?? new KinesisBridgeOptions(),
            null,
            null,
            null,
            new ConcurrentDictionary<string, PendingAckBatch>(StringComparer.Ordinal),
            isClone: false)
    {
    }

    private protected KinesisBridgeClient(
        KinesisBridgeOptions options,
        PublisherServiceApiClient? sharedPub,
        SubscriberServiceApiClient? sharedSub,
        IKinesisPubSubTransport? sharedTransport,
        ConcurrentDictionary<string, PendingAckBatch> pendingAcks,
        bool isClone)
        : base(
            sharedPub ?? options.PublisherClient ?? CreateOfflinePublisher(),
            options.SchemaMode,
            options.BoundAuditActor)
    {
        _options = options;
        ProjectId = options.ProjectId;
        NativeSubscriberClient = sharedSub ?? options.SubscriberClient ?? CreateOfflineSubscriber();
        _transport = sharedTransport ?? options.Transport ?? new GcpKinesisPubSubTransport(NativeClient, NativeSubscriberClient);
        _ring = new ShardRing(options.VirtualShardCount);
        _iteratorSecret = System.Text.Encoding.UTF8.GetBytes(options.IteratorSecret);
        _pendingAcks = pendingAcks;
        _isClone = isClone;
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

    protected virtual KinesisBridgeClient CloneWithActor(AuditActor actor) =>
        new(
            new KinesisBridgeOptions
            {
                ProjectId = ProjectId,
                AwsRegion = _options.AwsRegion,
                AwsAccountId = _options.AwsAccountId,
                VirtualShardCount = _options.VirtualShardCount,
                MaxRecordBytes = _options.MaxRecordBytes,
                ConsumerName = _options.ConsumerName,
                IteratorSecret = _options.IteratorSecret,
                SchemaMode = SchemaMode,
                BoundAuditActor = actor,
                PublisherClient = NativeClient,
                SubscriberClient = NativeSubscriberClient,
                Transport = _transport,
            },
            NativeClient,
            NativeSubscriberClient,
            _transport,
            _pendingAcks,
            isClone: true);

    public new KinesisBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return CloneWithActor(actor);
    }

    public IReadOnlyList<ShardDescriptor> ListShards(string streamName)
    {
        RequireStreamName(streamName);
        return _ring.Shards();
    }

    public KinesisStreamSummary DescribeStreamSummary(string streamName)
    {
        var name = RequireStreamName(streamName);
        return new KinesisStreamSummary(
            name,
            $"arn:aws:kinesis:{_options.AwsRegion}:{_options.AwsAccountId}:stream/{name}",
            "ACTIVE",
            24,
            _ring.Count);
    }

    public async Task<KinesisPutRecordResult> PutRecordAsync(
        string streamName,
        string partitionKey,
        byte[] data,
        string? explicitHashKey = null,
        CancellationToken ct = default)
    {
        var name = RequireStreamName(streamName);
        var prepared = ValidateAndPrepare(partitionKey, data, explicitHashKey);
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "kinesis.PutRecord" });
        var callSettings = BuildCallSettings(headers);
        var topic = TopicPath(name);

        var firstShard = string.Empty;
        var firstSeq = string.Empty;
        try
        {
            for (var i = 0; i < prepared.Count; i++)
            {
                var rec = prepared[i];
                var seq = NextSeq(rec.ShardIndex);
                var attrs = new Dictionary<string, string>(headers.PubSubAttributes)
                {
                    ["_kin_shard"] = rec.ShardId,
                    ["_kin_seq"] = seq,
                };
                if (!string.IsNullOrEmpty(rec.ExplicitHashKey))
                {
                    attrs["_kin_ehk"] = rec.ExplicitHashKey;
                }
                await _transport.PublishAsync(
                    topic, ByteString.CopyFrom(rec.Data), attrs, rec.PartitionKey, callSettings, ct).ConfigureAwait(false);
                if (i == 0)
                {
                    firstShard = rec.ShardId;
                    firstSeq = seq;
                }
            }
            return new KinesisPutRecordResult(firstShard, firstSeq);
        }
        catch (Exception ex) when (ex is not KinesisBridgeException)
        {
            throw KinesisBridgeException.MapGcpException(ex);
        }
    }

    public async Task<KinesisPutRecordsResult> PutRecordsAsync(
        string streamName,
        IReadOnlyList<KinesisPutRecordsEntry> records,
        CancellationToken ct = default)
    {
        var name = RequireStreamName(streamName);
        if (records is null || records.Count == 0 || records.Count > MaxBatchRecords)
        {
            throw new KinesisValidationException($"PutRecords requires 1..{MaxBatchRecords} records.");
        }
        var totalBytes = 0;
        var preparedEntries = new List<IReadOnlyList<PreparedRecord>>(records.Count);
        foreach (var entry in records)
        {
            var data = entry.Data ?? Array.Empty<byte>();
            var pk = entry.PartitionKey ?? string.Empty;
            totalBytes += data.Length + System.Text.Encoding.UTF8.GetByteCount(pk);
            preparedEntries.Add(ValidateAndPrepare(pk, data, entry.ExplicitHashKey));
        }
        if (totalBytes > MaxBatchBytes)
        {
            throw new KinesisInvalidArgumentException("PutRecords total batch size exceeds 5 MiB limit.");
        }

        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "kinesis.PutRecords" });
        var callSettings = BuildCallSettings(headers);
        var topic = TopicPath(name);
        var outEntries = new List<KinesisPutRecordsResultEntry>(records.Count);
        var failed = 0;

        foreach (var preps in preparedEntries)
        {
            try
            {
                var firstShard = string.Empty;
                var firstSeq = string.Empty;
                for (var i = 0; i < preps.Count; i++)
                {
                    var rec = preps[i];
                    var seq = NextSeq(rec.ShardIndex);
                    var attrs = new Dictionary<string, string>(headers.PubSubAttributes)
                    {
                        ["_kin_shard"] = rec.ShardId,
                        ["_kin_seq"] = seq,
                    };
                    if (!string.IsNullOrEmpty(rec.ExplicitHashKey))
                    {
                        attrs["_kin_ehk"] = rec.ExplicitHashKey;
                    }
                    await _transport.PublishAsync(
                        topic, ByteString.CopyFrom(rec.Data), attrs, rec.PartitionKey, callSettings, ct).ConfigureAwait(false);
                    if (i == 0)
                    {
                        firstShard = rec.ShardId;
                        firstSeq = seq;
                    }
                }
                outEntries.Add(new KinesisPutRecordsResultEntry(firstShard, firstSeq));
            }
            catch (Exception ex)
            {
                var mapped = KinesisBridgeException.MapGcpException(ex);
                failed++;
                outEntries.Add(new KinesisPutRecordsResultEntry(null, null, mapped.Code, mapped.Message));
            }
        }
        return new KinesisPutRecordsResult(failed, outEntries);
    }

    public async Task<string> GetShardIteratorAsync(
        string streamName,
        string shardId,
        string iteratorType,
        string? startingSequenceNumber = null,
        DateTimeOffset? timestamp = null,
        string? consumerName = null,
        CancellationToken ct = default)
    {
        var name = RequireStreamName(streamName);
        var shIdx = ShardRing.ParseShardIndex(shardId);
        if (shIdx is null || shIdx >= _ring.Count)
        {
            throw new KinesisInvalidArgumentException($"Invalid ShardId: {shardId}");
        }
        var cname = string.IsNullOrWhiteSpace(consumerName) ? _options.ConsumerName : consumerName!;
        var sub = SubscriptionPath(name, cname, shardId);

        DateTimeOffset? seekAt = null;
        switch (iteratorType)
        {
            case "LATEST":
                seekAt = DateTimeOffset.UtcNow;
                break;
            case "TRIM_HORIZON":
                seekAt = DateTimeOffset.UtcNow.AddHours(-24);
                break;
            case "AT_TIMESTAMP":
                if (timestamp is null)
                {
                    throw new KinesisInvalidArgumentException("Timestamp is required for AT_TIMESTAMP.");
                }
                seekAt = timestamp.Value;
                break;
            case "AT_SEQUENCE_NUMBER":
            case "AFTER_SEQUENCE_NUMBER":
                if (string.IsNullOrEmpty(startingSequenceNumber) || !startingSequenceNumber.All(char.IsAsciiDigit))
                {
                    throw new KinesisInvalidArgumentException("StartingSequenceNumber must be numeric.");
                }
                var parsed = ShardRing.ParseSequenceNumber(startingSequenceNumber);
                if (parsed is not null && parsed.PublishEpochMs > 0)
                {
                    seekAt = DateTimeOffset.FromUnixTimeMilliseconds(parsed.PublishEpochMs - 1000);
                }
                break;
            default:
                throw new KinesisInvalidArgumentException($"Unsupported ShardIteratorType: {iteratorType}");
        }

        if (seekAt is not null)
        {
            var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "kinesis.GetShardIterator" });
            try
            {
                await _transport.SeekAsync(sub, seekAt.Value, BuildCallSettings(headers), ct).ConfigureAwait(false);
            }
            catch
            {
                // best-effort seek
            }
        }

        return SealIterator(new IteratorPayload(
            1,
            name,
            shardId,
            cname,
            iteratorType,
            startingSequenceNumber ?? string.Empty,
            string.Empty,
            DateTimeOffset.UtcNow.ToUnixTimeSeconds() + IteratorTtlSeconds));
    }

    public async Task<KinesisGetRecordsResult> GetRecordsAsync(
        string shardIterator,
        int limit = 100,
        CancellationToken ct = default)
    {
        if (limit < 1 || limit > 10_000)
        {
            throw new KinesisInvalidArgumentException("Limit must be between 1 and 10000.");
        }
        var tok = UnsealIterator(shardIterator);
        var sub = SubscriptionPath(tok.S, tok.C, tok.Sh);
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "kinesis.GetRecords" });
        var callSettings = BuildCallSettings(headers);

        if (!string.IsNullOrEmpty(tok.Ack) && _pendingAcks.TryRemove(tok.Ack, out var batch) && batch.AckIds.Count > 0)
        {
            try
            {
                await _transport.AcknowledgeAsync(batch.SubPath, batch.AckIds, callSettings, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not KinesisBridgeException)
            {
                throw KinesisBridgeException.MapGcpException(ex);
            }
        }

        IReadOnlyList<ReceivedMessage> received;
        try
        {
            received = await _transport.PullAsync(sub, limit, callSettings, ct).ConfigureAwait(false);
        }
        catch (RpcException rpc) when (rpc.StatusCode == StatusCode.DeadlineExceeded)
        {
            received = Array.Empty<ReceivedMessage>();
        }
        catch (Exception ex) when (ex is not KinesisBridgeException)
        {
            throw KinesisBridgeException.MapGcpException(ex);
        }

        var lastSeq = tok.Seq;
        var records = new List<KinesisRecord>();
        var ackIds = new List<string>();
        foreach (var rm in received)
        {
            if (rm.Message is null) continue;
            var msg = rm.Message;
            var seq = msg.Attributes.TryGetValue("_kin_seq", out var s) ? s : msg.MessageId;
            if (tok.T == "AT_SEQUENCE_NUMBER" && !string.IsNullOrEmpty(lastSeq) && string.CompareOrdinal(seq, lastSeq) < 0)
            {
                continue;
            }
            if (tok.T == "AFTER_SEQUENCE_NUMBER" && !string.IsNullOrEmpty(lastSeq) && string.CompareOrdinal(seq, lastSeq) <= 0)
            {
                continue;
            }
            var ts = msg.PublishTime is not null ? msg.PublishTime.ToDateTimeOffset() : DateTimeOffset.UtcNow;
            records.Add(new KinesisRecord(seq, ts, msg.Data.ToByteArray(), msg.OrderingKey));
            if (!string.IsNullOrEmpty(rm.AckId)) ackIds.Add(rm.AckId);
            lastSeq = seq;
        }

        var nextAck = string.Empty;
        if (ackIds.Count > 0)
        {
            try
            {
                await _transport.ModifyAckDeadlineAsync(sub, ackIds, 60, callSettings, ct).ConfigureAwait(false);
            }
            catch
            {
                // best-effort lease extension
            }
            nextAck = Guid.NewGuid().ToString("D");
            _pendingAcks[nextAck] = new PendingAckBatch(sub, ackIds);
        }

        var nextIter = SealIterator(new IteratorPayload(
            1,
            tok.S,
            tok.Sh,
            tok.C,
            records.Count > 0 ? "AFTER_SEQUENCE_NUMBER" : tok.T,
            lastSeq,
            nextAck,
            DateTimeOffset.UtcNow.ToUnixTimeSeconds() + IteratorTtlSeconds));
        return new KinesisGetRecordsResult(records, nextIter, 0);
    }

    public async IAsyncEnumerable<KinesisSubscribeToShardEvent> SubscribeToShardAsync(
        string consumerArn,
        string shardId,
        string startingPositionType,
        string? startingSequenceNumber = null,
        DateTimeOffset? timestamp = null,
        int maxBatches = 1,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var idx = consumerArn.IndexOf("/consumer/", StringComparison.Ordinal);
        if (idx < 0) throw new KinesisValidationException("Invalid ConsumerARN.");
        var streamPart = consumerArn[..idx];
        var sIdx = streamPart.IndexOf(":stream/", StringComparison.Ordinal);
        if (sIdx < 0) throw new KinesisValidationException("Invalid ConsumerARN stream portion.");
        var streamName = streamPart[(sIdx + ":stream/".Length)..];
        var rest = consumerArn[(idx + "/consumer/".Length)..];
        var colon = rest.LastIndexOf(':');
        var cname = colon > 0 ? rest[..colon] : rest;

        var iterator = await GetShardIteratorAsync(
            streamName, shardId, startingPositionType, startingSequenceNumber, timestamp, cname, ct).ConfigureAwait(false);
        for (var i = 0; i < Math.Max(1, maxBatches); i++)
        {
            var batch = await GetRecordsAsync(iterator, 100, ct).ConfigureAwait(false);
            iterator = batch.NextShardIterator;
            var contSeq = batch.Records.Count > 0
                ? batch.Records[^1].SequenceNumber
                : (startingSequenceNumber ?? "0");
            yield return new KinesisSubscribeToShardEvent(batch.Records, contSeq, batch.MillisBehindLatest);
        }
    }

    private IReadOnlyList<PreparedRecord> ValidateAndPrepare(
        string partitionKey,
        byte[]? data,
        string? explicitHashKey)
    {
        if (string.IsNullOrEmpty(partitionKey) || partitionKey.Length > 256)
        {
            throw new KinesisValidationException("PartitionKey must be between 1 and 256 characters.");
        }
        var raw = data ?? Array.Empty<byte>();
        if (raw.Length + System.Text.Encoding.UTF8.GetByteCount(partitionKey) > _options.MaxRecordBytes)
        {
            throw new KinesisValidationException($"Record size exceeds maximum {_options.MaxRecordBytes} bytes.");
        }
        if (!string.IsNullOrEmpty(explicitHashKey))
        {
            _ring.Route(partitionKey, explicitHashKey);
        }
        if (KplCodec.IsAggregated(raw))
        {
            var inner = KplCodec.Deaggregate(raw);
            if (SchemaMode == SchemaMode.BilingualNative)
            {
                var list = new List<PreparedRecord>(inner.Count);
                foreach (var rec in inner)
                {
                    if (string.IsNullOrEmpty(rec.PartitionKey) || rec.PartitionKey.Length > 256)
                    {
                        throw new KinesisValidationException("Inner KPL PartitionKey invalid.");
                    }
                    if (rec.Data.Length + System.Text.Encoding.UTF8.GetByteCount(rec.PartitionKey) > _options.MaxRecordBytes)
                    {
                        throw new KinesisValidationException("Inner KPL record exceeds max size.");
                    }
                    var ehk = !string.IsNullOrEmpty(rec.ExplicitHashKey) ? rec.ExplicitHashKey : (explicitHashKey ?? string.Empty);
                    var r = _ring.Route(rec.PartitionKey, ehk);
                    list.Add(new PreparedRecord(r.ShardIndex, r.ShardId, rec.PartitionKey, ehk, rec.Data));
                }
                return list;
            }
        }
        var routed = _ring.Route(partitionKey, explicitHashKey);
        return [new PreparedRecord(routed.ShardIndex, routed.ShardId, partitionKey, explicitHashKey ?? string.Empty, raw)];
    }

    private string NextSeq(int shardIdx)
    {
        var n = Interlocked.Increment(ref _seqCounter);
        return ShardRing.FormatSequenceNumber(shardIdx, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), n);
    }

    private static CallSettings BuildCallSettings(AuditHeaders headers)
    {
        var md = new Metadata();
        foreach (var (k, v) in headers.ToGrpcMetadata(false))
        {
            md.Add(k, v);
        }
        return CallSettings.FromHeaderMutation(h =>
        {
            foreach (var entry in md)
            {
                h.Add(entry.Key, entry.Value);
            }
        });
    }

    private string SealIterator(IteratorPayload payload)
    {
        var raw = JsonSerializer.SerializeToUtf8Bytes(payload);
        var sig = HMACSHA256.HashData(_iteratorSecret, raw);
        return ToBase64Url(raw) + "." + ToBase64Url(sig);
    }

    private IteratorPayload UnsealIterator(string token)
    {
        if (string.IsNullOrEmpty(token))
        {
            throw new KinesisInvalidArgumentException("Invalid ShardIterator format.");
        }
        var parts = token.Split('.');
        if (parts.Length != 2 || parts[0].Length == 0 || parts[1].Length == 0)
        {
            throw new KinesisInvalidArgumentException("Invalid ShardIterator format.");
        }
        byte[] raw;
        byte[] sig;
        try
        {
            raw = FromBase64Url(parts[0]);
            sig = FromBase64Url(parts[1]);
        }
        catch (FormatException ex)
        {
            throw new KinesisInvalidArgumentException("Malformed ShardIterator encoding.", ex);
        }
        var expected = HMACSHA256.HashData(_iteratorSecret, raw);
        if (!CryptographicOperations.FixedTimeEquals(sig, expected))
        {
            throw new KinesisInvalidArgumentException("Invalid ShardIterator signature.");
        }
        var doc = JsonSerializer.Deserialize<IteratorPayload>(raw)
            ?? throw new KinesisInvalidArgumentException("Malformed ShardIterator payload.");
        if (doc.V != 1)
        {
            throw new KinesisInvalidArgumentException("Unsupported ShardIterator version.");
        }
        if (DateTimeOffset.UtcNow.ToUnixTimeSeconds() > doc.Exp)
        {
            throw new KinesisExpiredIteratorException("ShardIterator has expired.");
        }
        return doc;
    }

    private static string ToBase64Url(byte[] data) =>
        Convert.ToBase64String(data).TrimEnd('=').Replace('+', '-').Replace('/', '_');

    private static byte[] FromBase64Url(string s)
    {
        var padded = s.Replace('-', '+').Replace('_', '/');
        padded = (padded.Length % 4) switch
        {
            2 => padded + "==",
            3 => padded + "=",
            _ => padded,
        };
        return Convert.FromBase64String(padded);
    }

    private static string RequireStreamName(string streamName)
    {
        if (string.IsNullOrWhiteSpace(streamName))
        {
            throw new KinesisValidationException("StreamName is required.");
        }
        return streamName.Trim();
    }

    private string TopicPath(string streamName) =>
        $"projects/{ProjectId}/topics/kin-{SanitizeId(streamName)}";

    private string SubscriptionPath(string streamName, string cname, string shardId)
    {
        var idx = ShardRing.ParseShardIndex(shardId)
            ?? throw new KinesisInvalidArgumentException($"Invalid ShardId: {shardId}");
        return $"projects/{ProjectId}/subscriptions/kin-{SanitizeId(streamName)}-{SanitizeId(cname)}-shard-{idx:D12}";
    }

    private static string SanitizeId(string s) =>
        new(s.Select(c => char.IsLetterOrDigit(c) || c is '-' or '_' or '.' ? c : '-').ToArray());

    protected virtual void Dispose(bool disposing)
    {
        if (_disposed || _isClone)
        {
            _disposed = true;
            return;
        }
        _disposed = true;
    }

    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }
}
