using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using GcpMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Apis.Auth.OAuth2;
using Google.Cloud.Eventarc.Publishing.V1;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;
using Grpc.Core;
using EventarcPublisherClient = Google.Cloud.Eventarc.Publishing.V1.PublisherClient;
using EventarcPublisherClientBuilder = Google.Cloud.Eventarc.Publishing.V1.PublisherClientBuilder;

namespace GcpMigrationBridges.Azure.EventGrid;

public interface IEventGridPublishTransport
{
    Task PublishEventsAsync(
        string messageBusPath,
        IReadOnlyList<string> jsonCloudEvents,
        CallSettings callSettings,
        CancellationToken ct);
}

public interface IEventGridNamespaceTransport
{
    Task<IReadOnlyList<string>> PublishAsync(
        string topicPath,
        IReadOnlyList<PubsubMessage> messages,
        CallSettings callSettings,
        CancellationToken ct);

    Task<IReadOnlyList<ReceivedMessage>> PullAsync(
        string subscriptionPath,
        int maxMessages,
        CallSettings callSettings,
        CancellationToken ct);

    Task AcknowledgeAsync(
        string subscriptionPath,
        IReadOnlyList<string> ackIds,
        CallSettings callSettings,
        CancellationToken ct);

    Task ModifyAckDeadlineAsync(
        string subscriptionPath,
        IReadOnlyList<string> ackIds,
        int ackDeadlineSeconds,
        CallSettings callSettings,
        CancellationToken ct);
}

internal sealed class GcpEventarcPublishTransport(EventarcPublisherClient publisher) : IEventGridPublishTransport
{
    public async Task PublishEventsAsync(
        string messageBusPath,
        IReadOnlyList<string> jsonCloudEvents,
        CallSettings callSettings,
        CancellationToken ct)
    {
        var req = new PublishEventsRequest
        {
            Channel = messageBusPath,
            TextEvents = { jsonCloudEvents },
        };
        await publisher.PublishEventsAsync(req, callSettings.WithCancellationToken(ct)).ConfigureAwait(false);
    }
}

internal sealed class GcpPubSubNamespaceTransport(
    PublisherServiceApiClient publisher,
    SubscriberServiceApiClient subscriber) : IEventGridNamespaceTransport
{
    public async Task<IReadOnlyList<string>> PublishAsync(
        string topicPath,
        IReadOnlyList<PubsubMessage> messages,
        CallSettings callSettings,
        CancellationToken ct)
    {
        var req = new Google.Cloud.PubSub.V1.PublishRequest { Topic = topicPath };
        req.Messages.AddRange(messages);
        var resp = await publisher.PublishAsync(req, callSettings.WithCancellationToken(ct)).ConfigureAwait(false);
        return resp.MessageIds.ToArray();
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
        return resp.ReceivedMessages.ToArray();
    }

    public async Task AcknowledgeAsync(
        string subscriptionPath,
        IReadOnlyList<string> ackIds,
        CallSettings callSettings,
        CancellationToken ct)
    {
        await subscriber.AcknowledgeAsync(
            new AcknowledgeRequest { Subscription = subscriptionPath, AckIds = { ackIds } },
            callSettings.WithCancellationToken(ct)).ConfigureAwait(false);
    }

    public async Task ModifyAckDeadlineAsync(
        string subscriptionPath,
        IReadOnlyList<string> ackIds,
        int ackDeadlineSeconds,
        CallSettings callSettings,
        CancellationToken ct)
    {
        await subscriber.ModifyAckDeadlineAsync(
            new ModifyAckDeadlineRequest
            {
                Subscription = subscriptionPath,
                AckIds = { ackIds },
                AckDeadlineSeconds = ackDeadlineSeconds,
            },
            callSettings.WithCancellationToken(ct)).ConfigureAwait(false);
    }
}

public sealed record EventGridEventRecord(
    string Subject,
    string EventType,
    string DataVersion,
    object? Data,
    string? Id = null,
    DateTimeOffset? EventTime = null,
    string? Topic = null);

public sealed record CloudEventRecord(
    string Source,
    string Type,
    object? Data = null,
    string? Id = null,
    string? Subject = null,
    DateTimeOffset? Time = null,
    IReadOnlyDictionary<string, object?>? Extensions = null);

public sealed record EventGridBrokerProperties(string LockToken, int DeliveryCount);

public sealed record EventGridReceiveDetail(EventGridBrokerProperties BrokerProperties, CloudEventRecord Event);

public sealed record EventGridReceiveResult(IReadOnlyList<EventGridReceiveDetail> Value);

public sealed record LockTokenError(string Code, string Message);

public sealed record FailedLockToken(string LockToken, LockTokenError Error);

public sealed record EventGridSettlementResult(
    IReadOnlyList<string> SucceededLockTokens,
    IReadOnlyList<FailedLockToken> FailedLockTokens);

public sealed class GcpEventGridOptions
{
    public string ProjectId { get; init; } = "gcp-migration-bridges";
    public string Location { get; init; } = "us-central1";
    public string TopicName { get; init; } = "orders-topic";
    public string SubscriptionName { get; init; } = "orders-pull-sub";
    public string? MessageBus { get; init; }
    public SchemaMode SchemaMode { get; init; } = SchemaMode.BilingualNative;
    public AuditActor? BoundAuditActor { get; init; }
    public EventarcPublisherClient? EventarcClient { get; init; }
    public IEventGridPublishTransport? PublishTransport { get; init; }
    public PublisherServiceApiClient? PubSubPublisherClient { get; init; }
    public SubscriberServiceApiClient? PubSubSubscriberClient { get; init; }
    public IEventGridNamespaceTransport? NamespaceTransport { get; init; }
}

internal static class EventGridHelpers
{
    internal const int MaxEventBytes = 1_048_576;
    internal const int MaxLockTokensPerOp = 100;
    internal const int MaxPubSubAckDeadlineSeconds = 600;
    internal const int DefaultLockDurationSeconds = 60;

    internal static string SanitizeId(string name) =>
        name.Trim()
            .ToLowerInvariant()
            .Replace('.', '-')
            .Replace('_', '-')
            .Replace('/', '-')
            .Replace('$', '-')
            .Replace(':', '-')
            .Trim('-');

    internal static string ExtractDomainTopic(string? rawTopic)
    {
        if (string.IsNullOrWhiteSpace(rawTopic)) return string.Empty;
        var t = rawTopic.Trim();
        var idx = t.LastIndexOf("/topics/", StringComparison.OrdinalIgnoreCase);
        if (idx >= 0)
        {
            var rest = t[(idx + "/topics/".Length)..].Trim('/');
            if (!string.IsNullOrEmpty(rest)) return rest;
        }
        return t.Trim('/');
    }

    internal static CallSettings BuildCallSettings(AuditHeaders headers)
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

    internal static string EncodeEgV1Token(string subPath, string ackId)
    {
        var payload = $"{subPath}\0{ackId}\0{Guid.NewGuid():D}";
        var b64 = Convert.ToBase64String(System.Text.Encoding.UTF8.GetBytes(payload))
            .TrimEnd('=')
            .Replace('+', '-')
            .Replace('/', '_');
        return "EgV1." + b64;
    }
}

public class GcpEventGridPublisherClient : BridgeClient<EventarcPublisherClient>, IDisposable
{
    public const int MaxEventBytes = EventGridHelpers.MaxEventBytes;

    private readonly GcpEventGridOptions _options;
    private readonly IEventGridPublishTransport _transport;
    private bool _disposed;

    public string ProjectId { get; }
    public string Location { get; }
    public string TopicName { get; }
    public string MessageBusPath { get; }

    public GcpEventGridPublisherClient(GcpEventGridOptions? options = null)
        : this(options ?? new GcpEventGridOptions(), null, null)
    {
    }

    protected GcpEventGridPublisherClient(
        GcpEventGridOptions options,
        EventarcPublisherClient? sharedNative,
        IEventGridPublishTransport? sharedTransport)
        : base(
            sharedNative ?? options.EventarcClient ?? CreateOfflinePublisher(),
            options.SchemaMode,
            options.BoundAuditActor)
    {
        _options = options;
        ProjectId = options.ProjectId;
        Location = options.Location;
        TopicName = options.TopicName;
        var busId = string.IsNullOrWhiteSpace(options.MessageBus)
            ? "eg-" + EventGridHelpers.SanitizeId(TopicName)
            : options.MessageBus!;
        MessageBusPath = $"projects/{ProjectId}/locations/{Location}/messageBuses/{busId}";
        _transport = sharedTransport ?? options.PublishTransport ?? new GcpEventarcPublishTransport(NativeClient);
    }

    internal static EventarcPublisherClient CreateOfflinePublisher() =>
        new EventarcPublisherClientBuilder
        {
            Credential = GoogleCredential.FromAccessToken("offline-stage2-placeholder"),
        }.Build();

    protected virtual GcpEventGridPublisherClient CloneWithActor(AuditActor actor) =>
        new(
            new GcpEventGridOptions
            {
                ProjectId = ProjectId,
                Location = Location,
                TopicName = TopicName,
                MessageBus = _options.MessageBus,
                SchemaMode = SchemaMode,
                BoundAuditActor = actor,
                EventarcClient = NativeClient,
                PublishTransport = _transport,
            },
            NativeClient,
            _transport);

    public new GcpEventGridPublisherClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return CloneWithActor(actor);
    }

    public async Task SendEventsAsync(
        IReadOnlyList<EventGridEventRecord> events,
        CancellationToken ct = default)
    {
        if (events is null || events.Count == 0)
            throw new EventGridValidationException("Events batch must not be empty.");

        var actor = EffectiveAuditActor?.Actor;
        var normalized = new List<Dictionary<string, object?>>(events.Count);
        foreach (var ev in events)
        {
            if (string.IsNullOrWhiteSpace(ev.EventType)
                || string.IsNullOrWhiteSpace(ev.Subject)
                || string.IsNullOrWhiteSpace(ev.DataVersion))
            {
                throw new EventGridValidationException("EventGridEvent requires EventType, Subject, and DataVersion.");
            }
            var id = string.IsNullOrWhiteSpace(ev.Id) ? Guid.NewGuid().ToString("D") : ev.Id!;
            var evTime = (ev.EventTime ?? DateTimeOffset.UtcNow).ToString("O");
            var domainTopic = EventGridHelpers.ExtractDomainTopic(ev.Topic);
            var src = string.IsNullOrEmpty(domainTopic)
                ? $"/topics/{TopicName}"
                : $"/topics/{TopicName}/topics/{domainTopic}";

            object? dataPayload = SchemaMode == SchemaMode.StrictEnvelope
                ? new Dictionary<string, object?>
                {
                    ["schema"] = "gcp-bridge.eventgrid.v1",
                    ["format"] = "EventGridEvent",
                    ["raw"] = new Dictionary<string, object?>
                    {
                        ["id"] = id,
                        ["subject"] = ev.Subject,
                        ["eventType"] = ev.EventType,
                        ["eventTime"] = evTime,
                        ["dataVersion"] = ev.DataVersion,
                        ["data"] = ev.Data,
                    },
                }
                : ev.Data;

            var ce = new Dictionary<string, object?>
            {
                ["specversion"] = "1.0",
                ["id"] = id,
                ["source"] = src,
                ["type"] = ev.EventType,
                ["subject"] = ev.Subject,
                ["time"] = evTime,
                ["datacontenttype"] = "application/json",
                ["egdataversion"] = ev.DataVersion,
                ["data"] = dataPayload,
            };
            if (!string.IsNullOrEmpty(domainTopic)) ce["egdomaintopic"] = domainTopic;
            if (!string.IsNullOrWhiteSpace(actor)) ce["actorsubject"] = actor;
            normalized.Add(ce);
        }

        await PublishNormalizedAsync("Publish", normalized, ct).ConfigureAwait(false);
    }

    public async Task SendCloudEventsAsync(
        IReadOnlyList<CloudEventRecord> events,
        CancellationToken ct = default)
    {
        if (events is null || events.Count == 0)
            throw new EventGridValidationException("Events batch must not be empty.");

        var actor = EffectiveAuditActor?.Actor;
        var normalized = new List<Dictionary<string, object?>>(events.Count);
        foreach (var ev in events)
        {
            if (string.IsNullOrWhiteSpace(ev.Source) || string.IsNullOrWhiteSpace(ev.Type))
                throw new EventGridValidationException("CloudEvent requires Source and Type.");
            var ce = new Dictionary<string, object?>();
            if (ev.Extensions is not null)
            {
                foreach (var (k, v) in ev.Extensions)
                {
                    ce[k] = v;
                }
            }
            ce["specversion"] = "1.0";
            ce["id"] = string.IsNullOrWhiteSpace(ev.Id) ? Guid.NewGuid().ToString("D") : ev.Id!;
            ce["source"] = ev.Source;
            ce["type"] = ev.Type;
            if (!string.IsNullOrWhiteSpace(ev.Subject)) ce["subject"] = ev.Subject;
            ce["time"] = (ev.Time ?? DateTimeOffset.UtcNow).ToString("O");
            ce["datacontenttype"] = "application/json";
            if (!string.IsNullOrWhiteSpace(actor) && !ce.ContainsKey("actorsubject")) ce["actorsubject"] = actor;
            if (ev.Data is not null) ce["data"] = ev.Data;
            normalized.Add(ce);
        }

        await PublishNormalizedAsync("Publish", normalized, ct).ConfigureAwait(false);
    }

    private async Task PublishNormalizedAsync(
        string op,
        List<Dictionary<string, object?>> normalized,
        CancellationToken ct)
    {
        var batchBytes = JsonSerializer.SerializeToUtf8Bytes(normalized);
        if (batchBytes.Length > MaxEventBytes)
        {
            throw new EventGridPayloadTooLargeException(
                $"Event batch size {batchBytes.Length} exceeds {MaxEventBytes} bytes.");
        }

        var jsonEvents = normalized.Select(ce => JsonSerializer.Serialize(ce)).ToArray();
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = $"eventgrid.{op}" });
        var cs = EventGridHelpers.BuildCallSettings(headers);
        try
        {
            await _transport.PublishEventsAsync(MessageBusPath, jsonEvents, cs, ct).ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            throw EventGridBridgeException.MapRpcException(ex);
        }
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

public class GcpEventGridReceiverClient : BridgeClient<SubscriberServiceApiClient>, IDisposable
{
    private sealed record LockEntry(string SubPath, string AckId, string EventJson, Dictionary<string, string> Attributes);

    private readonly GcpEventGridOptions _options;
    private readonly IEventGridNamespaceTransport _transport;
    private readonly ConcurrentDictionary<string, LockEntry> _locks;
    private bool _disposed;

    public string ProjectId { get; }
    public string TopicName { get; }
    public string SubscriptionName { get; }
    public string TopicPath { get; }
    public string SubscriptionPath { get; }
    public string DlqTopicPath { get; }

    public GcpEventGridReceiverClient(GcpEventGridOptions? options = null)
        : this(options ?? new GcpEventGridOptions(), null, null, null)
    {
    }

    private GcpEventGridReceiverClient(
        GcpEventGridOptions options,
        SubscriberServiceApiClient? sharedSub,
        IEventGridNamespaceTransport? sharedTransport,
        ConcurrentDictionary<string, LockEntry>? sharedLocks)
        : base(
            sharedSub ?? options.PubSubSubscriberClient ?? CreateOfflineSubscriber(),
            options.SchemaMode,
            options.BoundAuditActor)
    {
        _options = options;
        ProjectId = options.ProjectId;
        TopicName = options.TopicName;
        SubscriptionName = options.SubscriptionName;
        var tShort = "eg-" + EventGridHelpers.SanitizeId(TopicName);
        var sShort = $"{tShort}--{EventGridHelpers.SanitizeId(SubscriptionName)}";
        TopicPath = $"projects/{ProjectId}/topics/{tShort}";
        SubscriptionPath = $"projects/{ProjectId}/subscriptions/{sShort}";
        DlqTopicPath = $"projects/{ProjectId}/topics/{sShort}-dlq";
        _locks = sharedLocks ?? new ConcurrentDictionary<string, LockEntry>();
        _transport = sharedTransport ?? options.NamespaceTransport ?? new GcpPubSubNamespaceTransport(
            options.PubSubPublisherClient ?? CreateOfflinePubSubPublisher(),
            NativeClient);
    }

    internal static SubscriberServiceApiClient CreateOfflineSubscriber() =>
        new SubscriberServiceApiClientBuilder
        {
            Credential = GoogleCredential.FromAccessToken("offline-stage2-placeholder"),
        }.Build();

    internal static PublisherServiceApiClient CreateOfflinePubSubPublisher() =>
        new PublisherServiceApiClientBuilder
        {
            Credential = GoogleCredential.FromAccessToken("offline-stage2-placeholder"),
        }.Build();

    protected virtual GcpEventGridReceiverClient CloneWithActor(AuditActor actor) =>
        new(
            new GcpEventGridOptions
            {
                ProjectId = ProjectId,
                Location = _options.Location,
                TopicName = TopicName,
                SubscriptionName = SubscriptionName,
                SchemaMode = SchemaMode,
                BoundAuditActor = actor,
                PubSubPublisherClient = _options.PubSubPublisherClient,
                PubSubSubscriberClient = NativeClient,
                NamespaceTransport = _transport,
            },
            NativeClient,
            _transport,
            _locks);

    public new GcpEventGridReceiverClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return CloneWithActor(actor);
    }

    public async Task<IReadOnlyList<string>> PublishCloudEventsAsync(
        IReadOnlyList<CloudEventRecord> events,
        CancellationToken ct = default)
    {
        if (events is null || events.Count == 0)
            throw new EventGridValidationException("Events batch must not be empty.");

        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "eventgrid.PublishNamespaceEvents" });
        var actor = EffectiveAuditActor?.Actor;
        var normalized = new List<Dictionary<string, object?>>(events.Count);

        foreach (var ev in events)
        {
            if (string.IsNullOrWhiteSpace(ev.Source) || string.IsNullOrWhiteSpace(ev.Type))
                throw new EventGridValidationException("CloudEvent requires Source and Type.");
            var id = string.IsNullOrWhiteSpace(ev.Id) ? Guid.NewGuid().ToString("D") : ev.Id!;
            var ce = new Dictionary<string, object?>();
            if (ev.Extensions is not null)
            {
                foreach (var (k, v) in ev.Extensions)
                {
                    ce[k] = v;
                }
            }
            ce["specversion"] = "1.0";
            ce["id"] = id;
            ce["source"] = ev.Source;
            ce["type"] = ev.Type;
            ce["time"] = (ev.Time ?? DateTimeOffset.UtcNow).ToString("O");
            ce["datacontenttype"] = "application/json";
            if (!string.IsNullOrWhiteSpace(ev.Subject)) ce["subject"] = ev.Subject;
            if (!string.IsNullOrWhiteSpace(actor) && !ce.ContainsKey("actorsubject")) ce["actorsubject"] = actor;
            if (ev.Data is not null) ce["data"] = ev.Data;
            normalized.Add(ce);
        }

        var batchBytes = JsonSerializer.SerializeToUtf8Bytes(normalized);
        if (batchBytes.Length > EventGridHelpers.MaxEventBytes)
        {
            throw new EventGridPayloadTooLargeException(
                $"Event batch size {batchBytes.Length} exceeds {EventGridHelpers.MaxEventBytes} bytes.");
        }

        var pbMsgs = new List<PubsubMessage>(normalized.Count);
        foreach (var ce in normalized)
        {
            var bytes = JsonSerializer.SerializeToUtf8Bytes(ce);
            var msg = new PubsubMessage { Data = ByteString.CopyFrom(bytes) };
            msg.Attributes["ce-specversion"] = "1.0";
            msg.Attributes["ce-id"] = ce["id"]?.ToString() ?? string.Empty;
            msg.Attributes["ce-source"] = ce["source"]?.ToString() ?? string.Empty;
            msg.Attributes["ce-type"] = ce["type"]?.ToString() ?? string.Empty;
            if (ce.TryGetValue("subject", out var subjObj) && subjObj?.ToString() is { Length: > 0 } subjStr)
            {
                msg.Attributes["ce-subject"] = subjStr;
            }
            if (ce.TryGetValue("egdomaintopic", out var dtObj) && dtObj?.ToString() is { Length: > 0 } dtStr)
            {
                msg.Attributes["egdomaintopic"] = dtStr;
            }
            foreach (var (k, v) in headers.PubSubAttributes)
            {
                msg.Attributes[k] = v;
            }
            pbMsgs.Add(msg);
        }

        try
        {
            return await _transport.PublishAsync(TopicPath, pbMsgs, EventGridHelpers.BuildCallSettings(headers), ct)
                .ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            throw EventGridBridgeException.MapRpcException(ex);
        }
    }

    public async Task<EventGridReceiveResult> ReceiveAsync(int maxEvents = 1, CancellationToken ct = default)
    {
        if (maxEvents < 1 || maxEvents > 100)
            throw new EventGridValidationException("maxEvents must be between 1 and 100.");

        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "eventgrid.ReceiveCloudEvents" });
        IReadOnlyList<ReceivedMessage> msgs;
        try
        {
            msgs = await _transport.PullAsync(SubscriptionPath, maxEvents, EventGridHelpers.BuildCallSettings(headers), ct)
                .ConfigureAwait(false);
        }
        catch (RpcException ex)
        {
            throw EventGridBridgeException.MapRpcException(ex);
        }

        var details = new List<EventGridReceiveDetail>(msgs.Count);
        foreach (var rm in msgs)
        {
            var attrs = new Dictionary<string, string>(rm.Message.Attributes);
            var raw = rm.Message.Data.ToStringUtf8();
            JsonElement root = default;
            var hasJson = false;
            try
            {
                using var doc = JsonDocument.Parse(raw);
                root = doc.RootElement.Clone();
                hasJson = root.ValueKind == JsonValueKind.Object;
            }
            catch
            {
                hasJson = false;
            }
            var id = hasJson && root.TryGetProperty("id", out var idEl) ? idEl.GetString() : attrs.GetValueOrDefault("ce-id");
            var source = hasJson && root.TryGetProperty("source", out var srcEl) ? srcEl.GetString() : attrs.GetValueOrDefault("ce-source");
            var type = hasJson && root.TryGetProperty("type", out var typEl) ? typEl.GetString() : attrs.GetValueOrDefault("ce-type");
            var subject = hasJson && root.TryGetProperty("subject", out var subEl) ? subEl.GetString() : attrs.GetValueOrDefault("ce-subject");
            object? data = hasJson && root.TryGetProperty("data", out var dataEl) ? dataEl : raw;

            var tok = EventGridHelpers.EncodeEgV1Token(SubscriptionPath, rm.AckId);
            _locks[tok] = new LockEntry(SubscriptionPath, rm.AckId, raw, attrs);
            var attempt = Math.Max(1, rm.DeliveryAttempt);
            details.Add(new EventGridReceiveDetail(
                new EventGridBrokerProperties(tok, attempt),
                new CloudEventRecord(source ?? "/pubsub", type ?? "com.google.cloud.pubsub", data, id, subject)));
        }
        return new EventGridReceiveResult(details);
    }

    public Task<EventGridSettlementResult> AcknowledgeAsync(IReadOnlyList<string> lockTokens, CancellationToken ct = default) =>
        SettleAsync("AcknowledgeCloudEvents", lockTokens, "ack", 0, ct);

    public Task<EventGridSettlementResult> ReleaseAsync(IReadOnlyList<string> lockTokens, int releaseDelayInSeconds = 0, CancellationToken ct = default)
    {
        if (releaseDelayInSeconds is not (0 or 10 or 60 or 600 or 3600))
            throw new EventGridValidationException("releaseDelayInSeconds must be one of 0, 10, 60, 600, 3600.");
        return SettleAsync("ReleaseCloudEvents", lockTokens, "release", releaseDelayInSeconds, ct);
    }

    public Task<EventGridSettlementResult> RejectAsync(IReadOnlyList<string> lockTokens, CancellationToken ct = default) =>
        SettleAsync("RejectCloudEvents", lockTokens, "reject", 0, ct);

    public Task<EventGridSettlementResult> RenewLocksAsync(IReadOnlyList<string> lockTokens, CancellationToken ct = default) =>
        SettleAsync("RenewCloudEventLocks", lockTokens, "renew", 0, ct);

    private async Task<EventGridSettlementResult> SettleAsync(
        string op,
        IReadOnlyList<string> lockTokens,
        string mode,
        int delaySeconds,
        CancellationToken ct)
    {
        if (lockTokens is null || lockTokens.Count == 0)
            throw new EventGridValidationException("lockTokens must contain at least one token.");
        if (lockTokens.Count > EventGridHelpers.MaxLockTokensPerOp)
            throw new EventGridValidationException("At most 100 lockTokens may be settled per call.");

        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = $"eventgrid.{op}" });
        var cs = EventGridHelpers.BuildCallSettings(headers);
        var succeeded = new List<string>();
        var failed = new List<FailedLockToken>();

        foreach (var tok in lockTokens)
        {
            var found = _locks.TryGetValue(tok, out var entry);
            if (!found || entry is null || entry.SubPath != SubscriptionPath)
            {
                failed.Add(new FailedLockToken(tok, new LockTokenError("TokenLost", "Lock token has expired or is invalid.")));
                continue;
            }
            try
            {
                switch (mode)
                {
                    case "ack":
                        await _transport.AcknowledgeAsync(SubscriptionPath, [entry.AckId], cs, ct).ConfigureAwait(false);
                        break;
                    case "release":
                        await _transport.ModifyAckDeadlineAsync(
                            SubscriptionPath, [entry.AckId], Math.Min(delaySeconds, EventGridHelpers.MaxPubSubAckDeadlineSeconds), cs, ct)
                            .ConfigureAwait(false);
                        break;
                    case "renew":
                        await _transport.ModifyAckDeadlineAsync(
                            SubscriptionPath, [entry.AckId], EventGridHelpers.DefaultLockDurationSeconds, cs, ct)
                            .ConfigureAwait(false);
                        break;
                    case "reject":
                        var dlqMsg = new PubsubMessage { Data = ByteString.CopyFromUtf8(entry.EventJson) };
                        foreach (var (k, v) in entry.Attributes) dlqMsg.Attributes[k] = v;
                        dlqMsg.Attributes["_eg_rejected"] = "true";
                        await _transport.PublishAsync(DlqTopicPath, [dlqMsg], cs, ct).ConfigureAwait(false);
                        await _transport.AcknowledgeAsync(SubscriptionPath, [entry.AckId], cs, ct).ConfigureAwait(false);
                        break;
                }
                if (mode != "renew")
                {
                    _locks.TryRemove(tok, out _);
                }
                succeeded.Add(tok);
            }
            catch (RpcException ex)
            {
                var mapped = EventGridBridgeException.MapRpcException(ex);
                if (mapped is EventGridResourceNotFoundException or EventGridValidationException or EventGridTokenLostException)
                {
                    _locks.TryRemove(tok, out _);
                }
                failed.Add(new FailedLockToken(tok, new LockTokenError(mapped.ErrorCode, mapped.Message)));
            }
        }
        return new EventGridSettlementResult(succeeded, failed);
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
