using System.Globalization;
using System.Text;
using System.Text.Json;
using GcpMigrationBridges.Core;
using Google.Api.Gax.Grpc;
using Google.Apis.Auth.OAuth2;
using Google.Cloud.PubSub.V1;
using Google.Protobuf;

namespace GcpMigrationBridges.Aws.EventBridge;

public interface IEventBridgeTransport
{
    Task<string> PublishAsync(
        string topicPath,
        ByteString data,
        IReadOnlyDictionary<string, string> attributes,
        CallSettings callSettings,
        CancellationToken ct);

    Task<bool> TopicExistsAsync(string topicPath, CallSettings callSettings, CancellationToken ct);
}

internal sealed class GcpEventBridgePubSubTransport(PublisherServiceApiClient publisher) : IEventBridgeTransport
{
    public async Task<string> PublishAsync(
        string topicPath,
        ByteString data,
        IReadOnlyDictionary<string, string> attributes,
        CallSettings callSettings,
        CancellationToken ct)
    {
        var msg = new PubsubMessage { Data = data };
        foreach (var (k, v) in attributes)
        {
            msg.Attributes[k] = v;
        }
        var resp = await publisher.PublishAsync(
            new PublishRequest { Topic = topicPath, Messages = { msg } },
            callSettings.WithCancellationToken(ct)).ConfigureAwait(false);
        return resp.MessageIds.Count > 0 ? resp.MessageIds[0] : Guid.NewGuid().ToString("D");
    }

    public async Task<bool> TopicExistsAsync(string topicPath, CallSettings callSettings, CancellationToken ct)
    {
        await publisher.GetTopicAsync(new GetTopicRequest { Topic = topicPath }, callSettings.WithCancellationToken(ct)).ConfigureAwait(false);
        return true;
    }
}

public sealed class GcpEventBridgeOptions
{
    public string ProjectId { get; init; } = "gcp-migration-bridges";
    public string AwsRegion { get; init; } = "us-east-1";
    public string AwsAccountId { get; init; } = "000000000000";
    public string TopicPrefix { get; init; } = "eb-";
    public SchemaMode SchemaMode { get; init; } = SchemaMode.BilingualNative;
    public AuditActor? BoundAuditActor { get; init; }
    public PublisherServiceApiClient? PublisherClient { get; init; }
    public IEventBridgeTransport? Transport { get; init; }
}

public sealed record EventBridgePutEventsRequestEntry(
    string? Source,
    string? DetailType,
    string? Detail,
    DateTimeOffset? Time = null,
    IReadOnlyList<string>? Resources = null,
    string? EventBusName = null,
    string? TraceHeader = null);

public sealed record EventBridgePutEventsResultEntry(
    string? EventId = null,
    string? ErrorCode = null,
    string? ErrorMessage = null);

public sealed record EventBridgePutEventsResult(
    int FailedEntryCount,
    IReadOnlyList<EventBridgePutEventsResultEntry> Entries);

public sealed record EventBusSummary(string Name, string Arn);

public class GcpAmazonEventBridgeClient : BridgeClient<PublisherServiceApiClient>, IDisposable
{
    public const int MaxPutEventsEntries = 10;
    public const int MaxPutEventsBytes = 262_144;

    private readonly GcpEventBridgeOptions _options;
    private readonly IEventBridgeTransport _transport;
    private readonly bool _ownsClient;
    private bool _disposed;

    public string ProjectId { get; }

    public GcpAmazonEventBridgeClient(GcpEventBridgeOptions? options = null)
        : this(options ?? new GcpEventBridgeOptions(), null, null, ownsClient: true)
    {
    }

    protected GcpAmazonEventBridgeClient(
        GcpEventBridgeOptions options,
        PublisherServiceApiClient? sharedPub,
        IEventBridgeTransport? sharedTransport,
        bool ownsClient)
        : base(
            sharedPub ?? options.PublisherClient ?? CreateOfflinePublisher(),
            options.SchemaMode,
            options.BoundAuditActor)
    {
        _options = options;
        ProjectId = options.ProjectId;
        _transport = sharedTransport ?? options.Transport ?? new GcpEventBridgePubSubTransport(NativeClient);
        _ownsClient = ownsClient && options.PublisherClient is null;
    }

    internal static PublisherServiceApiClient CreateOfflinePublisher() =>
        new PublisherServiceApiClientBuilder
        {
            Credential = GoogleCredential.FromAccessToken("offline-stage2-placeholder"),
        }.Build();

    protected virtual GcpAmazonEventBridgeClient CloneWithActor(AuditActor actor) =>
        new(
            new GcpEventBridgeOptions
            {
                ProjectId = ProjectId,
                AwsRegion = _options.AwsRegion,
                AwsAccountId = _options.AwsAccountId,
                TopicPrefix = _options.TopicPrefix,
                SchemaMode = SchemaMode,
                BoundAuditActor = actor,
                PublisherClient = NativeClient,
                Transport = _transport,
            },
            NativeClient,
            _transport,
            ownsClient: false);

    public new GcpAmazonEventBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return CloneWithActor(actor);
    }

    public static int EntryByteSize(EventBridgePutEventsRequestEntry entry)
    {
        var size = entry.Time.HasValue ? 14 : 0;
        size += Utf8Len(entry.Source);
        size += Utf8Len(entry.DetailType);
        size += Utf8Len(entry.Detail);
        size += Utf8Len(entry.TraceHeader);
        if (entry.Resources is not null)
        {
            foreach (var r in entry.Resources)
            {
                size += Utf8Len(r);
            }
        }
        return size;
    }

    public async Task<EventBridgePutEventsResult> PutEventsAsync(
        IReadOnlyList<EventBridgePutEventsRequestEntry> entries,
        CancellationToken ct = default)
    {
        if (entries is null || entries.Count == 0)
        {
            throw new ValidationException("Entries must contain at least 1 entry.");
        }
        if (entries.Count > MaxPutEventsEntries)
        {
            throw new ValidationException($"Entries must contain at most {MaxPutEventsEntries} entries.");
        }
        var totalBytes = 0;
        foreach (var e in entries)
        {
            totalBytes += EntryByteSize(e);
        }
        if (totalBytes > MaxPutEventsBytes)
        {
            throw new ValidationException("Total size of the entries in the request is over the limit.");
        }

        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "events.PutEvents" });
        var callSettings = CallSettingsFor(headers);
        var actor = EffectiveAuditActor;
        var results = new List<EventBridgePutEventsResultEntry>(entries.Count);
        var failedCount = 0;
        var now = DateTimeOffset.UtcNow;

        foreach (var entry in entries)
        {
            var src = (entry.Source ?? string.Empty).Trim();
            var dt = (entry.DetailType ?? string.Empty).Trim();
            var detailRaw = entry.Detail ?? string.Empty;
            if (src.Length == 0 || dt.Length == 0 || string.IsNullOrWhiteSpace(detailRaw))
            {
                failedCount++;
                results.Add(new EventBridgePutEventsResultEntry(
                    ErrorCode: "InvalidArgument",
                    ErrorMessage: "Source, DetailType, and Detail are required."));
                continue;
            }

            JsonDocument? detailDoc = null;
            try
            {
                detailDoc = JsonDocument.Parse(detailRaw);
            }
            catch (JsonException)
            {
                detailDoc = null;
            }

            if (detailDoc is null || detailDoc.RootElement.ValueKind != JsonValueKind.Object)
            {
                detailDoc?.Dispose();
                failedCount++;
                results.Add(new EventBridgePutEventsResultEntry(
                    ErrorCode: "MalformedDetail",
                    ErrorMessage: "Detail is malformed: must be a valid JSON object."));
                continue;
            }

            using (detailDoc)
            {
                var evId = Guid.NewGuid().ToString("D");
                var busName = NormalizeBusName(entry.EventBusName);
                var evTime = (entry.Time ?? now).ToUniversalTime();
                var resources = entry.Resources ?? Array.Empty<string>();

                var attrs = new Dictionary<string, string>(StringComparer.Ordinal)
                {
                    ["ce-specversion"] = "1.0",
                    ["ce-id"] = evId,
                    ["ce-source"] = src,
                    ["ce-type"] = NormalizeCeType(src, dt),
                    ["ce-time"] = evTime.ToString("O", CultureInfo.InvariantCulture),
                    ["ce-datacontenttype"] = "application/json",
                    ["ebdetailtype"] = dt,
                };
                if (resources.Count > 0)
                {
                    attrs["ce-subject"] = resources[0];
                    attrs["ebresources"] = JsonSerializer.Serialize(resources);
                }
                var tp = ResolveTraceparent(entry.TraceHeader);
                if (tp.Length > 0)
                {
                    attrs["traceparent"] = tp;
                }
                if (!string.IsNullOrWhiteSpace(entry.TraceHeader))
                {
                    attrs["awstraceheader"] = entry.TraceHeader.Trim();
                }
                if (!string.IsNullOrWhiteSpace(actor?.Actor))
                {
                    attrs = AuditSanitizer.InjectPubSubAuditAttributes(attrs, actor.Actor);
                }
                else
                {
                    foreach (var kv in headers.PubSubAttributes)
                    {
                        attrs[kv.Key] = kv.Value;
                    }
                }

                byte[] payloadBytes;
                if (SchemaMode == SchemaMode.StrictEnvelope)
                {
                    var outer = new Dictionary<string, object?>
                    {
                        ["version"] = "0",
                        ["id"] = evId,
                        ["detail-type"] = dt,
                        ["source"] = src,
                        ["account"] = _options.AwsAccountId,
                        ["time"] = evTime.ToString("yyyy-MM-ddTHH:mm:ssZ", CultureInfo.InvariantCulture),
                        ["region"] = _options.AwsRegion,
                        ["resources"] = resources,
                        ["detail"] = detailDoc.RootElement,
                    };
                    payloadBytes = JsonSerializer.SerializeToUtf8Bytes(outer);
                }
                else
                {
                    payloadBytes = JsonSerializer.SerializeToUtf8Bytes(detailDoc.RootElement);
                }

                try
                {
                    var msgId = await _transport.PublishAsync(
                        TopicPath(busName),
                        ByteString.CopyFrom(payloadBytes),
                        attrs,
                        callSettings,
                        ct).ConfigureAwait(false);
                    results.Add(new EventBridgePutEventsResultEntry(EventId: msgId));
                }
                catch (Exception ex)
                {
                    throw PubSubErrorMapper.Map(ex);
                }
            }
        }

        return new EventBridgePutEventsResult(failedCount, results);
    }

    public bool TestEventPattern(string eventPattern, string eventJson) =>
        EventPatternMatcher.Matches(eventPattern, eventJson);

    public async Task<EventBusSummary> DescribeEventBusAsync(string? nameOrArn = null, CancellationToken ct = default)
    {
        var name = NormalizeBusName(nameOrArn);
        var headers = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "events.DescribeEventBus" });
        try
        {
            await _transport.TopicExistsAsync(TopicPath(name), CallSettingsFor(headers), ct).ConfigureAwait(false);
            return new EventBusSummary(name, BusArn(name));
        }
        catch (Exception ex)
        {
            throw PubSubErrorMapper.Map(ex);
        }
    }

    private string TopicPath(string busName)
    {
        var norm = NormalizeBusName(busName).Replace('.', '-').Replace('_', '-');
        return $"projects/{ProjectId}/topics/{_options.TopicPrefix}{norm}";
    }

    private string BusArn(string busName) =>
        $"arn:aws:events:{_options.AwsRegion}:{_options.AwsAccountId}:event-bus/{NormalizeBusName(busName)}";

    private static string NormalizeBusName(string? nameOrArn)
    {
        var s = (nameOrArn ?? string.Empty).Trim();
        if (s.Length == 0 || s == "default") return "default";
        const string marker = ":event-bus/";
        var idx = s.IndexOf(marker, StringComparison.Ordinal);
        if (s.StartsWith("arn:", StringComparison.Ordinal) && idx >= 0)
        {
            var rest = s[(idx + marker.Length)..];
            if (rest.Length > 0) return rest;
        }
        return s;
    }

    private static string SanitizeCeToken(string raw)
    {
        if (string.IsNullOrWhiteSpace(raw)) return "unknown";
        var s = raw.Trim();
        var sb = new StringBuilder(s.Length);
        foreach (var c in s)
        {
            if (char.IsAsciiLetterOrDigit(c) || c is '.' or '_' or '-')
            {
                sb.Append(c);
            }
            else
            {
                sb.Append('_');
            }
        }
        return sb.ToString();
    }

    private static string NormalizeCeType(string source, string detailType) =>
        $"eb.{SanitizeCeToken(source)}.{SanitizeCeToken(detailType)}";

    private static string ResolveTraceparent(string? traceHeader)
    {
        if (string.IsNullOrWhiteSpace(traceHeader)) return string.Empty;
        try
        {
            return TraceContext.ParseXRayTraceId(traceHeader).ToW3CTraceparent();
        }
        catch (FormatException)
        {
            try
            {
                return TraceContext.ParseW3CTraceparent(traceHeader).ToW3CTraceparent();
            }
            catch (FormatException)
            {
                return string.Empty;
            }
        }
    }

    private static int Utf8Len(string? s) =>
        string.IsNullOrEmpty(s) ? 0 : System.Text.Encoding.UTF8.GetByteCount(s);

    private static CallSettings CallSettingsFor(AuditHeaders headers)
    {
        if (string.IsNullOrEmpty(headers.RequestReason))
        {
            return CallSettings.FromCancellationToken(CancellationToken.None);
        }
        return CallSettings.FromHeader(AuditSanitizer.MetadataRequestReason, headers.RequestReason);
    }

    protected virtual void Dispose(bool disposing)
    {
        if (_disposed) return;
        _disposed = true;
        // NativeClient (PublisherServiceApiClient) has no synchronous IDisposable,
        // and we safely guard double Dispose() here.
        _ = _ownsClient;
    }

    public void Dispose()
    {
        Dispose(disposing: true);
        GC.SuppressFinalize(this);
    }
}
