using System.Text.Json;
using System.Text.Json.Nodes;
using CloudMigrationBridges.Core;
using Xunit;

namespace CloudMigrationBridges.Core.Tests;

public sealed class CoreTests
{
    private static readonly JsonDocument Golden = LoadGolden();

    private static JsonDocument LoadGolden()
    {
        var envPath = Environment.GetEnvironmentVariable("STAGE2_CORE_GOLDEN_PATH");
        if (!string.IsNullOrEmpty(envPath))
        {
            Assert.True(File.Exists(envPath), $"STAGE2_CORE_GOLDEN_PATH missing: {envPath}");
            return JsonDocument.Parse(File.ReadAllText(envPath));
        }

        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        var searched = new List<string>();
        for (var i = 0; i < 10 && dir is not null; i++)
        {
            var candidate = Path.Combine(dir.FullName, "conformance", "vectors", "stage2-core.golden.json");
            searched.Add(candidate);
            if (File.Exists(candidate))
            {
                return JsonDocument.Parse(File.ReadAllText(candidate));
            }
            dir = dir.Parent;
        }
        throw new FileNotFoundException($"stage2-core.golden.json not found; searched: {string.Join(", ", searched)}");
    }

    [Fact]
    public void GoldenSchemaModeMatchesVectors()
    {
        var root = Golden.RootElement;
        Assert.Equal("stage2-core.vectors.v1", root.GetProperty("schemaVersion").GetString());

        var sm = root.GetProperty("schemaMode");
        foreach (var tc in sm.GetProperty("parse").EnumerateArray())
        {
            var input = tc.GetProperty("input").GetString();
            if (tc.GetProperty("expectError").GetBoolean())
            {
                Assert.Throws<ArgumentException>(() => SchemaModeExtensions.ParseSchemaMode(input));
            }
            else
            {
                Assert.Equal(
                    tc.GetProperty("expected").GetString(),
                    SchemaModeExtensions.ParseSchemaMode(input).ToWireValue());
            }
        }

        foreach (var tc in sm.GetProperty("envPrecedence").EnumerateArray())
        {
            var env = ToStringDict(tc.GetProperty("env"));
            if (tc.GetProperty("expectError").GetBoolean())
            {
                Assert.Throws<ArgumentException>(
                    () => SchemaModeExtensions.FromEnvironment(k => env.TryGetValue(k, out var v) ? v : null));
            }
            else
            {
                var got = SchemaModeExtensions.FromEnvironment(k => env.TryGetValue(k, out var v) ? v : null);
                Assert.Equal(tc.GetProperty("expected").GetString(), got.ToWireValue());
            }
        }

        foreach (var tc in sm.GetProperty("metadataKeys").EnumerateArray())
        {
            Assert.Equal(
                tc.GetProperty("isBridgeMetadata").GetBoolean(),
                SchemaModeExtensions.IsBridgeMetadataKey(tc.GetProperty("key").GetString()));
        }

        foreach (var tc in sm.GetProperty("formatBridgeHeader").EnumerateArray())
        {
            Assert.Equal(
                tc.GetProperty("expected").GetString(),
                SchemaModeExtensions.FormatBridgeHeader(tc.GetProperty("input").GetString()));
        }

        var orig = new Dictionary<string, string>
        {
            ["_bridge_meta"] = "1",
            ["_bridge_types"] = "2",
            ["X-Bridge-Actor-Token"] = "tok",
            ["pk"] = "ORD#1",
        };
        var stripped = SchemaModeExtensions.StripBridgeMetadata(orig);
        Assert.Equal(new Dictionary<string, string> { ["pk"] = "ORD#1" }, stripped);
        Assert.Equal(4, orig.Count);
    }

    [Fact]
    public void GoldenSanitizationAndAuditBuildersMatchVectors()
    {
        var root = Golden.RootElement;

        foreach (var tc in root.GetProperty("sanitization").GetProperty("headerValue").EnumerateArray())
        {
            Assert.Equal(
                tc.GetProperty("expected").GetString(),
                AuditSanitizer.SanitizeHeaderValue(tc.GetProperty("input").GetString(), tc.GetProperty("maxLen").GetInt32()));
        }

        foreach (var tc in root.GetProperty("sanitization").GetProperty("kvValue").EnumerateArray())
        {
            Assert.Equal(
                tc.GetProperty("expected").GetString(),
                AuditSanitizer.SanitizeKVValue(tc.GetProperty("input").GetString(), tc.GetProperty("maxLen").GetInt32()));
        }

        foreach (var tc in root.GetProperty("requestReason").EnumerateArray())
        {
            Assert.Equal(
                tc.GetProperty("expected").GetString(),
                AuditSanitizer.FormatRequestReason(
                    tc.GetProperty("actor").GetString(),
                    tc.GetProperty("srcOp").GetString(),
                    tc.GetProperty("traceId").GetString(),
                    tc.GetProperty("maxLen").GetInt32()));
        }

        foreach (var tc in root.GetProperty("gcsCustomAuditHeaders").EnumerateArray())
        {
            var inp = tc.GetProperty("input");
            var got = AuditSanitizer.GcsCustomAuditHeaders(new GCSAuditInfo(
                inp.GetProperty("actor").GetString() ?? "",
                inp.GetProperty("oid").GetString() ?? "",
                inp.GetProperty("srcOp").GetString() ?? "",
                inp.GetProperty("tenant").GetString() ?? ""));
            Assert.True(got.Count <= 4);
            Assert.Equal(ToStringDict(tc.GetProperty("expected")), got);
        }

        foreach (var tc in root.GetProperty("spannerRequestTag").EnumerateArray())
        {
            var inp = tc.GetProperty("input");
            var got = AuditSanitizer.FormatSpannerRequestTag(
                new SpannerTagInfo(
                    inp.GetProperty("actor").GetString() ?? "",
                    inp.GetProperty("operation").GetString() ?? "",
                    inp.GetProperty("traceId").GetString() ?? "",
                    inp.GetProperty("table").GetString() ?? "",
                    inp.GetProperty("collection").GetString() ?? ""),
                tc.GetProperty("maxLen").GetInt32());
            Assert.Equal(tc.GetProperty("expected").GetString(), got);
        }

        var pubsub = root.GetProperty("pubsubAuditAttributes");
        foreach (var tc in pubsub.GetProperty("build").EnumerateArray())
        {
            Assert.Equal(
                ToStringDict(tc.GetProperty("expected")),
                AuditSanitizer.PubSubAuditAttributes(tc.GetProperty("actor").GetString()));
        }
        foreach (var tc in pubsub.GetProperty("extract").EnumerateArray())
        {
            Assert.Equal(
                tc.GetProperty("expected").GetString(),
                AuditSanitizer.ExtractPubSubActorSubject(ToStringDict(tc.GetProperty("attributes"))));
        }
        var baseAttrs = new Dictionary<string, string> { ["existing"] = "v1" };
        var injected = AuditSanitizer.InjectPubSubAuditAttributes(baseAttrs, "alice@corp.com");
        Assert.Single(baseAttrs);
        Assert.Equal("alice@corp.com", injected["ce-actorsubject"]);
        Assert.Equal("v1", injected["existing"]);

        var principals = root.GetProperty("principals");
        foreach (var tc in principals.GetProperty("workforce").EnumerateArray())
        {
            Assert.Equal(
                tc.GetProperty("expected").GetString(),
                AuditSanitizer.FormatWorkforcePrincipal(
                    tc.GetProperty("poolId").GetString(),
                    tc.GetProperty("subject").GetString()));
        }
        foreach (var tc in principals.GetProperty("workload").EnumerateArray())
        {
            Assert.Equal(
                tc.GetProperty("expected").GetString(),
                AuditSanitizer.FormatWorkloadPrincipal(
                    tc.GetProperty("poolId").GetString(),
                    tc.GetProperty("subject").GetString()));
        }
    }

    [Fact]
    public void GoldenTraceNormalizationMatchesVectorsIncludingMaxUint64()
    {
        var tn = Golden.RootElement.GetProperty("traceNormalization");

        foreach (var tc in tn.GetProperty("roundTrip").EnumerateArray())
        {
            var expected = new TraceContext(
                tc.GetProperty("traceId").GetString()!,
                tc.GetProperty("spanId").GetString()!,
                tc.GetProperty("flags").GetByte());

            var w3c = TraceContext.ParseW3CTraceparent(tc.GetProperty("w3cTraceparent").GetString());
            Assert.Equal(expected, w3c);
            Assert.Equal(tc.GetProperty("w3cTraceparent").GetString(), w3c.ToW3CTraceparent());
            Assert.Equal(tc.GetProperty("awsXRay").GetString(), w3c.ToXRayTraceId());
            Assert.Equal(tc.GetProperty("azureDiagnosticId").GetString(), w3c.ToAzureDiagnosticId());
            Assert.Equal(tc.GetProperty("azureLegacyRequestId").GetString(), w3c.ToAzureLegacyRequestId());
            Assert.Equal(tc.GetProperty("gcpCloudTraceContext").GetString(), w3c.ToCloudTraceContext());

            Assert.Equal(expected, TraceContext.ParseXRayTraceId(tc.GetProperty("awsXRay").GetString()));
            Assert.Equal(expected, TraceContext.ParseAzureDiagnosticId(tc.GetProperty("azureDiagnosticId").GetString()));
            Assert.Equal(
                expected with { TraceFlags = 1 },
                TraceContext.ParseAzureDiagnosticId(tc.GetProperty("azureLegacyRequestId").GetString()));
            Assert.Equal(expected, TraceContext.ParseCloudTraceContext(tc.GetProperty("gcpCloudTraceContext").GetString()));
        }

        foreach (var tc in tn.GetProperty("parseEdgeCases").EnumerateArray())
        {
            var got = ParseByFormat(tc.GetProperty("format").GetString()!, tc.GetProperty("input").GetString()!);
            var exp = tc.GetProperty("expected");
            Assert.Equal(
                new TraceContext(
                    exp.GetProperty("traceId").GetString()!,
                    exp.GetProperty("spanId").GetString()!,
                    exp.GetProperty("flags").GetByte()),
                got);
        }

        foreach (var tc in tn.GetProperty("invalid").EnumerateArray())
        {
            Assert.Throws<FormatException>(
                () => ParseByFormat(tc.GetProperty("format").GetString()!, tc.GetProperty("input").GetString()!));
        }

        foreach (var tc in tn.GetProperty("extractPrecedence").EnumerateArray())
        {
            var got = TraceContext.Extract(ToStringDict(tc.GetProperty("headers")));
            Assert.NotNull(got);
            Assert.Equal(tc.GetProperty("expectedTraceId").GetString(), got.TraceId);
        }
    }

    [Fact]
    public void GoldenKeyHashPolicyAndAuditRecordV1MatchVectors()
    {
        var root = Golden.RootElement;

        foreach (var tc in root.GetProperty("keyHash").EnumerateArray())
        {
            Assert.Equal(
                tc.GetProperty("expected").GetString(),
                AuditSanitizer.ComputeKeyHash(tc.GetProperty("rawKey").GetString(), tc.GetProperty("salt").GetString()));
        }
        Assert.Throws<ArgumentException>(() => AuditSanitizer.ComputeKeyHash("ssn:123", ""));
        Assert.Throws<ArgumentException>(() => AuditSanitizer.ComputeKeyHash("ssn:123", Array.Empty<byte>()));

        foreach (var tc in root.GetProperty("auditProfileMatrix").EnumerateArray())
        {
            var profile = AuditEnumExtensions.ParseAuditProfile(tc.GetProperty("profile").GetString());
            var decision = AuditEnumExtensions.ParseAuditDecision(tc.GetProperty("decision").GetString()!);
            var category = AuditEnumExtensions.ParseOperationCategory(tc.GetProperty("category").GetString()!);
            var got = AuditSanitizer.ShouldEmitAuditRecord(
                profile,
                decision,
                category,
                tc.GetProperty("forceEmit").GetBoolean(),
                tc.GetProperty("dataReadSampleRate").GetDouble());
            Assert.Equal(tc.GetProperty("expectedEmit").GetBoolean(), got);
        }

        var v1 = root.GetProperty("auditRecordV1");
        var rawKey = v1.GetProperty("allowInputRawKey").GetString()!;
        var allowRec = AuditRecord.Build(
            sourceOperation: new SourceOperation
            {
                Service = "dynamodb",
                Action = "PutItem",
                Resource = "PatientCharts",
                RawKey = rawKey,
            },
            salt: v1.GetProperty("salt").GetString(),
            decision: AuditDecision.Allow,
            category: OperationCategory.DataWrite,
            authMode: AuthMode.FederatedPrincipal,
            actorVerified: true,
            sourcePrincipal: new SourcePrincipal
            {
                Cloud = "aws",
                Arn = "arn:aws:sts::123456789012:assumed-role/ClinicalReader/dr.smith@hospital.org",
                FederatedSubject = "dr.smith@hospital.org",
                TenantId = "clinic-west",
            },
            gcpIdentity: new GCPIdentity
            {
                Type = GCPIdentityType.WorkforceFederation.ToWireValue(),
                Principal = "principal://iam.googleapis.com/locations/global/workforcePools/entra-prod/subject/dr.smith@hospital.org",
            },
            gcpTarget: new GCPTarget
            {
                Service = "spanner.googleapis.com",
                Resource = "projects/my-gcp-prod/instances/hipaa/databases/ehr/tables/PatientCharts",
            },
            traceId: "4bf92f3577b34da6a3ce929d0e0e4736",
            timestamp: v1.GetProperty("timestamp").GetString(),
            logRawKeys: false);

        var allowJson = allowRec.ToJson();
        Assert.DoesNotContain(rawKey, allowJson, StringComparison.Ordinal);
        Assert.True(JsonNode.DeepEquals(
            JsonNode.Parse(v1.GetProperty("allowRedactedExpected").GetRawText()),
            JsonNode.Parse(allowJson)));

        var denyRec = AuditRecord.Build(
            sourceOperation: new SourceOperation
            {
                Service = "dynamodb",
                Action = "CreateTable",
                Resource = "orders",
            },
            salt: v1.GetProperty("salt").GetString(),
            decision: AuditDecision.Deny,
            authMode: AuthMode.FederatedPrincipal,
            actorVerified: false,
            sourcePrincipal: new SourcePrincipal { Cloud = "aws" },
            reason: "control-plane writes managed by Terraform",
            errorCode: "AccessDenied",
            timestamp: v1.GetProperty("timestamp").GetString());

        Assert.True(JsonNode.DeepEquals(
            JsonNode.Parse(v1.GetProperty("denyExpected").GetRawText()),
            JsonNode.Parse(denyRec.ToJson())));
    }

    private sealed class FakeNativeClient(string id)
    {
        public string Id { get; } = id;
    }

    [Fact]
    public async Task BridgeClientEscapeHatchNestingExceptionIdempotentDisposeAndAsyncIsolation()
    {
        var native = new FakeNativeClient("spanner-1");
        var client = new BridgeClient<FakeNativeClient>(native);
        Assert.Same(native, client.NativeClient);
        Assert.Same(native, client.Native<object>());
        Assert.Equal(SchemaMode.BilingualNative, client.SchemaMode);
        Assert.Equal(SchemaMode.StrictEnvelope, new BridgeClient<FakeNativeClient>(native, "strict_envelope").SchemaMode);
        Assert.Throws<ArgumentException>(() => new BridgeClient<FakeNativeClient>(native, "INVALID"));

        Assert.Null(AuditScopeContext.Current);

        var outer = new AuditActor { Actor = "outer@corp.com" };
        var inner = new AuditActor { Actor = "inner@corp.com" };
        var deep = new AuditActor { Actor = "deep@corp.com" };

        // Nesting + sync exception unwinding + idempotent double dispose
        using (var outerScope = client.WithAuditActor(outer))
        {
            Assert.Equal(outer, client.EffectiveAuditActor);
            Assert.Throws<InvalidOperationException>(() => client.WithAuditActor(inner, () =>
            {
                Assert.Equal(inner, client.EffectiveAuditActor);
                using (client.WithAuditActor(deep))
                {
                    Assert.Equal(deep, client.EffectiveAuditActor);
                }
                Assert.Equal(inner, client.EffectiveAuditActor);
                throw new InvalidOperationException("boom");
            }));
            Assert.Equal(outer, client.EffectiveAuditActor);
            outerScope.Dispose();
            outerScope.Dispose();
        }
        Assert.Null(AuditScopeContext.Current);

        // Async exception unwinding
        await client.WithAuditActorAsync(outer, async () =>
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => client.WithAuditActorAsync(inner, async () =>
            {
                await Task.Yield();
                Assert.Equal(inner, client.EffectiveAuditActor);
                throw new InvalidOperationException("async-boom");
            }));
            Assert.Equal(outer, client.EffectiveAuditActor);
        });
        Assert.Null(AuditScopeContext.Current);

        // Bound vs ambient precedence
        var bound = client.ForAuditActor(new AuditActor { Actor = "bound@corp.com" });
        Assert.Null(client.BoundAuditActor);
        Assert.Same(native, bound.NativeClient);
        Assert.Equal("bound@corp.com", bound.EffectiveAuditActor?.Actor);
        using (bound.WithAuditActor(new AuditActor { Actor = "ambient@corp.com" }))
        {
            Assert.Equal("ambient@corp.com", bound.EffectiveAuditActor?.Actor);
        }
        Assert.Equal("bound@corp.com", bound.EffectiveAuditActor?.Actor);

        // 24 concurrent Task.Run branches interleaving Task.Yield + Task.Delay
        var tasks = Enumerable.Range(0, 24).Select(idx => Task.Run(async () =>
        {
            var name = $"worker-{idx}@corp.com";
            using var _ = client.WithAuditActor(new AuditActor { Actor = name, OidcToken = $"secret-{idx}" });
            await Task.Yield();
            Assert.Equal(name, client.EffectiveAuditActor?.Actor);
            await Task.Delay(1);
            var hdrs = client.BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "dynamodb.GetItem" });
            Assert.Equal($"actor={name};src=dynamodb.GetItem", hdrs.RequestReason);
        }));
        await Task.WhenAll(tasks);
        Assert.Null(AuditScopeContext.Current);
    }

    [Fact]
    public void AuditActorRedactsOidcTokenAcrossToStringJsonAndHeaders()
    {
        const string secretJwt = "eyJhbGciOiJSUzI1NiJ9.eyJzdWIiOiJhbGljZSJ9.SUPER_SECRET_SIG";
        var actor = new AuditActor
        {
            Actor = "alice@corp.com",
            Oid = "oid-1",
            OidcToken = secretJwt,
            Tenant = "clinic-west",
            SrcOp = "dynamodb.PutItem",
            TraceId = "4bf92f3577b34da6a3ce929d0e0e4736",
        };

        Assert.DoesNotContain(secretJwt, actor.ToString(), StringComparison.Ordinal);
        Assert.Contains("[REDACTED]", actor.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain(secretJwt, JsonSerializer.Serialize(actor), StringComparison.Ordinal);

        var hdrs = AuditSanitizer.BuildAuditHeaders(new AuditHeaderOptions { Actor = actor });
        Assert.DoesNotContain(secretJwt, hdrs.RequestReason, StringComparison.Ordinal);
        Assert.DoesNotContain(secretJwt, hdrs.SpannerRequestTag, StringComparison.Ordinal);
        foreach (var v in hdrs.ToHttpHeaders(includeGcs: true).Values)
        {
            Assert.DoesNotContain(secretJwt, v, StringComparison.Ordinal);
        }
        foreach (var v in hdrs.ToGrpcMetadata(includeGcs: true).Values)
        {
            Assert.DoesNotContain(secretJwt, v, StringComparison.Ordinal);
        }
        foreach (var v in hdrs.PubSubAttributes.Values)
        {
            Assert.DoesNotContain(secretJwt, v, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task AuditScopeContextOutOfOrderAndCrossBranchDisposalDoesNotResurrectOrClobber()
    {
        Assert.Null(AuditScopeContext.Current);

        // 2-level out-of-order: dispose outer while inner is still open, then dispose inner.
        var outer = AuditScopeContext.Push(new AuditActor { Actor = "outer@example.com" });
        var inner = AuditScopeContext.Push(new AuditActor { Actor = "inner@example.com" });
        Assert.Equal("inner@example.com", AuditScopeContext.Current?.Actor);

        outer.Dispose();
        Assert.Equal("inner@example.com", AuditScopeContext.Current?.Actor);
        outer.Dispose(); // idempotent repeat
        Assert.Equal("inner@example.com", AuditScopeContext.Current?.Actor);

        inner.Dispose();
        Assert.Null(AuditScopeContext.Current);
        inner.Dispose(); // idempotent repeat
        Assert.Null(AuditScopeContext.Current);

        // Verify zero resurrection in subsequent code and spawned Task.Run children.
        var childActor = await Task.Run(() => AuditScopeContext.Current?.Actor);
        Assert.Null(childActor);

        // 3-level out-of-order: A, B, C -> dispose B, dispose A, dispose C.
        var scopeA = AuditScopeContext.Push(new AuditActor { Actor = "a@example.com" });
        var scopeB = AuditScopeContext.Push(new AuditActor { Actor = "b@example.com" });
        var scopeC = AuditScopeContext.Push(new AuditActor { Actor = "c@example.com" });
        Assert.Equal("c@example.com", AuditScopeContext.Current?.Actor);

        scopeB.Dispose();
        Assert.Equal("c@example.com", AuditScopeContext.Current?.Actor);
        scopeA.Dispose();
        Assert.Equal("c@example.com", AuditScopeContext.Current?.Actor);
        scopeC.Dispose();
        Assert.Null(AuditScopeContext.Current);

        // 3-level out-of-order: A, B, C -> dispose B, dispose C (falls back to A), dispose A.
        var sA = AuditScopeContext.Push(new AuditActor { Actor = "a2@example.com" });
        var sB = AuditScopeContext.Push(new AuditActor { Actor = "b2@example.com" });
        var sC = AuditScopeContext.Push(new AuditActor { Actor = "c2@example.com" });
        sB.Dispose();
        Assert.Equal("c2@example.com", AuditScopeContext.Current?.Actor);
        sC.Dispose();
        Assert.Equal("a2@example.com", AuditScopeContext.Current?.Actor);
        sA.Dispose();
        Assert.Null(AuditScopeContext.Current);

        // Cross-branch disposal: disposing parentHandle inside child Task.Run must not clobber childHandle.
        var parentHandle = AuditScopeContext.Push(new AuditActor { Actor = "branch-a@example.com" });
        await Task.Run(() =>
        {
            using (AuditScopeContext.Push(new AuditActor { Actor = "branch-b@example.com" }))
            {
                parentHandle.Dispose();
                Assert.Equal("branch-b@example.com", AuditScopeContext.Current?.Actor);
            }
            Assert.Null(AuditScopeContext.Current);
        });
        Assert.Null(AuditScopeContext.Current);

        // Cross-branch disposal with active ancestor: child skips disposed parent and lands cleanly on root.
        using (AuditScopeContext.Push(new AuditActor { Actor = "root@example.com" }))
        {
            var midHandle = AuditScopeContext.Push(new AuditActor { Actor = "mid@example.com" });
            await Task.Run(() =>
            {
                using (AuditScopeContext.Push(new AuditActor { Actor = "leaf@example.com" }))
                {
                    midHandle.Dispose();
                    Assert.Equal("leaf@example.com", AuditScopeContext.Current?.Actor);
                }
                Assert.Equal("root@example.com", AuditScopeContext.Current?.Actor);
            });
            Assert.Equal("root@example.com", AuditScopeContext.Current?.Actor);
        }
        Assert.Null(AuditScopeContext.Current);
    }

    private static TraceContext ParseByFormat(string format, string input) => format switch
    {
        "w3c" => TraceContext.ParseW3CTraceparent(input),
        "xray" => TraceContext.ParseXRayTraceId(input),
        "azure" => TraceContext.ParseAzureDiagnosticId(input),
        "gcp" => TraceContext.ParseCloudTraceContext(input),
        _ => throw new ArgumentException($"unknown format: {format}"),
    };

    private static Dictionary<string, string> ToStringDict(JsonElement element)
    {
        var dict = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var prop in element.EnumerateObject())
        {
            dict[prop.Name] = prop.Value.GetString() ?? "";
        }
        return dict;
    }
}
