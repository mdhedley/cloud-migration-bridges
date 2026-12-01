#nullable enable

using CloudMigrationBridges.Core;
using Xunit;

namespace CloudMigrationBridges.Core.Tests;

public sealed class Stage2ConfigTests
{
    private sealed class StubNativeClient
    {
        public string Ping() => "ok";
    }

    [Fact]
    public void DefaultsAndLoadersWork()
    {
        var defaults = new Stage2SdkConfig();
        Assert.Equal("", defaults.BridgeSlug);
        Assert.Equal("us-central1", defaults.Region);
        Assert.Equal("BILINGUAL_NATIVE", defaults.SchemaMode);
        Assert.Equal("FEDERATED_PRINCIPAL", defaults.AuthMode);
        Assert.Equal("mutations_and_denials", defaults.AuditProfile);
        Assert.Equal("bridge.audit.v1", defaults.AuditSchemaVersion);
        Assert.Equal(365, defaults.ImmutableAuditRetentionDays);

        var tmpPath = Path.Combine(Path.GetTempPath(), $"stage2_cfg_{Guid.NewGuid():N}.json");
        try
        {
            File.WriteAllText(
                tmpPath,
                """
                {
                  "bridge_slug": "aws-eventbridge",
                  "project_id": "file-proj",
                  "region": "us-east1",
                  "schema_mode": "STRICT_ENVELOPE",
                  "audit_log_raw_keys": true,
                  "auto_provision_dev": true,
                  "immutable_audit_retention_days": 730,
                  "direct_path_enabled": true,
                  "gcp_resource_ids": {"bus": "events-bus"},
                  "labels": {"env": "staging"},
                  "extra": {"shards": 2}
                }
                """);
            var fromFile = Stage2SdkConfig.FromJsonFile(tmpPath);
            Assert.Equal("aws-eventbridge", fromFile.BridgeSlug);
            Assert.Equal("file-proj", fromFile.ProjectId);
            Assert.Equal("us-east1", fromFile.Region);
            Assert.Equal("STRICT_ENVELOPE", fromFile.SchemaMode);
            Assert.True(fromFile.AuditLogRawKeys);
            Assert.True(fromFile.AutoProvisionDev);
            Assert.Equal(730, fromFile.ImmutableAuditRetentionDays);
            Assert.True(fromFile.DirectPathEnabled);
            Assert.Equal("events-bus", fromFile.GcpResourceIds["bus"]);
            Assert.Equal("staging", fromFile.Labels["env"]);
            Assert.Equal(2, fromFile.Extra["shards"].GetInt32());
        }
        finally
        {
            if (File.Exists(tmpPath))
            {
                File.Delete(tmpPath);
            }
        }

        var fromEnv = Stage2SdkConfig.FromEnv(new Dictionary<string, string?>
        {
            ["BRIDGE_SLUG"] = "aws-kinesis",
            ["GCP_PROJECT_ID"] = "env-proj",
            ["GCP_REGION"] = "europe-west1",
            ["AUDIT_LOG_RAW_KEYS"] = "yes",
            ["AUTO_PROVISION_DEV"] = "1",
            ["IMMUTABLE_AUDIT_RETENTION_DAYS"] = "90",
            ["DIRECT_PATH_ENABLED"] = "true",
        });
        Assert.Equal("aws-kinesis", fromEnv.BridgeSlug);
        Assert.Equal("env-proj", fromEnv.ProjectId);
        Assert.Equal("europe-west1", fromEnv.Region);
        Assert.True(fromEnv.AuditLogRawKeys);
        Assert.True(fromEnv.AutoProvisionDev);
        Assert.Equal(90, fromEnv.ImmutableAuditRetentionDays);
        Assert.True(fromEnv.DirectPathEnabled);

        var fromJsonEnv = Stage2SdkConfig.FromEnv(new Dictionary<string, string?>
        {
            ["STAGE2_SDK_CONFIG_JSON"] = """{"bridge_slug":"azure-eventgrid","project_id":"json-env"}""",
        });
        Assert.Equal("azure-eventgrid", fromJsonEnv.BridgeSlug);
        Assert.Equal("json-env", fromJsonEnv.ProjectId);
    }

    [Fact]
    public void EnvelopeExposesNativeConfigAndAuditHeaders()
    {
        var native = new StubNativeClient();
        var cfg = new Stage2SdkConfig
        {
            BridgeSlug = "aws-eventbridge",
            ProjectId = "demo-project",
            SchemaMode = "STRICT_ENVELOPE",
            GcpResourceIds = new Dictionary<string, string> { ["primary"] = "res-1" },
        };
        var envelope = new Stage2Envelope<StubNativeClient>(native, cfg);

        Assert.Same(native, envelope.NativeClient);
        Assert.Same(native, envelope.Native<StubNativeClient>());
        Assert.Equal(SchemaMode.StrictEnvelope, envelope.SchemaMode);
        Assert.Equal("res-1", envelope.Config.GcpResourceIds["primary"]);

        using (envelope.WithAuditActor(new AuditActor { Actor = "user:alice@example.com", Reason = "unit-test" }))
        {
            var res = envelope.Invoke("PutEvents", (n, h) => $"{n.Ping()}:{h.RequestReason}", "trace-1");
            Assert.Contains("ok:actor=user:alice@example.com", res);
        }

        var bound = envelope.ForAuditActor(new AuditActor { Actor = "bound@example.com", Reason = "bound" });
        Assert.Same(native, bound.NativeClient);
        Assert.Contains("actor=bound@example.com", bound.BuildAuditHeaders(new AuditHeaderOptions { SrcOp = "Publish" }).RequestReason);
    }
}
