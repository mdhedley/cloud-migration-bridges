using System.Text;
using System.Text.Json;
using CloudMigrationBridges.SecretsConfigKms;
using Xunit;

namespace CloudMigrationBridges.SecretsConfigKms.Tests;

public sealed class GoldenVectorTests
{
    private static JsonDocument LoadVectors()
    {
        var cur = new DirectoryInfo(AppContext.BaseDirectory);
        for (int i = 0; i < 10 && cur is not null; i++, cur = cur.Parent)
        {
            var candidate = Path.Combine(cur.FullName, "conformance", "vectors", "tier-a", "secrets-config-kms.golden.json");
            if (File.Exists(candidate))
            {
                return JsonDocument.Parse(File.ReadAllText(candidate));
            }
        }
        throw new FileNotFoundException("secrets-config-kms.golden.json not found");
    }

    [Fact]
    public void TierAGoldenVectors()
    {
        using var doc = LoadVectors();
        var root = doc.RootElement;
        Assert.Equal("tier-a.vectors.v1", root.GetProperty("schemaVersion").GetString());
        Assert.Equal("secrets-config-kms", root.GetProperty("bridgeId").GetString());

        foreach (var c in root.GetProperty("normalizeSecretName").EnumerateArray())
        {
            var (awsName, gcpId) = SecretsKmsCrypto.NormalizeSecretName(c.GetProperty("raw").GetString()!);
            Assert.Equal(c.GetProperty("expectedAwsName").GetString()!, awsName);
            Assert.Equal(c.GetProperty("expectedGcpId").GetString()!, gcpId);
        }

        foreach (var c in root.GetProperty("canonicalAad").EnumerateArray())
        {
            var ctx = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var prop in c.GetProperty("context").EnumerateObject())
            {
                ctx[prop.Name] = prop.Value.GetString()!;
            }
            byte[] aad = SecretsKmsCrypto.CanonicalAad(ctx);
            Assert.Equal(c.GetProperty("expected").GetString()!, Encoding.UTF8.GetString(aad));
        }

        var gkms = root.GetProperty("gkmsEnvelope");
        foreach (var c in gkms.GetProperty("valid").EnumerateArray())
        {
            byte[] ct = Convert.FromBase64String(c.GetProperty("ciphertextBase64").GetString()!);
            string keyName = c.GetProperty("keyName").GetString()!;
            byte[] wrapped = SecretsKmsCrypto.WrapGkms(keyName, ct);
            Assert.Equal(c.GetProperty("expectedBlobBase64").GetString()!, Convert.ToBase64String(wrapped));
            var (gotKey, gotCt) = SecretsKmsCrypto.UnwrapGkms(wrapped);
            Assert.Equal(keyName, gotKey);
            Assert.Equal(ct, gotCt);
        }

        foreach (var c in gkms.GetProperty("invalid").EnumerateArray())
        {
            byte[] blob = Convert.FromBase64String(c.GetProperty("blobBase64").GetString()!);
            Assert.Throws<FormatException>(() => SecretsKmsCrypto.UnwrapGkms(blob));
        }

        foreach (var c in root.GetProperty("deleteSecretRecoveryWindow").EnumerateArray())
        {
            bool force = c.GetProperty("forceDelete").GetBoolean();
            var winProp = c.GetProperty("recoveryWindowInDays");
            int? window = winProp.ValueKind == JsonValueKind.Null ? null : winProp.GetInt32();
            if (c.GetProperty("expectError").GetBoolean())
            {
                Assert.Throws<ArgumentException>(() => SecretsKmsCrypto.ValidateDeleteSecretWindow(force, window));
            }
            else
            {
                Assert.Equal(c.GetProperty("expectedDays").GetInt32(), SecretsKmsCrypto.ValidateDeleteSecretWindow(force, window));
            }
        }

        foreach (var c in root.GetProperty("secretVersionResolution").EnumerateArray())
        {
            string vid = c.GetProperty("versionId").GetString()!;
            string stage = c.GetProperty("versionStage").GetString()!;
            var enabled = c.GetProperty("enabledVersions").EnumerateArray().Select(e => e.GetString()!).ToList();
            if (c.GetProperty("expectError").GetBoolean())
            {
                Assert.Throws<InvalidOperationException>(() => SecretsKmsCrypto.ResolveSecretVersionRef(vid, stage, enabled));
            }
            else
            {
                Assert.Equal(c.GetProperty("expectedVersion").GetString()!, SecretsKmsCrypto.ResolveSecretVersionRef(vid, stage, enabled));
            }
        }
    }
}
