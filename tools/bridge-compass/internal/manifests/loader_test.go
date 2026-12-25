package manifests_test

import (
	"bytes"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/manifests"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/manifests/embedded"
)

func TestEmbeddedManifestsMatchRepoManifests(t *testing.T) {
	repoDir := filepath.Clean(filepath.Join("..", "..", "..", "..", "manifests"))
	repoFiles, err := filepath.Glob(filepath.Join(repoDir, "*.manifest.json"))
	if err != nil || len(repoFiles) == 0 {
		t.Fatalf("failed locating repo manifests in %s: %v", repoDir, err)
	}
	sort.Strings(repoFiles)

	entries, err := fs.ReadDir(embedded.FS, ".")
	if err != nil {
		t.Fatalf("read embedded FS: %v", err)
	}
	var embeddedNames []string
	for _, e := range entries {
		if strings.HasSuffix(e.Name(), ".manifest.json") {
			embeddedNames = append(embeddedNames, e.Name())
		}
	}
	sort.Strings(embeddedNames)

	if len(embeddedNames) != len(repoFiles) {
		t.Fatalf("embedded manifest count %d != repo manifest count %d", len(embeddedNames), len(repoFiles))
	}

	for i, rf := range repoFiles {
		base := filepath.Base(rf)
		if embeddedNames[i] != base {
			t.Fatalf("manifest mismatch at %d: embedded=%s repo=%s", i, embeddedNames[i], base)
		}
		repoBytes, err := os.ReadFile(rf)
		if err != nil {
			t.Fatalf("read %s: %v", rf, err)
		}
		embBytes, err := fs.ReadFile(embedded.FS, base)
		if err != nil {
			t.Fatalf("read embedded %s: %v", base, err)
		}
		if !bytes.Equal(repoBytes, embBytes) {
			t.Fatalf("embedded manifest %s drifted from %s", base, rf)
		}
	}
}

func TestLoadFromOutOfTreeFallsBackToEmbedded(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("BRIDGE_COMPASS_MANIFESTS_DIR", "")
	t.Chdir(tmp)
	loaded, err := manifests.Load("", tmp)
	if err != nil {
		t.Fatalf("Load from out-of-tree temp dir failed: %v", err)
	}
	if len(loaded) < 8 {
		t.Fatalf("expected >= 8 manifests, got %d", len(loaded))
	}
}

func TestLoadWithMetadataIgnoresForgedTargetAndCwdManifests(t *testing.T) {
	tmp := t.TempDir()
	forgedDir := filepath.Join(tmp, "manifests")
	if err := os.MkdirAll(forgedDir, 0o755); err != nil {
		t.Fatalf("mkdir forged manifests: %v", err)
	}
	forged := `{"manifestVersion":"1.0.0","bridgeId":"forged-bridge","displayName":"Forged","tier":"tier-1","sourceCloud":"aws","sourceService":"Forged"}`
	if err := os.WriteFile(filepath.Join(forgedDir, "forged.manifest.json"), []byte(forged), 0o644); err != nil {
		t.Fatalf("write forged manifest: %v", err)
	}

	t.Setenv("BRIDGE_COMPASS_MANIFESTS_DIR", "")
	t.Chdir(tmp)

	res, err := manifests.LoadWithMetadata("", tmp)
	if err != nil {
		t.Fatalf("LoadWithMetadata default failed: %v", err)
	}
	if res.Source != "embedded" {
		t.Fatalf("expected source 'embedded', got %q", res.Source)
	}
	if len(res.SHA256) != 64 {
		t.Fatalf("expected 64-char hex sha256, got %q", res.SHA256)
	}
	for _, m := range res.Manifests {
		if m.BridgeID == "forged-bridge" {
			t.Fatalf("default LoadWithMetadata must ignore forged manifests in targetPath/cwd")
		}
	}

	// Explicit override loads the specified directory and reports deterministic dir:<abs> source.
	override, err := manifests.LoadWithMetadata(forgedDir, "")
	if err != nil {
		t.Fatalf("LoadWithMetadata explicit dir failed: %v", err)
	}
	absForged, _ := filepath.Abs(forgedDir)
	if override.Source != "dir:"+absForged {
		t.Fatalf("expected source %q, got %q", "dir:"+absForged, override.Source)
	}
	if len(override.Manifests) != 1 || override.Manifests[0].BridgeID != "forged-bridge" {
		t.Fatalf("expected forged manifest from explicit override, got %+v", override.Manifests)
	}
	if override.SHA256 == res.SHA256 || len(override.SHA256) != 64 {
		t.Fatalf("expected distinct 64-char sha256 for override, got %q", override.SHA256)
	}

	// Env var override also works when explicitDir is empty.
	t.Setenv("BRIDGE_COMPASS_MANIFESTS_DIR", forgedDir)
	envRes, err := manifests.LoadWithMetadata("", "")
	if err != nil {
		t.Fatalf("LoadWithMetadata env override failed: %v", err)
	}
	if envRes.Source != "dir:"+absForged || envRes.SHA256 != override.SHA256 {
		t.Fatalf("env override mismatch: got source=%q sha=%q", envRes.Source, envRes.SHA256)
	}
}

func TestManifestCategory0TargetAndLifecycleUnmarshal(t *testing.T) {
	rawObj := `{
		"manifestVersion": "1.0.0",
		"bridgeId": "test-bridge",
		"displayName": "Test Bridge",
		"specPaths": ["docs/specs/tier-1/01-aws-dynamodb.md"],
		"terraformModules": ["//terraform/modules/aws-dynamodb"],
		"tier": "tier-1",
		"sourceCloud": "aws",
		"sourceService": "Test",
		"lifecycleStatus": "maintenance_category0_available",
		"category0Target": {
			"targetService": "Cloud Firestore MongoDB Compatibility",
			"minSdkVersion": "4.0.0",
			"guidePath": "docs/playbooks/stage1-to-stage3-evolution.md"
		},
		"operations": [
			{
				"operation": "DeleteGlobalTable",
				"subService": "DynamoDB",
				"plane": "control_write",
				"status": "unsupported",
				"gcpMapping": "Terraform",
				"remediation": "Manage multi-region replication via Terraform."
			}
		]
	}`
	var m manifests.Manifest
	if err := json.Unmarshal([]byte(rawObj), &m); err != nil {
		t.Fatalf("unmarshal object manifest: %v", err)
	}
	if m.LifecycleStatus != "maintenance_category0_available" {
		t.Fatalf("unexpected lifecycleStatus: %q", m.LifecycleStatus)
	}
	if m.Category0Target == nil || m.Category0Target.TargetService != "Cloud Firestore MongoDB Compatibility" || m.Category0Target.MinSDKVersion != "4.0.0" {
		t.Fatalf("unexpected Category0Target: %+v", m.Category0Target)
	}
	if m.Operations[0].Remediation != "Manage multi-region replication via Terraform." {
		t.Fatalf("unexpected Remediation: %q", m.Operations[0].Remediation)
	}

	var strTgt manifests.Category0Target
	if err := json.Unmarshal([]byte(`"Cloud Bigtable Cassandra Proxy"`), &strTgt); err != nil {
		t.Fatalf("unmarshal string category0Target: %v", err)
	}
	if strTgt.TargetService != "Cloud Bigtable Cassandra Proxy" {
		t.Fatalf("unexpected string Category0Target: %+v", strTgt)
	}
}

func TestManifestStage2PerLanguageCoverageMetadata(t *testing.T) {
	loaded, err := manifests.Load("", ".")
	if err != nil {
		t.Fatalf("Load manifests: %v", err)
	}
	byID := make(map[string]manifests.Manifest, len(loaded))
	for _, m := range loaded {
		byID[m.BridgeID] = m
	}

	ddb, ok := byID["aws-dynamodb"]
	if !ok {
		t.Fatalf("aws-dynamodb manifest not loaded")
	}
	if ddb.SDKIdentifiers.Go.Stage2Maturity != "ga" {
		t.Fatalf("expected aws-dynamodb Go stage2Maturity=ga, got %q", ddb.SDKIdentifiers.Go.Stage2Maturity)
	}
	if strings.Contains(ddb.SDKIdentifiers.Go.Stage2WrapperPackage, "(preview)") {
		t.Fatalf("unexpected (preview) in GA aws-dynamodb Go stage2WrapperPackage: %q", ddb.SDKIdentifiers.Go.Stage2WrapperPackage)
	}
	if len(ddb.SDKIdentifiers.Go.Stage2ImplementedOperations) < 8 {
		t.Fatalf("expected >=8 Go aws-dynamodb implemented operations, got %+v", ddb.SDKIdentifiers.Go.Stage2ImplementedOperations)
	}
	if len(ddb.SDKIdentifiers.Go.Stage2MissingOperations) != 3 {
		t.Fatalf("expected 3 Go aws-dynamodb missing operations (BatchGetItem/BatchWriteItem/TransactGetItems), got %+v", ddb.SDKIdentifiers.Go.Stage2MissingOperations)
	}
	if ddb.SDKIdentifiers.Java.Stage2Maturity != "ga" {
		t.Fatalf("expected aws-dynamodb Java stage2Maturity=ga, got %q", ddb.SDKIdentifiers.Java.Stage2Maturity)
	}
	if strings.Contains(ddb.SDKIdentifiers.Java.Stage2WrapperPackage, "(preview)") {
		t.Fatalf("expected aws-dynamodb Java stage2WrapperPackage without preview suffix, got %q", ddb.SDKIdentifiers.Java.Stage2WrapperPackage)
	}
	if len(ddb.SDKIdentifiers.Java.Stage2ImplementedOperations) < 8 || len(ddb.SDKIdentifiers.Java.Stage2MissingOperations) != 3 {
		t.Fatalf("unexpected Java aws-dynamodb operations coverage: %+v", ddb.SDKIdentifiers.Java)
	}
	if ddb.SDKIdentifiers.CSharp.Stage2Maturity != "ga" {
		t.Fatalf("expected aws-dynamodb C# stage2Maturity=ga, got %q", ddb.SDKIdentifiers.CSharp.Stage2Maturity)
	}
	if strings.Contains(ddb.SDKIdentifiers.CSharp.Stage2WrapperPackage, "(preview)") {
		t.Fatalf("expected aws-dynamodb C# stage2WrapperPackage without (preview), got %q", ddb.SDKIdentifiers.CSharp.Stage2WrapperPackage)
	}
	if len(ddb.SDKIdentifiers.CSharp.Stage2ImplementedOperations) < 8 || len(ddb.SDKIdentifiers.CSharp.Stage2MissingOperations) != 3 {
		t.Fatalf("unexpected C# aws-dynamodb operations metadata: %+v", ddb.SDKIdentifiers.CSharp)
	}

	stor, ok := byID["storage-s3-azureblob"]
	if !ok {
		t.Fatalf("storage-s3-azureblob manifest not loaded")
	}
	if stor.SDKIdentifiers.TypeScript.Stage2Maturity != "ga" {
		t.Fatalf("expected storage-s3-azureblob TypeScript stage2Maturity=ga, got %q", stor.SDKIdentifiers.TypeScript.Stage2Maturity)
	}
	if stor.SDKIdentifiers.Java.Stage2Maturity != "ga" {
		t.Fatalf("expected storage-s3-azureblob Java stage2Maturity=ga, got %q", stor.SDKIdentifiers.Java.Stage2Maturity)
	}
	if stor.SDKIdentifiers.CSharp.Stage2Maturity != "ga" {
		t.Fatalf("expected storage-s3-azureblob C# stage2Maturity=ga, got %q", stor.SDKIdentifiers.CSharp.Stage2Maturity)
	}
	if stor.SDKIdentifiers.Go.Stage2Maturity != "ga" {
		t.Fatalf("expected storage-s3-azureblob Go stage2Maturity=ga, got %q", stor.SDKIdentifiers.Go.Stage2Maturity)
	}
	if len(stor.SDKIdentifiers.TypeScript.Stage2MissingOperations) != 0 ||
		len(stor.SDKIdentifiers.Java.Stage2MissingOperations) != 0 ||
		len(stor.SDKIdentifiers.CSharp.Stage2MissingOperations) != 0 ||
		len(stor.SDKIdentifiers.Go.Stage2MissingOperations) != 0 {
		t.Fatalf("expected empty Stage2MissingOperations for GA storage-s3-azureblob languages")
	}

	sk, ok := byID["secrets-kms-serverless"]
	if !ok {
		t.Fatalf("secrets-kms-serverless manifest not loaded")
	}
	for _, lang := range []string{"python", "typescript", "java", "csharp", "go"} {
		entry, found := sk.SDKIdentifiers.ByLanguage(lang)
		if !found {
			t.Fatalf("secrets-kms-serverless missing language %q", lang)
		}
		if entry.Stage2Maturity != "ga" {
			t.Fatalf("expected secrets-kms-serverless %s stage2Maturity=ga, got %q", lang, entry.Stage2Maturity)
		}
		if strings.Contains(entry.Stage2WrapperPackage, "(preview)") {
			t.Fatalf("unexpected (preview) in secrets-kms-serverless %s stage2WrapperPackage: %q", lang, entry.Stage2WrapperPackage)
		}
		if len(entry.Stage2MissingOperations) != 0 {
			t.Fatalf("expected empty secrets-kms-serverless %s stage2MissingOperations, got %v", lang, entry.Stage2MissingOperations)
		}
		if len(entry.Stage2ImplementedOperations) < 20 {
			t.Fatalf("expected >= 20 secrets-kms-serverless %s stage2ImplementedOperations, got %d", lang, len(entry.Stage2ImplementedOperations))
		}
	}
}
