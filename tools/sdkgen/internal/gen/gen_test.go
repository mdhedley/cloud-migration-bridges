package gen_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mdhedley/gcp-migration-bridges/tools/sdkgen/internal/gen"
)

func repoPaths(t *testing.T) (string, string) {
	t.Helper()
	manifestsDir := filepath.Clean(filepath.Join("..", "..", "..", "..", "manifests"))
	if _, err := os.Stat(manifestsDir); err != nil {
		t.Fatalf("manifests dir not found at %s: %v", manifestsDir, err)
	}
	return manifestsDir, t.TempDir()
}

func TestBuildArtifactsDeterministicAndTierBOnly(t *testing.T) {
	manifestsDir, tmpSDKs := repoPaths(t)

	a1, err := gen.BuildArtifacts(manifestsDir, tmpSDKs, "")
	if err != nil {
		t.Fatalf("BuildArtifacts run 1: %v", err)
	}
	a2, err := gen.BuildArtifacts(manifestsDir, tmpSDKs, "")
	if err != nil {
		t.Fatalf("BuildArtifacts run 2: %v", err)
	}

	// 8 Tier-B bridges * 5 languages * 2 files (envelope + test) + 1 TIER_B_CONFORMANCE_MATRIX.md = 81
	if len(a1) != 81 {
		t.Fatalf("expected 81 generated artifacts, got %d", len(a1))
	}
	if len(a1) != len(a2) {
		t.Fatalf("artifact counts differ: %d vs %d", len(a1), len(a2))
	}

	tierADisallowed := []string{
		"aws-dynamodb",
		"azure-cosmos-nosql",
		"aws-sqs-sns",
		"azure-servicebus-queues",
		"azure-blob-storage",
		"aws-s3-advanced",
		"secrets-config-kms",
		"/core/",
		"GcpMigrationBridges.Core",
	}

	for i := range a1 {
		if a1[i].Path != a2[i].Path {
			t.Fatalf("path mismatch at %d: %s vs %s", i, a1[i].Path, a2[i].Path)
		}
		if !bytes.Equal(a1[i].Content, a2[i].Content) {
			t.Fatalf("non-deterministic content for %s", a1[i].Path)
		}
		rel, _ := filepath.Rel(tmpSDKs, a1[i].Path)
		for _, bad := range tierADisallowed {
			if strings.Contains(rel, bad) {
				t.Fatalf("unexpected Tier-A/core artifact generated: %s", rel)
			}
		}
	}
}

func TestDualSlugManifestSplitting(t *testing.T) {
	manifestsDir, _ := repoPaths(t)
	ms, err := gen.LoadManifests(manifestsDir)
	if err != nil {
		t.Fatalf("LoadManifests: %v", err)
	}
	resolved, err := gen.ResolveTierBBridges(ms)
	if err != nil {
		t.Fatalf("ResolveTierBBridges: %v", err)
	}
	if len(resolved) != 8 {
		t.Fatalf("expected 8 Tier-B bridges, got %d", len(resolved))
	}

	bySlug := make(map[string]gen.ResolvedBridge, len(resolved))
	for _, rb := range resolved {
		bySlug[rb.Spec.Slug] = rb
	}

	eb := bySlug["aws-eventbridge"]
	kin := bySlug["aws-kinesis"]
	for _, op := range eb.Operations {
		if op.SubService != "EventBridge" {
			t.Fatalf("aws-eventbridge received non-EventBridge op: %+v", op)
		}
	}
	for _, op := range kin.Operations {
		if op.SubService != "Kinesis" {
			t.Fatalf("aws-kinesis received non-Kinesis op: %+v", op)
		}
	}

	eg := bySlug["azure-eventgrid"]
	eh := bySlug["azure-eventhubs"]
	for _, op := range eg.Operations {
		if op.SubService != "EventGrid" && op.SubService != "EventGridNamespaces" {
			t.Fatalf("azure-eventgrid received unexpected op: %+v", op)
		}
	}
	for _, op := range eh.Operations {
		if op.SubService != "EventHubs" {
			t.Fatalf("azure-eventhubs received unexpected op: %+v", op)
		}
	}

	sls := bySlug["serverless-runtime-shims"]
	for _, op := range sls.Operations {
		if op.SubService != "AWSLambdaShim" && op.SubService != "AzureFunctionsShim" {
			t.Fatalf("serverless-runtime-shims received Tier-A SecretsKMS op: %+v", op)
		}
	}
}

func TestCheckModeDetectsDriftAndMissingFiles(t *testing.T) {
	manifestsDir, tmpSDKs := repoPaths(t)

	writeRes, err := gen.Run(gen.Options{
		ManifestsDir: manifestsDir,
		SDKsDir:      tmpSDKs,
		CheckOnly:    false,
	})
	if err != nil {
		t.Fatalf("Run write: %v", err)
	}
	if writeRes.ArtifactCount != 81 || len(writeRes.WrittenPaths) != 81 {
		t.Fatalf("expected 81 written artifacts, got %+v", writeRes)
	}

	checkRes, err := gen.Run(gen.Options{
		ManifestsDir: manifestsDir,
		SDKsDir:      tmpSDKs,
		CheckOnly:    true,
	})
	if err != nil {
		t.Fatalf("Run --check clean failed: %v", err)
	}
	if len(checkRes.DriftedPaths) != 0 {
		t.Fatalf("expected 0 drifted paths, got %v", checkRes.DriftedPaths)
	}

	// Modify one file to simulate drift.
	matrixPath := filepath.Join(tmpSDKs, "TIER_B_CONFORMANCE_MATRIX.md")
	if err := os.WriteFile(matrixPath, []byte("drifted\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	driftRes, err := gen.Run(gen.Options{
		ManifestsDir: manifestsDir,
		SDKsDir:      tmpSDKs,
		CheckOnly:    true,
	})
	if err == nil || len(driftRes.DriftedPaths) != 1 || driftRes.DriftedPaths[0] != matrixPath {
		t.Fatalf("expected drift on %s, got err=%v paths=%v", matrixPath, err, driftRes.DriftedPaths)
	}

	// Remove a generated file to simulate missing output.
	pyFile := filepath.Join(tmpSDKs, "python", "packages", "aws-eventbridge", "src", "gcp_migration_bridges", "aws", "eventbridge", "generated_envelope.py")
	if err := os.Remove(pyFile); err != nil {
		t.Fatal(err)
	}
	missingRes, err := gen.Run(gen.Options{
		ManifestsDir: manifestsDir,
		SDKsDir:      tmpSDKs,
		CheckOnly:    true,
	})
	if err == nil || len(missingRes.DriftedPaths) != 2 {
		t.Fatalf("expected 2 drifted/missing paths, got err=%v paths=%v", err, missingRes.DriftedPaths)
	}
}

func TestCategory0TargetDualUnmarshal(t *testing.T) {
	var strTgt gen.Category0Target
	if err := json.Unmarshal([]byte(`"Firestore MongoDB Compatibility"`), &strTgt); err != nil {
		t.Fatalf("unmarshal string: %v", err)
	}
	if strTgt.TargetService != "Firestore MongoDB Compatibility" {
		t.Fatalf("unexpected TargetService: %+v", strTgt)
	}

	var objTgt gen.Category0Target
	if err := json.Unmarshal([]byte(`{"targetService":"Managed Kafka","minSdkVersion":"1.2.0","guidePath":"docs/playbooks/kafka.md"}`), &objTgt); err != nil {
		t.Fatalf("unmarshal object: %v", err)
	}
	if objTgt.TargetService != "Managed Kafka" || objTgt.MinSDKVersion != "1.2.0" || objTgt.GuidePath != "docs/playbooks/kafka.md" {
		t.Fatalf("unexpected object target: %+v", objTgt)
	}
}
