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
