package manifests_test

import (
	"bytes"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/manifests"
	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/manifests/embedded"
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
