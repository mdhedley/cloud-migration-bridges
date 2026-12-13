package core_test

import (
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

const (
	coreModulePath      = "github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
	querycoreModulePath = "github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore"
)

// realModuleVersionRe matches either a non-zero SemVer release tag (e.g. v0.6.0, v1.2.3-rc.1)
// or a canonical Go pseudo-version (e.g. v0.0.0-20261213021702-0af6c435a633).
// It explicitly rejects the untagged placeholder "v0.0.0".
var (
	pseudoVersionRe = regexp.MustCompile(`^v\d+\.\d+\.\d+-(?:0\.)?\d{14}-[0-9a-f]{12}$`)
	semverTagRe     = regexp.MustCompile(`^v(\d+)\.(\d+)\.(\d+)(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?$`)
)

func isResolvableModuleVersion(version string) bool {
	if version == "" || version == "v0.0.0" {
		return false
	}
	if pseudoVersionRe.MatchString(version) {
		return true
	}
	m := semverTagRe.FindStringSubmatch(version)
	if len(m) != 4 {
		return false
	}
	// Reject v0.0.0 with arbitrary metadata/prerelease unless it is a valid pseudo-version above.
	return !(m[1] == "0" && m[2] == "0" && m[3] == "0")
}

func findGoSDKRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	// file is <repo>/sdks/go/core/module_publish_test.go
	goSDKRoot := filepath.Dir(filepath.Dir(file))
	if _, err := os.Stat(filepath.Join(goSDKRoot, "go.work")); err != nil {
		t.Fatalf("expected sdks/go/go.work at %s: %v", goSDKRoot, err)
	}
	return goSDKRoot
}

func parseGoMod(t *testing.T, path string) (requires map[string]string, replaceLines []string) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	requires = make(map[string]string)
	inRequireBlock := false
	inReplaceBlock := false

	for _, rawLine := range strings.Split(string(raw), "\n") {
		// Strip trailing // comments.
		line := rawLine
		if idx := strings.Index(line, "//"); idx >= 0 {
			line = line[:idx]
		}
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		if inRequireBlock {
			if line == ")" {
				inRequireBlock = false
				continue
			}
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				requires[fields[0]] = fields[1]
			}
			continue
		}
		if inReplaceBlock {
			if line == ")" {
				inReplaceBlock = false
				continue
			}
			replaceLines = append(replaceLines, line)
			continue
		}

		switch {
		case strings.HasPrefix(line, "require (") || line == "require(":
			inRequireBlock = true
		case strings.HasPrefix(line, "require "):
			fields := strings.Fields(strings.TrimPrefix(line, "require "))
			if len(fields) >= 2 {
				requires[fields[0]] = fields[1]
			}
		case strings.HasPrefix(line, "replace (") || line == "replace(":
			inReplaceBlock = true
		case strings.HasPrefix(line, "replace "):
			replaceLines = append(replaceLines, line)
		case strings.Contains(line, "=>"):
			replaceLines = append(replaceLines, line)
		}
	}
	return requires, replaceLines
}

func TestStage2GoModulesAreExternallyResolvable(t *testing.T) {
	goSDKRoot := findGoSDKRoot(t)

	modules := []struct {
		dir               string
		requiresCore      bool
		requiresQuerycore bool
	}{
		{dir: "core", requiresCore: false, requiresQuerycore: false},
		{dir: "awsdynamodb", requiresCore: true, requiresQuerycore: true},
		{dir: "awssqssns", requiresCore: true, requiresQuerycore: true},
		{dir: "azcosmos", requiresCore: true, requiresQuerycore: true},
		{dir: "azservicebus", requiresCore: true, requiresQuerycore: true},
		{dir: "azblob", requiresCore: true, requiresQuerycore: false},
		{dir: "s3adv", requiresCore: true, requiresQuerycore: false},
		{dir: "secretskms", requiresCore: true, requiresQuerycore: false},
	}

	for _, tc := range modules {
		t.Run(tc.dir, func(t *testing.T) {
			modDir := filepath.Join(goSDKRoot, tc.dir)
			goModPath := filepath.Join(modDir, "go.mod")
			requires, replaces := parseGoMod(t, goModPath)

			if len(replaces) > 0 {
				t.Errorf("%s contains replace directive(s) that break external `go get`: %v", goModPath, replaces)
			}

			var sumContent string
			if tc.requiresCore || tc.requiresQuerycore {
				rawSum, err := os.ReadFile(filepath.Join(modDir, "go.sum"))
				if err != nil {
					t.Fatalf("read %s/go.sum: %v", modDir, err)
				}
				sumContent = string(rawSum)
			}

			checkSibling := func(modPath string, expected bool) {
				ver, present := requires[modPath]
				if !expected {
					if present {
						t.Errorf("%s unexpectedly requires %s %s", goModPath, modPath, ver)
					}
					return
				}
				if !present {
					t.Errorf("%s missing required sibling module %s", goModPath, modPath)
					return
				}
				if !isResolvableModuleVersion(ver) {
					t.Errorf("%s requires %s at non-resolvable version %q (must be a real SemVer tag or Go pseudo-version, not v0.0.0)", goModPath, modPath, ver)
					return
				}
				wantZipEntry := modPath + " " + ver + " h1:"
				wantModEntry := modPath + " " + ver + "/go.mod h1:"
				if !strings.Contains(sumContent, wantZipEntry) {
					t.Errorf("%s/go.sum missing module hash for %s %s", modDir, modPath, ver)
				}
				if !strings.Contains(sumContent, wantModEntry) {
					t.Errorf("%s/go.sum missing go.mod hash for %s %s", modDir, modPath, ver)
				}
			}

			checkSibling(coreModulePath, tc.requiresCore)
			checkSibling(querycoreModulePath, tc.requiresQuerycore)
		})
	}

	// Ensure sdks/go/go.work wires all sibling modules locally for monorepo development.
	rawWork, err := os.ReadFile(filepath.Join(goSDKRoot, "go.work"))
	if err != nil {
		t.Fatalf("read sdks/go/go.work: %v", err)
	}
	workContent := string(rawWork)
	for _, entry := range []string{
		"../../bridges/pkg/querycore",
		"./core",
		"./awsdynamodb",
		"./awssqssns",
		"./azblob",
		"./azcosmos",
		"./azservicebus",
		"./s3adv",
		"./secretskms",
	} {
		if !strings.Contains(workContent, entry) {
			t.Errorf("sdks/go/go.work missing workspace module %q", entry)
		}
	}
}
