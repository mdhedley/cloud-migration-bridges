package gen

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

// GeneratedArtifact represents one deterministic output file produced by sdkgen.
type GeneratedArtifact struct {
	Path    string
	Content []byte
}

// Options configures Run.
type Options struct {
	ManifestsDir string
	SDKsDir      string
	MatrixOut    string
	CheckOnly    bool
}

// RunResult summarizes a generation or check pass.
type RunResult struct {
	ArtifactCount int
	DriftedPaths  []string
	WrittenPaths  []string
}

// BuildArtifacts renders all Tier-B Stage 2 SDK files and conformance matrix into memory.
func BuildArtifacts(manifestsDir, sdksDir, matrixOut string) ([]GeneratedArtifact, error) {
	manifestsByID, err := LoadManifests(manifestsDir)
	if err != nil {
		return nil, err
	}
	resolved, err := ResolveTierBBridges(manifestsByID)
	if err != nil {
		return nil, err
	}

	if matrixOut == "" {
		matrixOut = filepath.Join(sdksDir, "TIER_B_CONFORMANCE_MATRIX.md")
	}

	var artifacts []GeneratedArtifact
	for _, rb := range resolved {
		pyEnvPath := filepath.Join(sdksDir, "python", "packages", rb.Spec.Slug, "src", "gcp_migration_bridges", filepath.FromSlash(rb.Spec.PyModPath), "generated_envelope.py")
		pyTestPath := filepath.Join(sdksDir, "python", "packages", rb.Spec.Slug, "tests", fmt.Sprintf("test_generated_envelope_%s.py", rb.Spec.PyUnderscore))
		artifacts = append(artifacts,
			GeneratedArtifact{Path: pyEnvPath, Content: renderPythonEnvelope(rb)},
			GeneratedArtifact{Path: pyTestPath, Content: renderPythonTest(rb)},
		)

		tsEnvPath := filepath.Join(sdksDir, "typescript", "packages", rb.Spec.Slug, "src", "generatedEnvelope.ts")
		tsTestPath := filepath.Join(sdksDir, "typescript", "packages", rb.Spec.Slug, "tests", "generatedEnvelope.test.ts")
		artifacts = append(artifacts,
			GeneratedArtifact{Path: tsEnvPath, Content: renderTypeScriptEnvelope(rb)},
			GeneratedArtifact{Path: tsTestPath, Content: renderTypeScriptTest(rb)},
		)

		javaEnvPath := filepath.Join(sdksDir, "java", rb.Spec.Slug, "src", "main", "java", filepath.FromSlash(rb.Spec.JavaPkgPath), "GeneratedStage2Envelope.java")
		javaTestPath := filepath.Join(sdksDir, "java", rb.Spec.Slug, "src", "test", "java", filepath.FromSlash(rb.Spec.JavaPkgPath), "GeneratedStage2EnvelopeTest.java")
		artifacts = append(artifacts,
			GeneratedArtifact{Path: javaEnvPath, Content: renderJavaEnvelope(rb)},
			GeneratedArtifact{Path: javaTestPath, Content: renderJavaTest(rb)},
		)

		dotnetEnvPath := filepath.Join(sdksDir, "dotnet", "src", rb.Spec.DotNetProj, "GeneratedStage2Envelope.cs")
		dotnetTestPath := filepath.Join(sdksDir, "dotnet", "tests", rb.Spec.DotNetProj+".Tests", "GeneratedStage2EnvelopeTests.cs")
		artifacts = append(artifacts,
			GeneratedArtifact{Path: dotnetEnvPath, Content: renderDotNetEnvelope(rb)},
			GeneratedArtifact{Path: dotnetTestPath, Content: renderDotNetTest(rb)},
		)

		goSrc, err := renderGoEnvelope(rb)
		if err != nil {
			return nil, err
		}
		goTest, err := renderGoTest(rb)
		if err != nil {
			return nil, err
		}
		goEnvPath := filepath.Join(sdksDir, "go", rb.Spec.GoDir, "generated_envelope.go")
		goTestPath := filepath.Join(sdksDir, "go", rb.Spec.GoDir, "generated_envelope_test.go")
		artifacts = append(artifacts,
			GeneratedArtifact{Path: goEnvPath, Content: goSrc},
			GeneratedArtifact{Path: goTestPath, Content: goTest},
		)
	}

	artifacts = append(artifacts, GeneratedArtifact{
		Path:    matrixOut,
		Content: renderMatrix(resolved),
	})

	sort.Slice(artifacts, func(i, j int) bool {
		return artifacts[i].Path < artifacts[j].Path
	})

	return artifacts, nil
}

// Run executes generation or drift checking based on opts.CheckOnly.
func Run(opts Options) (RunResult, error) {
	artifacts, err := BuildArtifacts(opts.ManifestsDir, opts.SDKsDir, opts.MatrixOut)
	if err != nil {
		return RunResult{}, err
	}

	res := RunResult{ArtifactCount: len(artifacts)}

	if opts.CheckOnly {
		for _, a := range artifacts {
			existing, err := os.ReadFile(a.Path)
			if err != nil || !bytes.Equal(existing, a.Content) {
				res.DriftedPaths = append(res.DriftedPaths, a.Path)
			}
		}
		if len(res.DriftedPaths) > 0 {
			return res, fmt.Errorf("sdkgen --check detected %d drifted/missing files", len(res.DriftedPaths))
		}
		return res, nil
	}

	for _, a := range artifacts {
		if err := os.MkdirAll(filepath.Dir(a.Path), 0o755); err != nil {
			return res, fmt.Errorf("mkdir %s: %w", filepath.Dir(a.Path), err)
		}
		existing, err := os.ReadFile(a.Path)
		if err == nil && bytes.Equal(existing, a.Content) {
			continue
		}
		if err := os.WriteFile(a.Path, a.Content, 0o644); err != nil {
			return res, fmt.Errorf("write %s: %w", a.Path, err)
		}
		res.WrittenPaths = append(res.WrittenPaths, a.Path)
	}

	return res, nil
}
