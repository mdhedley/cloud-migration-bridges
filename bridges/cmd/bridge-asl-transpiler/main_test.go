package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIModesAndNegativeInputs(t *testing.T) {
	tmp := t.TempDir()
	inPath := filepath.Join(tmp, "wf.asl.json")
	outPath := filepath.Join(tmp, "wf.workflows.yaml")
	if err := os.WriteFile(inPath, []byte(`{"StartAt":"Ok","States":{"Ok":{"Type":"Pass","End":true}}}`), 0o644); err != nil {
		t.Fatal(err)
	}

	// 1. Positional mode with -o
	if code := run([]string{inPath, "-o", outPath}); code != 0 {
		t.Fatalf("positional -o exit = %d, want 0", code)
	}
	raw1, err := os.ReadFile(outPath)
	if err != nil || !strings.Contains(string(raw1), "main:") {
		t.Fatalf("positional output invalid: err=%v body=%s", err, string(raw1))
	}

	// 2. Subcommand transpile --input --output
	outSub := filepath.Join(tmp, "sub.workflows.yaml")
	if code := run([]string{"transpile", "--input", inPath, "--output", outSub}); code != 0 {
		t.Fatalf("transpile subcommand exit = %d, want 0", code)
	}
	raw2, err := os.ReadFile(outSub)
	if err != nil || string(raw2) != string(raw1) {
		t.Fatalf("deterministic output mismatch: err=%v", err)
	}

	// 3. Invalid state & malformed JSON -> exit 1
	badState := filepath.Join(tmp, "bad_state.asl.json")
	_ = os.WriteFile(badState, []byte(`{"StartAt":"X","States":{"X":{"Type":"BogusUnsupportedState","End":true}}}`), 0o644)
	if code := run([]string{badState}); code == 0 {
		t.Fatalf("expected non-zero exit for bad state")
	}

	badJSON := filepath.Join(tmp, "bad.asl.json")
	_ = os.WriteFile(badJSON, []byte(`{not-valid-json`), 0o644)
	if code := run([]string{"transpile", "--input", badJSON}); code == 0 {
		t.Fatalf("expected non-zero exit for bad json")
	}
}

func TestCLIVersionAndHelp(t *testing.T) {
	for _, args := range [][]string{
		{"--version"},
		{"-v"},
		{"-version"},
		{"--version=true"},
		{"-version=true"},
		{"transpile", "--version"},
		{"transpile", "-v"},
	} {
		var out, errBuf bytes.Buffer
		code := runWithIO(args, &out, &errBuf)
		if code != 0 {
			t.Fatalf("runWithIO(%v) exit=%d stderr=%q", args, code, errBuf.String())
		}
		if errBuf.Len() != 0 {
			t.Fatalf("runWithIO(%v) unexpected stderr %q", args, errBuf.String())
		}
		if got, want := strings.TrimSpace(out.String()), "bridge-asl-transpiler v0.5.1"; got != want {
			t.Fatalf("runWithIO(%v) = %q, want %q", args, got, want)
		}
	}

	orig := Version
	defer func() { Version = orig }()
	for _, custom := range []string{"1.2.3", "v1.2.3"} {
		Version = custom
		var out, errBuf bytes.Buffer
		code := runWithIO([]string{"--version"}, &out, &errBuf)
		if code != 0 || errBuf.Len() != 0 {
			t.Fatalf("Version=%q failed: code=%d stderr=%q", custom, code, errBuf.String())
		}
		if got, want := strings.TrimSpace(out.String()), "bridge-asl-transpiler v1.2.3"; got != want {
			t.Fatalf("Version=%q: got %q, want %q", custom, got, want)
		}
	}

	for _, args := range [][]string{
		{"--help"},
		{"-h"},
		{"-help"},
		{"--help=true"},
		{"-help=true"},
		{"transpile", "--help"},
	} {
		var out, errBuf bytes.Buffer
		code := runWithIO(args, &out, &errBuf)
		if code != 0 || errBuf.Len() != 0 {
			t.Fatalf("help %v failed: code=%d stderr=%q", args, code, errBuf.String())
		}
		if !strings.Contains(out.String(), "Usage:") || !strings.Contains(out.String(), "--version") {
			t.Fatalf("help %v unexpected stdout:\n%s", args, out.String())
		}
	}

	// "--" end-of-options allows positional paths (including dash-prefixed names).
	tmp := t.TempDir()
	dashIn := filepath.Join(tmp, "-wf.asl.json")
	dashOut := filepath.Join(tmp, "-wf.workflows.yaml")
	if err := os.WriteFile(dashIn, []byte(`{"StartAt":"Ok","States":{"Ok":{"Type":"Pass","End":true}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	parsed, err := parseCLIArgs([]string{"--", "-wf.asl.json", "-wf.workflows.yaml"})
	if err != nil || parsed.inputPath != "-wf.asl.json" || parsed.outputPath != "-wf.workflows.yaml" {
		t.Fatalf("parseCLIArgs(--) = (%+v, %v)", parsed, err)
	}
	var ddOut, ddErr bytes.Buffer
	if code := runWithIO([]string{"--", dashIn, dashOut}, &ddOut, &ddErr); code != 0 {
		t.Fatalf("runWithIO(--) exit=%d stderr=%q", code, ddErr.String())
	}
	if raw, readErr := os.ReadFile(dashOut); readErr != nil || !strings.Contains(string(raw), "main:") {
		t.Fatalf("runWithIO(--) output invalid: err=%v body=%q", readErr, string(raw))
	}

	var out, errBuf bytes.Buffer
	code := runWithIO([]string{"--bogus"}, &out, &errBuf)
	if code != 1 || out.Len() != 0 || !strings.Contains(errBuf.String(), "unsupported flag") {
		t.Fatalf("invalid flag: code=%d out=%q err=%q", code, out.String(), errBuf.String())
	}
}
