package main

import (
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
