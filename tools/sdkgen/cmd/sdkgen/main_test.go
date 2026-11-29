package main

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIRunAndCheck(t *testing.T) {
	manifestsDir := filepath.Clean(filepath.Join("..", "..", "..", "..", "manifests"))
	tmpSDKs := t.TempDir()

	var out, errBuf bytes.Buffer
	code := run([]string{"--manifests-dir", manifestsDir, "--sdks-dir", tmpSDKs}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("run generate failed (%d): %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "Generated 81 Tier-B SDK artifacts") {
		t.Fatalf("unexpected stdout: %s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	code = run([]string{"--manifests-dir", manifestsDir, "--sdks-dir", tmpSDKs, "--check"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("run --check failed (%d): %s", code, errBuf.String())
	}
	if !strings.Contains(out.String(), "OK: all 81 generated Tier-B SDK artifacts match") {
		t.Fatalf("unexpected check stdout: %s", out.String())
	}
}
