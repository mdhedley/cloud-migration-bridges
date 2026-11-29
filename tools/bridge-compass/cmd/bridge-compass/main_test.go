package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCLIScanInitAndEvolution(t *testing.T) {
	appDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(appDir, "orders.py"), []byte(
		"import boto3\nddb = boto3.client(\"dynamodb\")\nddb.put_item(TableName=\"Orders\", Item={})\n",
	), 0o644)

	// Flags before AND after positional path
	for _, args := range [][]string{
		{"scan", appDir, "--format", "json"},
		{"scan", "--format", "json", appDir},
	} {
		var out, errBuf bytes.Buffer
		code := run(args, &out, &errBuf)
		if code != 0 {
			t.Fatalf("args %v failed (%d): %s", args, code, errBuf.String())
		}
		var doc map[string]any
		if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
			t.Fatalf("invalid JSON: %v", err)
		}
		if !strings.Contains(out.String(), "aws-dynamodb") {
			t.Fatalf("missing aws-dynamodb in %s", out.String())
		}
	}

	// init-terraform with --output alias before path
	tfDir := filepath.Join(t.TempDir(), "tf")
	var out, errBuf bytes.Buffer
	if code := run([]string{"init-terraform", "--output", tfDir, appDir}, &out, &errBuf); code != 0 {
		t.Fatalf("init-terraform failed: %s", errBuf.String())
	}
	mainTF, err := os.ReadFile(filepath.Join(tfDir, "main.tf"))
	if err != nil || !strings.Contains(string(mainTF), "aws-dynamodb") {
		t.Fatalf("missing generated main.tf: %v", err)
	}

	// plan-evolution without --target-stage
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"plan-evolution", appDir}, &out, &errBuf); code != 0 {
		t.Fatalf("plan-evolution failed: %s", errBuf.String())
	}
	if !strings.Contains(out.String(), "orders.py") || !strings.Contains(out.String(), "resources_only") || strings.Contains(out.String(), "@gcp-bridges/") {
		t.Fatalf("unexpected plan-evolution output:\n%s", out.String())
	}

	// plan-evolution --to-category0
	out.Reset()
	errBuf.Reset()
	if code := run([]string{"plan-evolution", appDir, "--to-category0", "--format", "markdown"}, &out, &errBuf); code != 0 {
		t.Fatalf("plan-evolution --to-category0 failed: %s", errBuf.String())
	}
	if !strings.Contains(out.String(), "Category 0 Native GCP Graduation Checklist") || !strings.Contains(out.String(), "resources_only") {
		t.Fatalf("unexpected plan-evolution --to-category0 output:\n%s", out.String())
	}
}

func TestCLIErrorsExitNonZeroWithoutPanic(t *testing.T) {
	var out, errBuf bytes.Buffer
	code := run([]string{"scan", "/tmp/definitely-missing-bridge-compass-dir", "--format", "json"}, &out, &errBuf)
	if code == 0 || !strings.Contains(strings.ToLower(errBuf.String()), "does not exist") {
		t.Fatalf("expected clean missing-path error, got code=%d stderr=%q", code, errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	code = run([]string{"scan", t.TempDir(), "--format", "bogus"}, &out, &errBuf)
	if code == 0 || !strings.Contains(strings.ToLower(errBuf.String()), "unsupported format") {
		t.Fatalf("expected clean format error, got code=%d stderr=%q", code, errBuf.String())
	}

	appDir := t.TempDir()
	_ = os.WriteFile(filepath.Join(appDir, "app.py"), []byte("import boto3\nddb = boto3.client('dynamodb')\n"), 0o644)

	out.Reset()
	errBuf.Reset()
	code = run([]string{"init-terraform", appDir, "--out-dir", filepath.Join(t.TempDir(), "tf"), "--topology", "bogus"}, &out, &errBuf)
	if code != 2 || !strings.Contains(strings.ToLower(errBuf.String()), "invalid topology") {
		t.Fatalf("expected exit 2 on invalid topology, got code=%d stderr=%q", code, errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	code = run([]string{"plan-evolution", appDir, "--target-stage", "9"}, &out, &errBuf)
	if code != 2 || !strings.Contains(strings.ToLower(errBuf.String()), "invalid target-stage") {
		t.Fatalf("expected exit 2 on invalid target-stage, got code=%d stderr=%q", code, errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	code = run([]string{"plan-evolution", appDir, "--format", "html"}, &out, &errBuf)
	if code != 2 || !strings.Contains(strings.ToLower(errBuf.String()), "unsupported format") {
		t.Fatalf("expected exit 2 on unsupported plan-evolution format, got code=%d stderr=%q", code, errBuf.String())
	}

	tfOut := filepath.Join(t.TempDir(), "tf-valid")
	out.Reset()
	errBuf.Reset()
	code = run([]string{"init-terraform", appDir, "--out-dir", tfOut, "--topology", "cloud_run_internal"}, &out, &errBuf)
	if code != 0 {
		t.Fatalf("expected exit 0 on valid topology, got code=%d stderr=%q", code, errBuf.String())
	}
	varsTF, err := os.ReadFile(filepath.Join(tfOut, "variables.tf"))
	if err != nil || !strings.Contains(string(varsTF), `"cloud_run_internal"`) {
		t.Fatalf("expected cloud_run_internal in variables.tf: %v\n%s", err, varsTF)
	}
}
