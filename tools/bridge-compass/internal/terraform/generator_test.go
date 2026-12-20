package terraform_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/terraform"
)

func TestGenerateAndTerraformFmt(t *testing.T) {
	outDir := t.TempDir()
	res := &scanner.ScanResult{
		Bridges: []scanner.BridgeSummary{
			{BridgeID: "aws-dynamodb", BridgeSlug: "aws-dynamodb"},
			{BridgeID: "aws-sqs-sns", BridgeSlug: "aws-sqs-sns"},
			{BridgeID: "native-gcp", BridgeSlug: "firestore-mongodb"},
		},
	}

	written, err := terraform.Generate(res, terraform.Options{OutDir: outDir})
	if err != nil {
		t.Fatalf("Generate failed: %v", err)
	}
	if len(written) != 4 {
		t.Fatalf("expected 4 tf files, got %d", len(written))
	}

	mainTF, err := os.ReadFile(filepath.Join(outDir, "main.tf"))
	if err != nil {
		t.Fatalf("read main.tf: %v", err)
	}
	outTF, err := os.ReadFile(filepath.Join(outDir, "outputs.tf"))
	if err != nil {
		t.Fatalf("read outputs.tf: %v", err)
	}
	if !strings.Contains(string(mainTF), "aws-dynamodb") || !strings.Contains(string(mainTF), "aws-sqs-sns") {
		t.Fatalf("main.tf missing expected modules:\n%s", mainTF)
	}
	if strings.Contains(string(mainTF), "firestore-mongodb") {
		t.Fatalf("native-gcp bridge should not generate a sidecar module")
	}
	if !strings.Contains(string(outTF), "app_env_vars") {
		t.Fatalf("outputs.tf missing app_env_vars:\n%s", outTF)
	}

	if tfBin, err := exec.LookPath("terraform"); err == nil {
		cmd := exec.Command(tfBin, "fmt", "-check", "-recursive", "-diff", outDir)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("terraform fmt check failed: %v\n%s", err, out)
		}
	}
}

func TestGenerateModuleRefParameterization(t *testing.T) {
	res := &scanner.ScanResult{
		Bridges: []scanner.BridgeSummary{
			{BridgeID: "aws-dynamodb", BridgeSlug: "aws-dynamodb"},
		},
	}

	customDir := t.TempDir()
	if _, err := terraform.Generate(res, terraform.Options{OutDir: customDir, ModuleRef: "v0.6.0"}); err != nil {
		t.Fatalf("Generate with custom ModuleRef failed: %v", err)
	}
	mainTF, err := os.ReadFile(filepath.Join(customDir, "main.tf"))
	if err != nil {
		t.Fatalf("read main.tf: %v", err)
	}
	want := `source = "github.com/mdhedley/cloud-migration-bridges//terraform/modules/aws-dynamodb?ref=v0.6.0"`
	if !strings.Contains(string(mainTF), want) {
		t.Fatalf("main.tf missing custom module ref %q:\n%s", want, mainTF)
	}

	if _, err := terraform.Generate(res, terraform.Options{OutDir: t.TempDir(), ModuleRef: "v0.6.0\ninjected"}); err == nil {
		t.Fatalf("expected error for invalid ModuleRef with newline")
	}
}
