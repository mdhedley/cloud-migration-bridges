package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/evolution"
	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/manifests"
	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/report"
	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/scanner"
	"github.com/mdhedley/gcp-migration-bridges/tools/bridge-compass/internal/terraform"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}

	subcmd := args[0]
	rest := args[1:]

	switch subcmd {
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	case "scan":
		return runScan(rest, stdout, stderr)
	case "init-terraform":
		return runInitTerraform(rest, stdout, stderr)
	case "plan-evolution":
		return runPlanEvolution(rest, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "error: unknown command %q (expected scan, init-terraform, or plan-evolution)\n", subcmd)
		return 2
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage:")
	fmt.Fprintln(w, "  bridge-compass scan <path> [--format json|markdown|html] [--output <file>] [--manifests-dir <dir>]")
	fmt.Fprintln(w, "  bridge-compass init-terraform <path> --out-dir <dir> [--topology sidecar_spec|cloud_run_internal|resources_only] [--manifests-dir <dir>]")
	fmt.Fprintln(w, "  bridge-compass plan-evolution <path> [--target-stage 1|2|3|all] [--to-category0] [--format markdown|json] [--output <file>] [--manifests-dir <dir>]")
}

// splitFlagsAndPositionals separates flags (whether before or after positional args)
// from positional arguments so both `scan <path> --format json` and `scan --format json <path>` work.
func splitFlagsAndPositionals(args []string, valueFlags map[string]bool) ([]string, []string) {
	var flagsOut, posOut []string
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			posOut = append(posOut, args[i+1:]...)
			break
		}
		if strings.HasPrefix(a, "-") && a != "-" {
			flagsOut = append(flagsOut, a)
			if !strings.Contains(a, "=") && valueFlags[a] && i+1 < len(args) {
				flagsOut = append(flagsOut, args[i+1])
				i++
			}
			continue
		}
		posOut = append(posOut, a)
	}
	return flagsOut, posOut
}

func runScan(args []string, stdout, stderr io.Writer) int {
	valueFlags := map[string]bool{
		"--format":        true,
		"-format":         true,
		"--output":        true,
		"-output":         true,
		"-o":              true,
		"--manifests-dir": true,
		"-manifests-dir":  true,
	}
	flagArgs, posArgs := splitFlagsAndPositionals(args, valueFlags)

	fs := flag.NewFlagSet("scan", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	format := fs.String("format", "markdown", "Output format (json, markdown, html)")
	output := fs.String("output", "", "Output file path")
	outputShort := fs.String("o", "", "Output file path")
	manifestsDir := fs.String("manifests-dir", "", "Manifests directory override")

	if err := fs.Parse(flagArgs); err != nil {
		fmt.Fprintf(stderr, "error: invalid flags: %v\n", err)
		return 2
	}
	if len(posArgs) == 0 {
		fmt.Fprintln(stderr, "error: scan requires a target <path>")
		return 2
	}
	targetPath := posArgs[0]

	outPath := *output
	if outPath == "" {
		outPath = *outputShort
	}

	switch strings.ToLower(strings.TrimSpace(*format)) {
	case "json", "markdown", "md", "html":
	default:
		fmt.Fprintf(stderr, "error: unsupported format %q (expected json, markdown, or html)\n", *format)
		return 2
	}

	ms, err := manifests.Load(*manifestsDir, targetPath)
	if err != nil {
		fmt.Fprintf(stderr, "error: load manifests: %v\n", err)
		return 1
	}

	res, err := scanner.Scan(targetPath, ms)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}

	rendered, err := report.Render(res, *format)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 2
	}

	return writeOutput(rendered, outPath, stdout, stderr)
}

func runInitTerraform(args []string, stdout, stderr io.Writer) int {
	valueFlags := map[string]bool{
		"--out-dir":       true,
		"-out-dir":        true,
		"--output":        true,
		"-output":         true,
		"-o":              true,
		"--topology":      true,
		"-topology":       true,
		"--manifests-dir": true,
		"-manifests-dir":  true,
	}
	flagArgs, posArgs := splitFlagsAndPositionals(args, valueFlags)

	fs := flag.NewFlagSet("init-terraform", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	var outDir string
	fs.StringVar(&outDir, "out-dir", "", "Output directory for generated Terraform files")
	var outputAlias string
	fs.StringVar(&outputAlias, "output", "", "Alias for --out-dir")
	var outputShort string
	fs.StringVar(&outputShort, "o", "", "Alias for --out-dir")
	topology := fs.String("topology", "sidecar_spec", "Default deployment topology")
	manifestsDir := fs.String("manifests-dir", "", "Manifests directory override")

	if err := fs.Parse(flagArgs); err != nil {
		fmt.Fprintf(stderr, "error: invalid flags: %v\n", err)
		return 2
	}
	if len(posArgs) == 0 {
		fmt.Fprintln(stderr, "error: init-terraform requires a target <path>")
		return 2
	}
	targetPath := posArgs[0]
	if outDir == "" {
		outDir = outputAlias
	}
	if outDir == "" {
		outDir = outputShort
	}
	if outDir == "" {
		outDir = "./gcp-migration-tf"
	}

	switch strings.TrimSpace(*topology) {
	case "", "sidecar_spec", "cloud_run_internal", "resources_only":
	default:
		fmt.Fprintf(stderr, "error: invalid topology %q (expected sidecar_spec, cloud_run_internal, or resources_only)\n", *topology)
		return 2
	}

	ms, err := manifests.Load(*manifestsDir, targetPath)
	if err != nil {
		fmt.Fprintf(stderr, "error: load manifests: %v\n", err)
		return 1
	}
	res, err := scanner.Scan(targetPath, ms)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}

	written, err := terraform.Generate(res, terraform.Options{OutDir: outDir, Topology: *topology})
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	for _, p := range written {
		fmt.Fprintf(stdout, "generated %s\n", p)
	}
	return 0
}

func runPlanEvolution(args []string, stdout, stderr io.Writer) int {
	valueFlags := map[string]bool{
		"--target-stage":  true,
		"-target-stage":   true,
		"--format":        true,
		"-format":         true,
		"--output":        true,
		"-output":         true,
		"-o":              true,
		"--manifests-dir": true,
		"-manifests-dir":  true,
	}
	flagArgs, posArgs := splitFlagsAndPositionals(args, valueFlags)

	fs := flag.NewFlagSet("plan-evolution", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	targetStage := fs.String("target-stage", "all", "Target migration stage (1, 2, 3, or all)")
	toCategory0 := fs.Bool("to-category0", false, "Emit Category 0 Native GCP Graduation checklist")
	format := fs.String("format", "markdown", "Output format (markdown or json)")
	output := fs.String("output", "", "Output file path")
	outputShort := fs.String("o", "", "Output file path")
	manifestsDir := fs.String("manifests-dir", "", "Manifests directory override")

	if err := fs.Parse(flagArgs); err != nil {
		fmt.Fprintf(stderr, "error: invalid flags: %v\n", err)
		return 2
	}
	if len(posArgs) == 0 {
		fmt.Fprintln(stderr, "error: plan-evolution requires a target <path>")
		return 2
	}
	targetPath := posArgs[0]
	outPath := *output
	if outPath == "" {
		outPath = *outputShort
	}

	if err := evolution.ValidateTargetStage(*targetStage); err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 2
	}
	switch strings.ToLower(strings.TrimSpace(*format)) {
	case "json", "markdown", "md":
	default:
		fmt.Fprintf(stderr, "error: unsupported format %q (expected markdown or json)\n", *format)
		return 2
	}

	ms, err := manifests.Load(*manifestsDir, targetPath)
	if err != nil {
		fmt.Fprintf(stderr, "error: load manifests: %v\n", err)
		return 1
	}
	res, err := scanner.Scan(targetPath, ms)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}

	plan := evolution.BuildWithOptions(res, ms, evolution.Options{
		TargetStage: *targetStage,
		ToCategory0: *toCategory0,
	})
	rendered, err := evolution.Render(plan, *format)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 2
	}

	return writeOutput(rendered, outPath, stdout, stderr)
}

func writeOutput(data []byte, outPath string, stdout, stderr io.Writer) int {
	if outPath == "" {
		_, _ = stdout.Write(data)
		return 0
	}
	if err := os.WriteFile(outPath, data, 0o644); err != nil {
		fmt.Fprintf(stderr, "error: write output %q: %v\n", outPath, err)
		return 1
	}
	return 0
}
