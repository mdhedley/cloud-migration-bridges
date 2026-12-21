package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/doctor"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/evolution"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/manifests"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/replay"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/report"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/terraform"
)

// Version is the semantic release version of bridge-compass (overridable via -ldflags -X main.Version=...).
var Version = "0.5.1"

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
	case "-h", "--help", "-help", "help":
		printUsage(stdout)
		return 0
	case "-v", "--version", "-version", "version":
		if subcmd == "version" {
			for _, a := range rest {
				if a == "-h" || a == "--help" || a == "-help" {
					fmt.Fprintf(stdout, "Usage:\n  %s\n", usageVersion)
					return 0
				}
			}
		}
		fmt.Fprintf(stdout, "bridge-compass v%s\n", strings.TrimPrefix(Version, "v"))
		return 0
	case "scan":
		return runScan(rest, stdout, stderr)
	case "replay":
		return runReplay(rest, stdout, stderr)
	case "doctor":
		return runDoctor(rest, stdout, stderr)
	case "init-terraform":
		return runInitTerraform(rest, stdout, stderr)
	case "plan-evolution":
		return runPlanEvolution(rest, stdout, stderr)
	default:
		fmt.Fprintf(stderr, "error: unknown command %q (expected scan, replay, doctor, init-terraform, plan-evolution, or version)\n", subcmd)
		return 2
	}
}

const (
	usageVersion       = "bridge-compass version"
	usageScan          = "bridge-compass scan <path> [--runtime-profile <file>] [--format json|markdown|html] [--output <file>] [--manifests-dir <dir>]"
	usageReplay        = "bridge-compass replay --capture <file> [--target <url>] [--filter-errors] [--export-repro <out.json>] [--concurrency N] [--max-p99-regression-ms M] [--report-out <md>]"
	usageDoctor        = "bridge-compass doctor [--bridge <slug>] --bridge-url <url> --config <file> [--format json|markdown] [--strict] [--manifests-dir <dir>] [--output <file>]"
	usageInitTerraform = "bridge-compass init-terraform <path> --out-dir <dir> [--topology sidecar_spec|cloud_run_internal|resources_only] [--module-ref <ref>] [--manifests-dir <dir>]"
	usagePlanEvolution = "bridge-compass plan-evolution <path> [--target-stage 1|2|3|all] [--to-category0] [--metrics-url <url> | --metrics-snapshot <file>] [--format markdown|json] [--output <file>] [--manifests-dir <dir>]"
)

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage:")
	fmt.Fprintln(w, "  "+usageVersion)
	fmt.Fprintln(w, "  "+usageScan)
	fmt.Fprintln(w, "  "+usageReplay)
	fmt.Fprintln(w, "  "+usageDoctor)
	fmt.Fprintln(w, "  "+usageInitTerraform)
	fmt.Fprintln(w, "  "+usagePlanEvolution)
}

func handleParseError(fs *flag.FlagSet, usageLine string, err error, stdout, stderr io.Writer) int {
	if errors.Is(err, flag.ErrHelp) {
		fmt.Fprintf(stdout, "Usage:\n  %s\n\nFlags:\n", usageLine)
		fs.SetOutput(stdout)
		fs.PrintDefaults()
		return 0
	}
	fmt.Fprintf(stderr, "error: invalid flags: %v\n", err)
	return 2
}

// splitFlagsAndPositionals separates flags (whether before or after positional args)
// from positional arguments so both `scan <path> --format json` and `scan --format json <path>` work.
// Boolean flags MUST NOT be listed in valueFlags.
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
		"--format":          true,
		"-format":           true,
		"--output":          true,
		"-output":           true,
		"-o":                true,
		"--manifests-dir":   true,
		"-manifests-dir":    true,
		"--runtime-profile": true,
		"-runtime-profile":  true,
	}
	flagArgs, posArgs := splitFlagsAndPositionals(args, valueFlags)

	fs := flag.NewFlagSet("scan", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	format := fs.String("format", "markdown", "Output format (json, markdown, html)")
	output := fs.String("output", "", "Output file path")
	outputShort := fs.String("o", "", "Output file path")
	manifestsDir := fs.String("manifests-dir", "", "Manifests directory override")
	runtimeProfile := fs.String("runtime-profile", "", "Optional bridge.observe.summary.v1 NDJSON runtime profile")

	if err := fs.Parse(flagArgs); err != nil {
		return handleParseError(fs, usageScan, err, stdout, stderr)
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

	loaded, err := manifests.LoadWithMetadata(*manifestsDir, targetPath)
	if err != nil {
		fmt.Fprintf(stderr, "error: load manifests: %v\n", err)
		return 1
	}

	res, err := scanner.ScanWithOptions(targetPath, loaded.Manifests, scanner.ScanOptions{
		RuntimeProfilePath: *runtimeProfile,
	})
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}
	res.ManifestSource = loaded.Source
	res.ManifestSHA256 = loaded.SHA256

	rendered, err := report.Render(res, *format)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 2
	}

	return writeOutput(rendered, outPath, stdout, stderr)
}

func runReplay(args []string, stdout, stderr io.Writer) int {
	// NOTE: --filter-errors / -filter-errors is a boolean flag and MUST NOT be listed in valueFlags.
	valueFlags := map[string]bool{
		"--capture":               true,
		"-capture":                true,
		"--target":                true,
		"-target":                 true,
		"--export-repro":          true,
		"-export-repro":           true,
		"--concurrency":           true,
		"-concurrency":            true,
		"--max-p99-regression-ms": true,
		"-max-p99-regression-ms":  true,
		"--report-out":            true,
		"-report-out":             true,
		"--output":                true,
		"-output":                 true,
		"-o":                      true,
	}
	flagArgs, posArgs := splitFlagsAndPositionals(args, valueFlags)

	fs := flag.NewFlagSet("replay", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	capturePath := fs.String("capture", "", "Path to bridge.capture.v1 NDJSON or bridge.repro.v1 JSON file")
	targetURL := fs.String("target", "", "Target bridge base URL (e.g. http://127.0.0.1:8081)")
	filterErrors := fs.Bool("filter-errors", false, "Filter capture records to HTTP >= 400 or non-empty semanticGuard")
	exportRepro := fs.String("export-repro", "", "Write a bridge.repro.v1 JSON reproducer bundle to <file>")
	concurrency := fs.Int("concurrency", 4, "Number of concurrent replay workers")
	maxP99 := fs.Float64("max-p99-regression-ms", -1, "Maximum allowed p99 latency regression in ms")
	reportOut := fs.String("report-out", "", "Markdown report output file path")
	output := fs.String("output", "", "Alias for --report-out")
	outputShort := fs.String("o", "", "Alias for --report-out")

	if err := fs.Parse(flagArgs); err != nil {
		return handleParseError(fs, usageReplay, err, stdout, stderr)
	}
	if len(posArgs) > 0 {
		fmt.Fprintf(stderr, "error: unexpected positional argument %q\n", posArgs[0])
		return 2
	}
	if strings.TrimSpace(*capturePath) == "" {
		fmt.Fprintln(stderr, "error: replay requires --capture <file>")
		return 2
	}
	if strings.TrimSpace(*targetURL) == "" && strings.TrimSpace(*exportRepro) == "" {
		fmt.Fprintln(stderr, "error: replay requires --target <url> or --export-repro <file>")
		return 2
	}
	if *concurrency <= 0 {
		fmt.Fprintf(stderr, "error: --concurrency must be > 0, got %d\n", *concurrency)
		return 2
	}

	outPath := *reportOut
	if outPath == "" {
		outPath = *output
	}
	if outPath == "" {
		outPath = *outputShort
	}

	rep, err := replay.Run(context.Background(), replay.Options{
		CapturePath:        *capturePath,
		TargetURL:          *targetURL,
		FilterErrors:       *filterErrors,
		ExportReproPath:    *exportRepro,
		Concurrency:        *concurrency,
		MaxP99RegressionMS: *maxP99,
	})
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}

	if strings.TrimSpace(*targetURL) == "" {
		if outPath != "" {
			if code := writeOutput(replay.RenderMarkdown(rep), outPath, stdout, stderr); code != 0 {
				return code
			}
		} else {
			fmt.Fprintf(stdout, "exported %d reproducer record(s) to %s\n", rep.TotalRecords, *exportRepro)
		}
		return 0
	}

	rendered := replay.RenderMarkdown(rep)
	if code := writeOutput(rendered, outPath, stdout, stderr); code != 0 {
		return code
	}
	if !rep.Passed {
		return 1
	}
	return 0
}

func runDoctor(args []string, stdout, stderr io.Writer) int {
	// NOTE: --strict / -strict is a boolean flag and MUST NOT be listed in valueFlags.
	valueFlags := map[string]bool{
		"--bridge":        true,
		"-bridge":         true,
		"--bridge-url":    true,
		"-bridge-url":     true,
		"--config":        true,
		"-config":         true,
		"--format":        true,
		"-format":         true,
		"--manifests-dir": true,
		"-manifests-dir":  true,
		"--output":        true,
		"-output":         true,
		"-o":              true,
	}
	flagArgs, posArgs := splitFlagsAndPositionals(args, valueFlags)

	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	bridge := fs.String("bridge", "", "Bridge slug (e.g. aws-dynamodb)")
	bridgeURL := fs.String("bridge-url", "", "Sidecar base URL (e.g. http://127.0.0.1:8081)")
	configPath := fs.String("config", "", "Path to stage2_sdk_config.json")
	format := fs.String("format", "markdown", "Output format (json or markdown)")
	strict := fs.Bool("strict", false, "Treat WARN advisories as FAIL (exit code 1)")
	manifestsDir := fs.String("manifests-dir", "", "Manifests directory override")
	output := fs.String("output", "", "Output file path")
	outputShort := fs.String("o", "", "Output file path")

	if err := fs.Parse(flagArgs); err != nil {
		return handleParseError(fs, usageDoctor, err, stdout, stderr)
	}
	if len(posArgs) > 0 {
		fmt.Fprintf(stderr, "error: unexpected positional argument %q\n", posArgs[0])
		return 2
	}
	if strings.TrimSpace(*bridgeURL) == "" {
		fmt.Fprintln(stderr, "error: doctor requires --bridge-url <url>")
		return 2
	}
	if strings.TrimSpace(*configPath) == "" {
		fmt.Fprintln(stderr, "error: doctor requires --config <file>")
		return 2
	}

	switch strings.ToLower(strings.TrimSpace(*format)) {
	case "json", "markdown", "md":
	default:
		fmt.Fprintf(stderr, "error: unsupported format %q (expected json or markdown)\n", *format)
		return 2
	}

	outPath := *output
	if outPath == "" {
		outPath = *outputShort
	}

	rep, err := doctor.Run(context.Background(), doctor.Options{
		BridgeSlug:   *bridge,
		BridgeURL:    *bridgeURL,
		ConfigPath:   *configPath,
		ManifestsDir: *manifestsDir,
		Strict:       *strict,
	})
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}

	rendered, err := doctor.Render(rep, *format)
	if err != nil {
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 2
	}
	if code := writeOutput(rendered, outPath, stdout, stderr); code != 0 {
		return code
	}
	return rep.ExitCode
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
		"--module-ref":    true,
		"-module-ref":     true,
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
	moduleRef := fs.String("module-ref", "", "Git ref pinned on generated Terraform module sources (defaults to bridge-compass version tag)")
	manifestsDir := fs.String("manifests-dir", "", "Manifests directory override")

	if err := fs.Parse(flagArgs); err != nil {
		return handleParseError(fs, usageInitTerraform, err, stdout, stderr)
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

	ref := strings.TrimSpace(*moduleRef)
	if ref == "" {
		if v := strings.TrimSpace(Version); v != "" {
			ref = "v" + strings.TrimPrefix(v, "v")
		}
	}

	written, err := terraform.Generate(res, terraform.Options{OutDir: outDir, Topology: *topology, ModuleRef: ref})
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
		"--target-stage":     true,
		"-target-stage":      true,
		"--format":           true,
		"-format":            true,
		"--output":           true,
		"-output":            true,
		"-o":                 true,
		"--manifests-dir":    true,
		"-manifests-dir":     true,
		"--metrics-url":      true,
		"-metrics-url":       true,
		"--metrics-snapshot": true,
		"-metrics-snapshot":  true,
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
	metricsURL := fs.String("metrics-url", "", "Prometheus /metrics URL for graduation burn-down scoring")
	metricsSnapshot := fs.String("metrics-snapshot", "", "Prometheus metrics exposition snapshot file")

	if err := fs.Parse(flagArgs); err != nil {
		return handleParseError(fs, usagePlanEvolution, err, stdout, stderr)
	}
	targetPath := ""
	if len(posArgs) > 0 {
		targetPath = posArgs[0]
	} else if strings.TrimSpace(*metricsURL) != "" || strings.TrimSpace(*metricsSnapshot) != "" {
		targetPath = "."
	} else {
		fmt.Fprintln(stderr, "error: plan-evolution requires a target <path>")
		return 2
	}
	if strings.TrimSpace(*metricsURL) != "" && strings.TrimSpace(*metricsSnapshot) != "" {
		fmt.Fprintln(stderr, "error: specify at most one of --metrics-url or --metrics-snapshot")
		return 2
	}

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

	samples, metricsSrc, err := evolution.LoadGraduationMetrics(context.Background(), *metricsURL, *metricsSnapshot)
	if err != nil {
		fmt.Fprintf(stderr, "error: load graduation metrics: %v\n", err)
		return 1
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
		TargetStage:       *targetStage,
		ToCategory0:       *toCategory0,
		MetricsSource:     metricsSrc,
		GraduationSamples: samples,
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
		if _, err := stdout.Write(data); err != nil {
			fmt.Fprintf(stderr, "error: write stdout: %v\n", err)
			return 1
		}
		return 0
	}
	if err := os.WriteFile(outPath, data, 0o644); err != nil {
		fmt.Fprintf(stderr, "error: write output %q: %v\n", outPath, err)
		return 1
	}
	return 0
}
