package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/workflows/asl"
)

// Version is the semantic release version of bridge-asl-transpiler (overridable via -ldflags "-X main.Version=...").
var Version = "0.5.0"

type cliArgs struct {
	inputPath       string
	outputPath      string
	strict          bool
	targetURLPrefix string
	help            bool
	version         bool
}

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	return runWithIO(args, os.Stdout, os.Stderr)
}

func runWithIO(args []string, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}

	parsed, err := parseCLIArgs(args)
	if err != nil {
		fmt.Fprintf(stderr, "bridge-asl-transpiler error: %v\n", err)
		return 1
	}
	if parsed.version {
		ver := strings.TrimPrefix(strings.TrimSpace(Version), "v")
		if ver == "" {
			ver = "0.0.0-dev"
		}
		fmt.Fprintf(stdout, "bridge-asl-transpiler v%s\n", ver)
		return 0
	}
	if parsed.help {
		printUsage(stdout)
		return 0
	}
	if parsed.inputPath == "" {
		fmt.Fprintf(stderr, "bridge-asl-transpiler error: missing input ASL JSON file path\n")
		return 1
	}

	raw, err := os.ReadFile(parsed.inputPath)
	if err != nil {
		fmt.Fprintf(stderr, "bridge-asl-transpiler error: reading %q: %v\n", parsed.inputPath, err)
		return 1
	}

	res, err := asl.Compile(raw, asl.CompileOptions{
		Strict:          parsed.strict,
		TargetURLPrefix: parsed.targetURLPrefix,
	})
	if err != nil {
		fmt.Fprintf(stderr, "%v\n", err)
		return 1
	}

	for _, w := range res.Warnings {
		fmt.Fprintf(stderr, "warning [%s] state %q: %s\n", w.Code, w.State, w.Message)
	}

	if parsed.outputPath != "" {
		if dir := filepath.Dir(parsed.outputPath); dir != "" && dir != "." {
			if mkErr := os.MkdirAll(dir, 0o755); mkErr != nil {
				fmt.Fprintf(stderr, "bridge-asl-transpiler error: creating output directory: %v\n", mkErr)
				return 1
			}
		}
		if writeErr := os.WriteFile(parsed.outputPath, []byte(res.YAML), 0o644); writeErr != nil {
			fmt.Fprintf(stderr, "bridge-asl-transpiler error: writing %q: %v\n", parsed.outputPath, writeErr)
			return 1
		}
		return 0
	}

	_, _ = io.WriteString(stdout, res.YAML)
	return 0
}

func parseCLIArgs(args []string) (cliArgs, error) {
	var out cliArgs
	rest := args
	if len(rest) > 0 && rest[0] == "transpile" {
		rest = rest[1:]
	}

	for i := 0; i < len(rest); i++ {
		arg := rest[i]
		switch {
		case arg == "-h" || arg == "--help" || arg == "-help" || arg == "--help=true" || arg == "-help=true":
			out.help = true
			return out, nil
		case arg == "-v" || arg == "--version" || arg == "-version" || arg == "--version=true" || arg == "-version=true":
			out.version = true
			return out, nil
		case arg == "--":
			for _, pos := range rest[i+1:] {
				if out.inputPath == "" {
					out.inputPath = pos
				} else if out.outputPath == "" {
					out.outputPath = pos
				} else {
					return out, fmt.Errorf("unexpected positional argument %q", pos)
				}
			}
			return out, nil
		case arg == "--strict":
			out.strict = true
		case arg == "-i" || arg == "--input":
			if i+1 >= len(rest) {
				return out, fmt.Errorf("flag %s requires a value", arg)
			}
			i++
			out.inputPath = rest[i]
		case strings.HasPrefix(arg, "--input="):
			out.inputPath = strings.TrimPrefix(arg, "--input=")
		case arg == "-o" || arg == "--output":
			if i+1 >= len(rest) {
				return out, fmt.Errorf("flag %s requires a value", arg)
			}
			i++
			out.outputPath = rest[i]
		case strings.HasPrefix(arg, "--output="):
			out.outputPath = strings.TrimPrefix(arg, "--output=")
		case arg == "--target-url-prefix":
			if i+1 >= len(rest) {
				return out, fmt.Errorf("flag %s requires a value", arg)
			}
			i++
			out.targetURLPrefix = rest[i]
		case strings.HasPrefix(arg, "--target-url-prefix="):
			out.targetURLPrefix = strings.TrimPrefix(arg, "--target-url-prefix=")
		case strings.HasPrefix(arg, "-"):
			return out, fmt.Errorf("unsupported flag %q", arg)
		default:
			if out.inputPath == "" {
				out.inputPath = arg
			} else if out.outputPath == "" {
				out.outputPath = arg
			} else {
				return out, fmt.Errorf("unexpected positional argument %q", arg)
			}
		}
	}
	return out, nil
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `Usage:
  bridge-asl-transpiler <input.asl.json> [-o <output.workflows.yaml>] [--strict] [--target-url-prefix <url>]
  bridge-asl-transpiler transpile --input <input.asl.json> [--output <output.workflows.yaml>] [--strict] [--target-url-prefix <url>]
  bridge-asl-transpiler [--help | -h] [--version | -v]`)
}
