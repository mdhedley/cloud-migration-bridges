package main

import (
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/mdhedley/gcp-migration-bridges/tools/sdkgen/internal/gen"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sdkgen", flag.ContinueOnError)
	fs.SetOutput(stderr)

	manifestsDir := fs.String("manifests-dir", "../../manifests", "Directory containing *.manifest.json files")
	sdksDir := fs.String("sdks-dir", "../../sdks", "Root sdks directory")
	matrixOut := fs.String("matrix-out", "", "Optional output path for TIER_B_CONFORMANCE_MATRIX.md (default <sdks-dir>/TIER_B_CONFORMANCE_MATRIX.md)")
	check := fs.Bool("check", false, "Verify generated files match disk byte-for-byte without writing")

	if err := fs.Parse(args); err != nil {
		return 2
	}

	res, err := gen.Run(gen.Options{
		ManifestsDir: *manifestsDir,
		SDKsDir:      *sdksDir,
		MatrixOut:    *matrixOut,
		CheckOnly:    *check,
	})
	if err != nil {
		for _, p := range res.DriftedPaths {
			fmt.Fprintf(stderr, "DRIFT: %s\n", p)
		}
		fmt.Fprintf(stderr, "error: %v\n", err)
		return 1
	}

	if *check {
		fmt.Fprintf(stdout, "OK: all %d generated Tier-B SDK artifacts match manifests byte-for-byte.\n", res.ArtifactCount)
		return 0
	}

	fmt.Fprintf(stdout, "Generated %d Tier-B SDK artifacts (%d updated).\n", res.ArtifactCount, len(res.WrittenPaths))
	return 0
}
