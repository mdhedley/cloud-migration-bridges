package embedded

import "embed"

// FS embeds the synchronized snapshot of manifests/*.manifest.json so bridge-compass
// works deterministically even when executed from outside the repository tree.
//
//go:embed *.manifest.json
var FS embed.FS
