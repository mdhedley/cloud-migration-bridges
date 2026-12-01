package report

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
)

// Render serializes ScanResult into json, markdown, or html.
func Render(res *scanner.ScanResult, format string) ([]byte, error) {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "json":
		return RenderJSON(res)
	case "markdown", "md", "":
		return RenderMarkdown(res), nil
	case "html":
		return RenderHTML(res)
	default:
		return nil, fmt.Errorf("unsupported format %q (expected json, markdown, or html)", format)
	}
}

// RenderJSON renders deterministic pretty-printed JSON.
func RenderJSON(res *scanner.ScanResult) ([]byte, error) {
	b, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(b, '\n'), nil
}
