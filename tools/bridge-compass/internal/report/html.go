package report

import (
	"bytes"
	"html/template"

	"github.com/mdhedley/cloud-migration-bridges/tools/bridge-compass/internal/scanner"
)

var htmlReportTmpl = template.Must(template.New("report").Parse(`<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>bridge-compass Readiness Report</title>
<style>
  body { font-family: system-ui, -apple-system, sans-serif; margin: 2rem; color: #111827; }
  table { border-collapse: collapse; width: 100%; margin: 1rem 0; }
  th, td { border: 1px solid #d1d5db; padding: 0.5rem 0.75rem; text-align: left; }
  th { background: #f3f4f6; }
  code { background: #f3f4f6; padding: 0.1rem 0.3rem; border-radius: 3px; }
</style>
</head>
<body>
<h1>bridge-compass Readiness Report</h1>
<p><strong>Target:</strong> <code>{{.TargetPath}}</code>{{if .ManifestSource}} | <strong>Manifests:</strong> <code>{{.ManifestSource}}</code> (<code>{{.ManifestSHA256}}</code>){{end}} | <strong>Files:</strong> {{len .ScannedFiles}} | <strong>Readiness Score:</strong> {{.Summary.ReadinessScoreString}}</p>
<h2>Summary</h2>
<table>
  <thead><tr><th>Verdict</th><th>Count</th></tr></thead>
  <tbody>
    <tr><td><code>PASS_NATIVE_GCP</code></td><td>{{.Summary.PassNativeGCP}}</td></tr>
    <tr><td><code>PASS_STAGE1</code></td><td>{{.Summary.PassStage1}}</td></tr>
    <tr><td><code>WARN_CONFIG_OR_SCALE</code></td><td>{{.Summary.WarnConfigOrScale}}</td></tr>
    <tr><td><code>BLOCKER_UNSUPPORTED</code></td><td>{{.Summary.BlockerUnsupported}}</td></tr>
    <tr><td><code>UNKNOWN_UNVERIFIED</code></td><td>{{.Summary.UnknownUnverified}}</td></tr>
  </tbody>
</table>
<h2>Detected Bridges</h2>
<table>
  <thead><tr><th>Bridge Slug</th><th>Manifest ID</th><th>Terraform Module</th><th>Findings</th></tr></thead>
  <tbody>
    {{range .Bridges}}
    <tr><td><code>{{.BridgeSlug}}</code></td><td><code>{{.BridgeID}}</code></td><td><code>{{.TerraformModule}}</code></td><td>{{.FindingsCount}}</td></tr>
    {{end}}
  </tbody>
</table>
<h2>Findings</h2>
<table>
  <thead><tr><th>File</th><th>Line</th><th>Source</th><th>Verdict</th><th>Bridge</th><th>Symbol</th><th>Recommendation</th></tr></thead>
  <tbody>
    {{range .Findings}}
    <tr><td><code>{{.File}}</code></td><td>{{.Line}}</td><td><code>{{if .Source}}{{.Source}}{{else}}static{{end}}</code></td><td><code>{{.Verdict}}</code></td><td><code>{{.BridgeSlug}}</code></td><td><code>{{.Symbol}}</code></td><td>{{.Recommendation}}</td></tr>
    {{end}}
  </tbody>
</table>
</body>
</html>
`))

// RenderHTML produces a self-contained HTML5 report using html/template.
func RenderHTML(res *scanner.ScanResult) ([]byte, error) {
	var buf bytes.Buffer
	if err := htmlReportTmpl.Execute(&buf, res); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}
