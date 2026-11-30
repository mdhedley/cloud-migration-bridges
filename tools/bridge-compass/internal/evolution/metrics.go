package evolution

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	ComplexityTrivial1To1          = "trivial_1to1"
	ComplexityModerateQueryOrBatch = "moderate_query_or_batch"
	ComplexityStatefulOrComplex    = "stateful_or_complex"
)

// GraduationOpSample represents one parsed Prometheus series from
// gcp_bridge_graduation_ops_total{bridge,source_op,complexity_class}.
type GraduationOpSample struct {
	Bridge          string  `json:"bridge"`
	SourceOp        string  `json:"sourceOp"`
	ComplexityClass string  `json:"complexityClass"`
	Count           float64 `json:"count"`
}

// ServiceGraduationScore summarizes Stage 3 cutover readiness and effort for a service/bridge.
type ServiceGraduationScore struct {
	Rank              int     `json:"rank"`
	Bridge            string  `json:"bridge"`
	TrivialOps        int     `json:"trivialOps"`
	ModerateOps       int     `json:"moderateOps"`
	ComplexOps        int     `json:"complexOps"`
	EffortScore       int     `json:"effortScore"`
	TotalTraffic      float64 `json:"totalTraffic"`
	TrafficPerEffort  float64 `json:"trafficPerEffort"`
	RecommendedAction string  `json:"recommendedAction"`
	Stage3Topology    string  `json:"stage3Topology"`
}

// LoadGraduationMetrics fetches and parses gcp_bridge_graduation_ops_total samples
// from either a snapshot file or a Prometheus /metrics URL.
func LoadGraduationMetrics(ctx context.Context, metricsURL, metricsSnapshot string) ([]GraduationOpSample, string, error) {
	u := strings.TrimSpace(metricsURL)
	snap := strings.TrimSpace(metricsSnapshot)
	if u != "" && snap != "" {
		return nil, "", fmt.Errorf("specify at most one of --metrics-url or --metrics-snapshot")
	}
	if snap != "" {
		raw, err := os.ReadFile(snap)
		if err != nil {
			return nil, "", fmt.Errorf("read metrics snapshot %q: %w", snap, err)
		}
		samples, err := ParseGraduationPrometheus(string(raw))
		if err != nil {
			return nil, "", err
		}
		return samples, snap, nil
	}
	if u != "" {
		parsed, err := url.Parse(u)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
			return nil, "", fmt.Errorf("invalid --metrics-url %q (expected http:// or https:// URL)", u)
		}
		client := &http.Client{Timeout: 5 * time.Second}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return nil, "", err
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, "", fmt.Errorf("fetch metrics from %q: %w", u, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return nil, "", fmt.Errorf("GET %q returned HTTP %d", u, resp.StatusCode)
		}
		raw, err := io.ReadAll(io.LimitReader(resp.Body, 8*1024*1024))
		if err != nil {
			return nil, "", fmt.Errorf("read metrics body from %q: %w", u, err)
		}
		samples, err := ParseGraduationPrometheus(string(raw))
		if err != nil {
			return nil, "", err
		}
		return samples, u, nil
	}
	return nil, "", nil
}

// ParseGraduationPrometheus parses Prometheus exposition text for
// gcp_bridge_graduation_ops_total{bridge="...",source_op="...",complexity_class="..."}.
func ParseGraduationPrometheus(text string) ([]GraduationOpSample, error) {
	sc := bufio.NewScanner(strings.NewReader(text))
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)

	var samples []GraduationOpSample
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !strings.HasPrefix(line, "gcp_bridge_graduation_ops_total") {
			continue
		}
		rest := strings.TrimPrefix(line, "gcp_bridge_graduation_ops_total")
		rest = strings.TrimSpace(rest)
		if !strings.HasPrefix(rest, "{") {
			continue
		}
		labelsEnd, err := findMatchingBrace(rest)
		if err != nil {
			return nil, fmt.Errorf("metrics line %d: %w", lineNo, err)
		}
		labelStr := rest[1:labelsEnd]
		labels, err := parsePromLabels(labelStr)
		if err != nil {
			return nil, fmt.Errorf("metrics line %d: %w", lineNo, err)
		}

		valPart := strings.TrimSpace(rest[labelsEnd+1:])
		fields := strings.Fields(valPart)
		if len(fields) == 0 {
			return nil, fmt.Errorf("metrics line %d: missing metric value", lineNo)
		}
		val, err := strconv.ParseFloat(fields[0], 64)
		if err != nil || math.IsNaN(val) || math.IsInf(val, 0) || val < 0 {
			return nil, fmt.Errorf("metrics line %d: invalid metric value %q", lineNo, fields[0])
		}

		samples = append(samples, GraduationOpSample{
			Bridge:          labels["bridge"],
			SourceOp:        labels["source_op"],
			ComplexityClass: labels["complexity_class"],
			Count:           val,
		})
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	return samples, nil
}

// ComputeGraduationRankings computes EffortScore = 1*N_trivial + 3*N_moderate + 8*N_complex
// per bridge and ranks services by lowest EffortScore and highest traffic per effort point.
func ComputeGraduationRankings(samples []GraduationOpSample) []ServiceGraduationScore {
	if len(samples) == 0 {
		return nil
	}
	type opKey struct {
		op    string
		class string
	}
	type bridgeBucket struct {
		ops          map[opKey]float64
		totalTraffic float64
	}
	byBridge := make(map[string]*bridgeBucket)

	for _, s := range samples {
		bridge := strings.TrimSpace(s.Bridge)
		if bridge == "" {
			bridge = "unknown"
		}
		b, ok := byBridge[bridge]
		if !ok {
			b = &bridgeBucket{ops: make(map[opKey]float64)}
			byBridge[bridge] = b
		}
		if s.Count <= 0 || strings.EqualFold(strings.TrimSpace(s.SourceOp), "healthz") {
			continue
		}
		cls := normalizeComplexityClass(s.ComplexityClass)
		k := opKey{op: strings.TrimSpace(s.SourceOp), class: cls}
		b.ops[k] += s.Count
		b.totalTraffic += s.Count
	}

	out := make([]ServiceGraduationScore, 0, len(byBridge))
	for bridge, b := range byBridge {
		var trivial, moderate, complex int
		for k, count := range b.ops {
			if count <= 0 {
				continue
			}
			switch k.class {
			case ComplexityTrivial1To1:
				trivial++
			case ComplexityModerateQueryOrBatch:
				moderate++
			case ComplexityStatefulOrComplex:
				complex++
			}
		}
		effort := 1*trivial + 3*moderate + 8*complex
		denom := effort
		if denom == 0 {
			denom = 1
		}
		tpe := math.Round((b.totalTraffic/float64(denom))*1000.0) / 1000.0
		action := "Immediate Stage 3 (resources_only) cutover candidate"
		if effort >= 10 {
			action = "Retire trivial/moderate paths first or keep Stage 2 wrapper during phased Stage 3 cutover"
		} else if effort >= 4 {
			action = "High-value Stage 3 (resources_only) cutover candidate"
		}
		out = append(out, ServiceGraduationScore{
			Bridge:            bridge,
			TrivialOps:        trivial,
			ModerateOps:       moderate,
			ComplexOps:        complex,
			EffortScore:       effort,
			TotalTraffic:      math.Round(b.totalTraffic*1000.0) / 1000.0,
			TrafficPerEffort:  tpe,
			RecommendedAction: action,
			Stage3Topology:    "resources_only",
		})
	}

	// Rank by lowest EffortScore, then highest TrafficPerEffort (QPS/traffic per effort point),
	// then highest TotalTraffic, then bridge name.
	sort.Slice(out, func(i, j int) bool {
		if out[i].EffortScore != out[j].EffortScore {
			return out[i].EffortScore < out[j].EffortScore
		}
		if out[i].TrafficPerEffort != out[j].TrafficPerEffort {
			return out[i].TrafficPerEffort > out[j].TrafficPerEffort
		}
		if out[i].TotalTraffic != out[j].TotalTraffic {
			return out[i].TotalTraffic > out[j].TotalTraffic
		}
		return out[i].Bridge < out[j].Bridge
	})
	for i := range out {
		out[i].Rank = i + 1
	}
	return out
}

func normalizeComplexityClass(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case ComplexityStatefulOrComplex:
		return ComplexityStatefulOrComplex
	case ComplexityModerateQueryOrBatch:
		return ComplexityModerateQueryOrBatch
	default:
		return ComplexityTrivial1To1
	}
}

func findMatchingBrace(s string) (int, error) {
	inQuotes := false
	escaped := false
	for i := 1; i < len(s); i++ {
		ch := s[i]
		if escaped {
			escaped = false
			continue
		}
		if ch == '\\' && inQuotes {
			escaped = true
			continue
		}
		if ch == '"' {
			inQuotes = !inQuotes
			continue
		}
		if ch == '}' && !inQuotes {
			return i, nil
		}
	}
	return -1, fmt.Errorf("unterminated label brace")
}

func parsePromLabels(s string) (map[string]string, error) {
	out := make(map[string]string)
	i := 0
	n := len(s)
	for i < n {
		for i < n && (s[i] == ' ' || s[i] == '\t' || s[i] == ',') {
			i++
		}
		if i >= n {
			break
		}
		kStart := i
		for i < n && s[i] != '=' {
			i++
		}
		if i >= n {
			return nil, fmt.Errorf("malformed label %q", s[kStart:])
		}
		key := strings.TrimSpace(s[kStart:i])
		i++ // skip '='
		for i < n && (s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i >= n || s[i] != '"' {
			return nil, fmt.Errorf("expected quoted value for label %q", key)
		}
		i++ // skip opening '"'
		var val strings.Builder
		closed := false
		for i < n {
			ch := s[i]
			if ch == '\\' && i+1 < n {
				i++
				switch s[i] {
				case 'n':
					val.WriteByte('\n')
				case '\\':
					val.WriteByte('\\')
				case '"':
					val.WriteByte('"')
				default:
					val.WriteByte(s[i])
				}
				i++
				continue
			}
			if ch == '"' {
				closed = true
				i++
				break
			}
			val.WriteByte(ch)
			i++
		}
		if !closed {
			return nil, fmt.Errorf("unterminated string for label %q", key)
		}
		out[key] = val.String()
	}
	return out, nil
}
