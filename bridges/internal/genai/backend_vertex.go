package genai

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
	"golang.org/x/oauth2"
	"golang.org/x/oauth2/google"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/bridgeboot"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/audit"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/gcpclient"
)

const (
	maxUpstreamRespBytes = 16 << 20 // 16 MiB
	maxSSEScannerBytes   = 2 << 20  // 2 MiB
)

// VertexBackend implements Backend over HTTP/1.1 + HTTP/2 using stdlib net/http,
// per-request Layer 1 bearer tokens, optional ADC fallback, and Layer 2 audit headers.
type VertexBackend struct {
	cfg          Config
	httpClient   *http.Client
	streamClient *http.Client
	faultChecker *bridgeboot.FaultChecker

	adcMu     sync.Mutex
	adcSource oauth2.TokenSource
	adcTried  bool
}

// NewVertexBackend constructs a VertexBackend for Vertex AI and Model Armor.
func NewVertexBackend(cfg Config, faultChecker *bridgeboot.FaultChecker) *VertexBackend {
	tr := &http.Transport{
		MaxIdleConns:        64,
		MaxIdleConnsPerHost: 32,
		IdleConnTimeout:     90 * time.Second,
		ForceAttemptHTTP2:   true,
	}
	return &VertexBackend{
		cfg:          cfg,
		faultChecker: faultChecker,
		httpClient: &http.Client{
			Timeout:   60 * time.Second,
			Transport: tr,
		},
		streamClient: &http.Client{
			Transport: tr,
		},
	}
}

func (v *VertexBackend) ReadinessCheck(ctx context.Context) error {
	if !v.cfg.TargetingMockGCP || v.cfg.VertexEndpoint == "" {
		return nil
	}
	checkCtx, cancel := context.WithTimeout(ctx, 250*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(checkCtx, http.MethodGet, v.cfg.VertexEndpoint+"/healthz/ready", nil)
	if err != nil {
		return err
	}
	resp, err := v.httpClient.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("vertex/mockgcp readiness HTTP %d", resp.StatusCode)
	}
	return nil
}

func (v *VertexBackend) GenerateContent(ctx context.Context, req GenerateRequest) (*GenerateResponse, error) {
	if err := v.checkFault(ctx, "aiplatform"); err != nil {
		return nil, err
	}
	payload := buildGeminiRequestPayload(req)
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, validationErr("failed to encode Vertex generateContent request")
	}

	locs := v.locationCandidatesForResidency(req.Location, req.GeoResidency)
	var lastErr error
	for _, loc := range locs {
		modelPath := replaceLocationInResource(req.TargetModelPath, loc)
		targetURL := fmt.Sprintf("%s/v1/%s:generateContent", v.vertexBaseURL(loc), strings.TrimPrefix(modelPath, "/"))
		respBody, statusCode, retryAfter, reqErr := v.doJSONPost(ctx, v.httpClient, targetURL, "application/json", bodyBytes)
		if reqErr != nil {
			return nil, reqErr
		}
		if statusCode == http.StatusTooManyRequests {
			lastErr = upstreamErrorFromBody(statusCode, retryAfter, respBody)
			continue
		}
		if statusCode == http.StatusNotFound && lastErr != nil {
			continue
		}
		if statusCode < 200 || statusCode >= 300 {
			return nil, upstreamErrorFromBody(statusCode, retryAfter, respBody)
		}
		return parseGeminiGenerateResponse(respBody, modelPath)
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, upstreamErrorFromBody(http.StatusTooManyRequests, time.Second, nil)
}

func (v *VertexBackend) StreamGenerateContent(ctx context.Context, req GenerateRequest, emit func(StreamChunk) error) error {
	if err := v.checkFault(ctx, "aiplatform"); err != nil {
		return err
	}
	payload := buildGeminiRequestPayload(req)
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return validationErr("failed to encode Vertex streamGenerateContent request")
	}

	locs := v.locationCandidatesForResidency(req.Location, req.GeoResidency)
	var lastErr error
	for _, loc := range locs {
		modelPath := replaceLocationInResource(req.TargetModelPath, loc)
		targetURL := fmt.Sprintf("%s/v1/%s:streamGenerateContent?alt=sse", v.vertexBaseURL(loc), strings.TrimPrefix(modelPath, "/"))
		httpReq, err := v.newAuthenticatedRequest(ctx, http.MethodPost, targetURL, "application/json", bodyBytes)
		if err != nil {
			return err
		}
		httpReq.Header.Set("Accept", "text/event-stream")
		resp, err := v.streamClient.Do(httpReq)
		if err != nil {
			return mapTransportError(err)
		}

		if resp.StatusCode == http.StatusTooManyRequests {
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			lastErr = upstreamErrorFromBody(resp.StatusCode, parseRetryAfter(resp.Header.Get("Retry-After")), raw)
			continue
		}
		if resp.StatusCode == http.StatusNotFound && lastErr != nil {
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()
			return upstreamErrorFromBody(resp.StatusCode, parseRetryAfter(resp.Header.Get("Retry-After")), raw)
		}

		ct := strings.ToLower(resp.Header.Get("Content-Type"))
		if strings.Contains(ct, "application/json") && !strings.Contains(ct, "text/event-stream") {
			raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamRespBytes))
			_ = resp.Body.Close()
			if readErr != nil {
				return mapTransportError(readErr)
			}
			genResp, parseErr := parseGeminiGenerateResponse(raw, modelPath)
			if parseErr != nil {
				return parseErr
			}
			for _, part := range genResp.Parts {
				if part.Text != "" {
					if err := emit(StreamChunk{DeltaText: part.Text}); err != nil {
						return err
					}
				}
				if part.ToolCall != nil {
					if err := emit(StreamChunk{ToolCall: part.ToolCall}); err != nil {
						return err
					}
				}
			}
			u := genResp.Usage
			return emit(StreamChunk{FinishReason: genResp.FinishReason, Usage: &u, Done: true})
		}

		err = readGeminiSSEStream(resp.Body, emit)
		_ = resp.Body.Close()
		return err
	}
	if lastErr != nil {
		return lastErr
	}
	return upstreamErrorFromBody(http.StatusTooManyRequests, time.Second, nil)
}

func (v *VertexBackend) RawPredict(ctx context.Context, req RawPredictRequest) (*RawPredictResponse, error) {
	if err := v.checkFault(ctx, "aiplatform"); err != nil {
		return nil, err
	}
	ct := req.ContentType
	if ct == "" {
		ct = "application/json"
	}
	locs := v.locationCandidatesForResidency(req.Location, req.GeoResidency)
	var lastErr error
	for _, loc := range locs {
		modelPath := replaceLocationInResource(req.TargetModelPath, loc)
		targetURL := fmt.Sprintf("%s/v1/%s:rawPredict", v.vertexBaseURL(loc), strings.TrimPrefix(modelPath, "/"))
		respBody, statusCode, retryAfter, err := v.doJSONPost(ctx, v.httpClient, targetURL, ct, req.Body)
		if err != nil {
			return nil, err
		}
		if statusCode == http.StatusTooManyRequests {
			lastErr = upstreamErrorFromBody(statusCode, retryAfter, respBody)
			continue
		}
		if statusCode == http.StatusNotFound && lastErr != nil {
			continue
		}
		if statusCode < 200 || statusCode >= 300 {
			return nil, upstreamErrorFromBody(statusCode, retryAfter, respBody)
		}
		return &RawPredictResponse{
			StatusCode:  statusCode,
			ContentType: "application/json",
			Body:        respBody,
		}, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, upstreamErrorFromBody(http.StatusTooManyRequests, time.Second, nil)
}

func (v *VertexBackend) StreamRawPredict(ctx context.Context, req RawPredictRequest, emit func([]byte) error) error {
	if err := v.checkFault(ctx, "aiplatform"); err != nil {
		return err
	}
	ct := req.ContentType
	if ct == "" {
		ct = "application/json"
	}
	locs := v.locationCandidatesForResidency(req.Location, req.GeoResidency)
	var lastErr error
	for _, loc := range locs {
		modelPath := replaceLocationInResource(req.TargetModelPath, loc)
		targetURL := fmt.Sprintf("%s/v1/%s:streamRawPredict", v.vertexBaseURL(loc), strings.TrimPrefix(modelPath, "/"))
		retried, err := v.doStreamRawSSEPost(ctx, targetURL, ct, req.Body, &lastErr, emit)
		if retried {
			continue
		}
		return err
	}
	if lastErr != nil {
		return lastErr
	}
	return upstreamErrorFromBody(http.StatusTooManyRequests, time.Second, nil)
}

func (v *VertexBackend) OpenAIResponses(ctx context.Context, req OpenAIResponsesRequest) (*RawPredictResponse, error) {
	if err := v.checkFault(ctx, "aiplatform"); err != nil {
		return nil, err
	}
	ct := req.ContentType
	if ct == "" {
		ct = "application/json"
	}
	proj := strings.TrimSpace(req.ProjectID)
	if proj == "" {
		proj = v.cfg.effectiveProject()
	}
	primaryLoc := strings.TrimSpace(req.Location)
	if primaryLoc == "" {
		primaryLoc = "global"
	}
	locs := v.locationCandidatesForResidency(primaryLoc, req.GeoResidency)
	var lastErr error
	for _, loc := range locs {
		targetURL := fmt.Sprintf("%s/v1/projects/%s/locations/%s/publishers/openai/v1/responses", v.vertexBaseURL(loc), proj, loc)
		respBody, statusCode, retryAfter, err := v.doJSONPost(ctx, v.httpClient, targetURL, ct, req.Body)
		if err != nil {
			return nil, err
		}
		if statusCode == http.StatusTooManyRequests {
			lastErr = upstreamErrorFromBody(statusCode, retryAfter, respBody)
			continue
		}
		if statusCode == http.StatusNotFound && lastErr != nil {
			continue
		}
		if statusCode < 200 || statusCode >= 300 {
			return nil, upstreamErrorFromBody(statusCode, retryAfter, respBody)
		}
		return &RawPredictResponse{
			StatusCode:  statusCode,
			ContentType: "application/json",
			Body:        respBody,
		}, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, upstreamErrorFromBody(http.StatusTooManyRequests, time.Second, nil)
}

func (v *VertexBackend) StreamOpenAIResponses(ctx context.Context, req OpenAIResponsesRequest, emit func([]byte) error) error {
	if err := v.checkFault(ctx, "aiplatform"); err != nil {
		return err
	}
	ct := req.ContentType
	if ct == "" {
		ct = "application/json"
	}
	proj := strings.TrimSpace(req.ProjectID)
	if proj == "" {
		proj = v.cfg.effectiveProject()
	}
	primaryLoc := strings.TrimSpace(req.Location)
	if primaryLoc == "" {
		primaryLoc = "global"
	}
	locs := v.locationCandidatesForResidency(primaryLoc, req.GeoResidency)
	var lastErr error
	for _, loc := range locs {
		targetURL := fmt.Sprintf("%s/v1/projects/%s/locations/%s/publishers/openai/v1/responses", v.vertexBaseURL(loc), proj, loc)
		retried, err := v.doStreamRawSSEPost(ctx, targetURL, ct, req.Body, &lastErr, emit)
		if retried {
			continue
		}
		return err
	}
	if lastErr != nil {
		return lastErr
	}
	return upstreamErrorFromBody(http.StatusTooManyRequests, time.Second, nil)
}

func (v *VertexBackend) OpenAIMaaSChatCompletions(ctx context.Context, req OpenAIMaaSRequest) (*RawPredictResponse, error) {
	if err := v.checkFault(ctx, "aiplatform"); err != nil {
		return nil, err
	}
	ct := req.ContentType
	if ct == "" {
		ct = "application/json"
	}
	proj := strings.TrimSpace(req.ProjectID)
	if proj == "" {
		proj = v.cfg.effectiveProject()
	}
	primaryLoc := strings.TrimSpace(req.Location)
	if primaryLoc == "" {
		primaryLoc = "global"
	}
	locs := v.locationCandidatesForResidency(primaryLoc, req.GeoResidency)
	var lastErr error
	for _, loc := range locs {
		targetURL := fmt.Sprintf("%s/v1beta1/projects/%s/locations/%s/endpoints/openapi/chat/completions", v.vertexBaseURL(loc), proj, loc)
		respBody, statusCode, retryAfter, err := v.doJSONPost(ctx, v.httpClient, targetURL, ct, req.Body)
		if err != nil {
			return nil, err
		}
		if statusCode == http.StatusTooManyRequests {
			lastErr = upstreamErrorFromBody(statusCode, retryAfter, respBody)
			continue
		}
		if statusCode == http.StatusNotFound && lastErr != nil {
			continue
		}
		if statusCode < 200 || statusCode >= 300 {
			return nil, upstreamErrorFromBody(statusCode, retryAfter, respBody)
		}
		return &RawPredictResponse{
			StatusCode:  statusCode,
			ContentType: "application/json",
			Body:        respBody,
		}, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, upstreamErrorFromBody(http.StatusTooManyRequests, time.Second, nil)
}

func (v *VertexBackend) StreamOpenAIMaaSChatCompletions(ctx context.Context, req OpenAIMaaSRequest, emit func([]byte) error) error {
	if err := v.checkFault(ctx, "aiplatform"); err != nil {
		return err
	}
	ct := req.ContentType
	if ct == "" {
		ct = "application/json"
	}
	proj := strings.TrimSpace(req.ProjectID)
	if proj == "" {
		proj = v.cfg.effectiveProject()
	}
	primaryLoc := strings.TrimSpace(req.Location)
	if primaryLoc == "" {
		primaryLoc = "global"
	}
	locs := v.locationCandidatesForResidency(primaryLoc, req.GeoResidency)
	var lastErr error
	for _, loc := range locs {
		targetURL := fmt.Sprintf("%s/v1beta1/projects/%s/locations/%s/endpoints/openapi/chat/completions", v.vertexBaseURL(loc), proj, loc)
		retried, err := v.doStreamRawSSEPost(ctx, targetURL, ct, req.Body, &lastErr, emit)
		if retried {
			continue
		}
		return err
	}
	if lastErr != nil {
		return lastErr
	}
	return upstreamErrorFromBody(http.StatusTooManyRequests, time.Second, nil)
}

func (v *VertexBackend) doStreamRawSSEPost(
	ctx context.Context,
	targetURL, contentType string,
	body []byte,
	lastErr *error,
	emit func([]byte) error,
) (bool, error) {
	httpReq, err := v.newAuthenticatedRequest(ctx, http.MethodPost, targetURL, contentType, body)
	if err != nil {
		return false, err
	}
	httpReq.Header.Set("Accept", "text/event-stream")
	resp, err := v.streamClient.Do(httpReq)
	if err != nil {
		return false, mapTransportError(err)
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
		*lastErr = upstreamErrorFromBody(resp.StatusCode, parseRetryAfter(resp.Header.Get("Retry-After")), raw)
		return true, nil
	}
	if resp.StatusCode == http.StatusNotFound && *lastErr != nil {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
		return true, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
		return false, upstreamErrorFromBody(resp.StatusCode, parseRetryAfter(resp.Header.Get("Retry-After")), raw)
	}

	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if strings.Contains(ct, "application/json") && !strings.Contains(ct, "text/event-stream") {
		raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamRespBytes))
		_ = resp.Body.Close()
		if readErr != nil {
			return false, mapTransportError(readErr)
		}
		if trimmed := bytes.TrimSpace(raw); len(trimmed) > 0 {
			if err := emit(trimmed); err != nil {
				return false, err
			}
		}
		return false, nil
	}

	err = readSSEEvents(resp.Body, func(eventType string, data []byte) error {
		return emitRawSSEPayload(eventType, data, emit)
	})
	_ = resp.Body.Close()
	return false, err
}

// readSSEEvents parses a Server-Sent Events stream, buffering multi-line data
// blocks until the blank-line event delimiter (or EOF) and preserving event names.
func readSSEEvents(r io.Reader, onEvent func(eventType string, data []byte) error) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), maxSSEScannerBytes)

	var (
		eventType string
		dataLines []string
	)
	flush := func() error {
		if len(dataLines) == 0 {
			eventType = ""
			return nil
		}
		joined := strings.Join(dataLines, "\n")
		ev := eventType
		eventType = ""
		dataLines = dataLines[:0]
		return onEvent(ev, []byte(joined))
	}

	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if err := flush(); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(line, ":") {
			continue
		}
		if strings.HasPrefix(line, "event:") {
			eventType = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
			continue
		}
		if strings.HasPrefix(line, "data:") {
			val := strings.TrimPrefix(line, "data:")
			if strings.HasPrefix(val, " ") {
				val = val[1:]
			}
			dataLines = append(dataLines, val)
			continue
		}
		if strings.HasPrefix(line, "id:") || strings.HasPrefix(line, "retry:") {
			continue
		}
		// Fallback for raw NDJSON lines emitted without SSE data: prefix.
		trimmed := strings.TrimSpace(line)
		if trimmed != "" && len(dataLines) == 0 {
			if err := onEvent(eventType, []byte(trimmed)); err != nil {
				return err
			}
			eventType = ""
		}
	}
	if err := scanner.Err(); err != nil {
		return mapTransportError(err)
	}
	return flush()
}

func emitRawSSEPayload(eventType string, data []byte, emit func([]byte) error) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("[DONE]")) {
		return nil
	}
	if eventType != "" && trimmed[0] == '{' {
		var obj map[string]any
		if json.Unmarshal(trimmed, &obj) == nil && obj != nil {
			if _, hasType := obj["type"]; !hasType {
				obj["type"] = eventType
				if enriched, err := json.Marshal(obj); err == nil {
					return emit(enriched)
				}
			}
		}
	}
	return emit(trimmed)
}

func (v *VertexBackend) PredictEmbeddings(ctx context.Context, req EmbedRequest) (*EmbedResponse, error) {
	if err := v.checkFault(ctx, "aiplatform"); err != nil {
		return nil, err
	}
	instances := make([]map[string]any, 0, len(req.Inputs))
	for _, s := range req.Inputs {
		instances = append(instances, map[string]any{"content": s})
	}
	payload := map[string]any{
		"instances": instances,
	}
	if req.OutputDimensionality > 0 {
		payload["parameters"] = map[string]any{
			"outputDimensionality": req.OutputDimensionality,
		}
	}
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, validationErr("failed to encode Vertex predict request")
	}

	locs := v.locationCandidatesForResidency(req.Location, req.GeoResidency)
	var lastErr error
	for _, loc := range locs {
		modelPath := replaceLocationInResource(req.TargetModelPath, loc)
		targetURL := fmt.Sprintf("%s/v1/%s:predict", v.vertexBaseURL(loc), strings.TrimPrefix(modelPath, "/"))
		respBody, statusCode, retryAfter, reqErr := v.doJSONPost(ctx, v.httpClient, targetURL, "application/json", bodyBytes)
		if reqErr != nil {
			return nil, reqErr
		}
		if statusCode == http.StatusTooManyRequests {
			lastErr = upstreamErrorFromBody(statusCode, retryAfter, respBody)
			continue
		}
		if statusCode < 200 || statusCode >= 300 {
			return nil, upstreamErrorFromBody(statusCode, retryAfter, respBody)
		}

		var decoded struct {
			Predictions []struct {
				Embeddings struct {
					Values     []float64 `json:"values"`
					Statistics struct {
						TokenCount int `json:"token_count"`
					} `json:"statistics"`
				} `json:"embeddings"`
			} `json:"predictions"`
		}
		if err := json.Unmarshal(respBody, &decoded); err != nil {
			return nil, internalBackendErr("invalid embedding response from Vertex AI")
		}
		out := &EmbedResponse{
			Embeddings: make([][]float64, 0, len(decoded.Predictions)),
		}
		for _, p := range decoded.Predictions {
			out.Embeddings = append(out.Embeddings, p.Embeddings.Values)
			out.TotalTokens += p.Embeddings.Statistics.TokenCount
		}
		return out, nil
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, upstreamErrorFromBody(http.StatusTooManyRequests, time.Second, nil)
}

func (v *VertexBackend) SanitizeUserPrompt(ctx context.Context, req SanitizeRequest) (*SanitizeResult, error) {
	return v.sanitize(ctx, req, "sanitizeUserPrompt", map[string]any{
		"userPromptData": map[string]any{"text": req.Text},
	})
}

func (v *VertexBackend) SanitizeModelResponse(ctx context.Context, req SanitizeRequest) (*SanitizeResult, error) {
	return v.sanitize(ctx, req, "sanitizeModelResponse", map[string]any{
		"modelResponseData": map[string]any{"text": req.Text},
	})
}

func (v *VertexBackend) sanitize(ctx context.Context, req SanitizeRequest, action string, body any) (*SanitizeResult, error) {
	if err := v.checkFault(ctx, "modelarmor"); err != nil {
		return nil, err
	}
	bodyBytes, err := json.Marshal(body)
	if err != nil {
		return nil, validationErr("failed to encode Model Armor request")
	}
	targetURL := fmt.Sprintf("%s/v1/%s:%s", v.cfg.ModelArmorEndpoint, strings.TrimPrefix(req.TemplatePath, "/"), action)
	respBody, statusCode, retryAfter, reqErr := v.doJSONPost(ctx, v.httpClient, targetURL, "application/json", bodyBytes)
	if reqErr != nil {
		return nil, reqErr
	}
	if statusCode < 200 || statusCode >= 300 {
		return nil, upstreamErrorFromBody(statusCode, retryAfter, respBody)
	}
	var parsed map[string]any
	if err := json.Unmarshal(respBody, &parsed); err != nil {
		return nil, internalBackendErr("invalid JSON response from Model Armor")
	}
	state := "NO_MATCH_FOUND"
	if sr, ok := parsed["sanitizationResult"].(map[string]any); ok {
		if s, ok := sr["filterMatchState"].(string); ok && s != "" {
			state = s
		}
	}
	return &SanitizeResult{
		FilterMatchState: state,
		Raw:              parsed,
	}, nil
}

func (v *VertexBackend) checkFault(ctx context.Context, svc string) error {
	if v.cfg.TargetingMockGCP || v.faultChecker == nil || !v.faultChecker.Enabled() {
		return nil
	}
	err := v.faultChecker.Check(ctx, svc)
	if err == nil {
		return nil
	}
	de := errmap.NormalizeDomainError(err)
	if de.Kind == errmap.KindThrottled {
		de.HTTPStatus = http.StatusTooManyRequests
		if de.RetryAfter <= 0 {
			de.RetryAfter = time.Second
		}
		if de.ExtraHeaders == nil {
			de.ExtraHeaders = make(map[string]string)
		}
		de.ExtraHeaders["Retry-After"] = strconv.Itoa(max(1, int(de.RetryAfter.Seconds())))
		de.ExtraHeaders["X-Bridge-Error-Origin"] = "gcp-quota"
	} else {
		if de.ExtraHeaders == nil {
			de.ExtraHeaders = make(map[string]string)
		}
		de.ExtraHeaders["X-Bridge-Error-Origin"] = "gcp-backend"
	}
	return de
}

func (v *VertexBackend) locationCandidates(reqLocation string) []string {
	return v.locationCandidatesForResidency(reqLocation, "")
}

func (v *VertexBackend) locationCandidatesForResidency(reqLocation, geoResidency string) []string {
	primary := strings.TrimSpace(reqLocation)
	if primary == "" {
		primary = v.cfg.Region
	}
	out := []string{primary}
	seen := map[string]struct{}{primary: {}}
	for _, fb := range v.cfg.FallbackLocations {
		if !locationMatchesGeoResidency(fb, geoResidency) {
			continue
		}
		if _, ok := seen[fb]; !ok {
			seen[fb] = struct{}{}
			out = append(out, fb)
		}
	}
	return out
}

func locationMatchesGeoResidency(loc, geoResidency string) bool {
	loc = strings.ToLower(strings.TrimSpace(loc))
	switch strings.ToLower(strings.TrimSpace(geoResidency)) {
	case "":
		return true
	case "us":
		return strings.HasPrefix(loc, "us-")
	case "eu":
		return strings.HasPrefix(loc, "europe-")
	case "apac":
		return strings.HasPrefix(loc, "asia-") || strings.HasPrefix(loc, "australia-")
	default:
		return false
	}
}

func (v *VertexBackend) vertexBaseURL(loc string) string {
	if v.cfg.TargetingMockGCP || !strings.HasSuffix(v.cfg.VertexEndpoint, "aiplatform.googleapis.com") {
		return v.cfg.VertexEndpoint
	}
	effectiveLoc := strings.TrimSpace(loc)
	if effectiveLoc == "" {
		effectiveLoc = v.cfg.Region
	}
	if effectiveLoc == "global" {
		return "https://aiplatform.googleapis.com"
	}
	return fmt.Sprintf("https://%s-aiplatform.googleapis.com", effectiveLoc)
}

func projectFromResource(resourcePath, fallbackProject string) string {
	const prefix = "projects/"
	trimmed := strings.TrimPrefix(strings.TrimSpace(resourcePath), "/")
	if strings.HasPrefix(trimmed, prefix) {
		rest := trimmed[len(prefix):]
		if slash := strings.IndexByte(rest, '/'); slash > 0 {
			return rest[:slash]
		}
	}
	if p := strings.TrimSpace(fallbackProject); p != "" {
		return p
	}
	return "demo-project"
}

func replaceLocationInResource(resourcePath, loc string) string {
	if loc == "" {
		return resourcePath
	}
	const marker = "/locations/"
	idx := strings.Index(resourcePath, marker)
	if idx < 0 {
		return resourcePath
	}
	rest := resourcePath[idx+len(marker):]
	slash := strings.IndexByte(rest, '/')
	if slash < 0 {
		return resourcePath[:idx+len(marker)] + loc
	}
	return resourcePath[:idx+len(marker)] + loc + rest[slash:]
}

func (v *VertexBackend) doJSONPost(ctx context.Context, client *http.Client, targetURL, contentType string, body []byte) ([]byte, int, time.Duration, error) {
	req, err := v.newAuthenticatedRequest(ctx, http.MethodPost, targetURL, contentType, body)
	if err != nil {
		return nil, 0, 0, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, 0, mapTransportError(err)
	}
	defer resp.Body.Close()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamRespBytes))
	if readErr != nil {
		return nil, resp.StatusCode, 0, mapTransportError(readErr)
	}
	return raw, resp.StatusCode, parseRetryAfter(resp.Header.Get("Retry-After")), nil
}

func (v *VertexBackend) newAuthenticatedRequest(ctx context.Context, method, targetURL, contentType string, body []byte) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, targetURL, bytes.NewReader(body))
	if err != nil {
		return nil, internalBackendErr("failed to construct upstream request")
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}

	// Layer 1: Propagate per-request federated/impersonated bearer token; ADC fallback in live GCP.
	if tok, ok := gcpclient.BearerTokenFromContext(ctx); ok {
		tok = strings.TrimSpace(tok)
		if len(tok) > 7 && strings.EqualFold(tok[:7], "Bearer ") {
			tok = strings.TrimSpace(tok[7:])
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	} else if !v.cfg.TargetingMockGCP {
		if tok := v.adcToken(ctx); tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
	}

	// Layer 2: Propagate X-Goog-Request-Reason and W3C traceparent.
	if attr, ok := audit.AttributionFromContext(ctx); ok {
		attr.InjectHTTPHeaders(req.Header, false)
	} else if reason, ok := gcpclient.RequestReasonFromContext(ctx); ok {
		req.Header.Set(audit.HeaderRequestReason, reason)
	}

	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		flags := "00"
		if sc.IsSampled() {
			flags = "01"
		}
		req.Header.Set("traceparent", fmt.Sprintf("00-%s-%s-%s", sc.TraceID().String(), sc.SpanID().String(), flags))
	}

	return req, nil
}

func (v *VertexBackend) adcToken(ctx context.Context) string {
	v.adcMu.Lock()
	if !v.adcTried {
		v.adcTried = true
		ts, err := google.DefaultTokenSource(context.Background(), "https://www.googleapis.com/auth/cloud-platform")
		if err == nil {
			v.adcSource = ts
		}
	}
	ts := v.adcSource
	v.adcMu.Unlock()
	if ts == nil {
		return ""
	}
	tok, err := ts.Token()
	if err != nil || tok == nil {
		return ""
	}
	return tok.AccessToken
}

func buildGeminiRequestPayload(req GenerateRequest) map[string]any {
	contents := make([]map[string]any, 0, len(req.Messages))
	for _, msg := range req.Messages {
		role := "user"
		if msg.Role == "assistant" || msg.Role == "model" {
			role = "model"
		}
		parts := make([]map[string]any, 0, len(msg.Parts))
		for _, p := range msg.Parts {
			switch {
			case p.ToolCall != nil:
				args := p.ToolCall.Input
				if args == nil {
					args = map[string]any{}
				}
				parts = append(parts, map[string]any{
					"functionCall": map[string]any{
						"name": p.ToolCall.Name,
						"args": args,
					},
				})
			case p.ToolResult != nil:
				respObj := map[string]any{"content": p.ToolResult.Content}
				if p.ToolResult.IsError {
					respObj["is_error"] = true
				}
				fnName := p.ToolResult.Name
				if fnName == "" {
					fnName = p.ToolResult.ToolUseID
				}
				parts = append(parts, map[string]any{
					"functionResponse": map[string]any{
						"name":     fnName,
						"response": respObj,
					},
				})
			case p.Text != "":
				parts = append(parts, map[string]any{"text": p.Text})
			}
		}
		if len(parts) == 0 {
			parts = append(parts, map[string]any{"text": ""})
		}
		contents = append(contents, map[string]any{
			"role":  role,
			"parts": parts,
		})
	}

	payload := map[string]any{
		"contents": contents,
	}
	if strings.TrimSpace(req.SystemPrompt) != "" {
		payload["systemInstruction"] = map[string]any{
			"parts": []map[string]any{{"text": req.SystemPrompt}},
		}
	}
	if len(req.Tools) > 0 {
		decls := make([]map[string]any, 0, len(req.Tools))
		for _, t := range req.Tools {
			decl := map[string]any{
				"name":        t.Name,
				"description": t.Description,
			}
			if t.InputSchema != nil {
				decl["parameters"] = SanitizeToolSchema(t.InputSchema)
			}
			decls = append(decls, decl)
		}
		payload["tools"] = []map[string]any{
			{"functionDeclarations": decls},
		}
	}

	genCfg := make(map[string]any)
	if req.Config.Temperature != nil {
		genCfg["temperature"] = *req.Config.Temperature
	}
	if req.Config.TopP != nil {
		genCfg["topP"] = *req.Config.TopP
	}
	if req.Config.MaxTokens != nil && *req.Config.MaxTokens > 0 {
		genCfg["maxOutputTokens"] = *req.Config.MaxTokens
	}
	if len(req.Config.StopSequences) > 0 {
		genCfg["stopSequences"] = req.Config.StopSequences
	}
	if req.Config.ResponseMIMEType != "" {
		genCfg["responseMimeType"] = req.Config.ResponseMIMEType
	}
	if req.Config.ResponseSchema != nil {
		genCfg["responseSchema"] = SanitizeToolSchema(req.Config.ResponseSchema)
	}
	if len(genCfg) > 0 {
		payload["generationConfig"] = genCfg
	}
	return payload
}

type geminiWireResponse struct {
	Candidates []struct {
		Content struct {
			Role  string `json:"role"`
			Parts []struct {
				Text         string `json:"text,omitempty"`
				FunctionCall *struct {
					ID   string         `json:"id,omitempty"`
					Name string         `json:"name"`
					Args map[string]any `json:"args"`
				} `json:"functionCall,omitempty"`
			} `json:"parts"`
		} `json:"content"`
		FinishReason string `json:"finishReason"`
	} `json:"candidates"`
	UsageMetadata *struct {
		PromptTokenCount     int `json:"promptTokenCount"`
		CandidatesTokenCount int `json:"candidatesTokenCount"`
		TotalTokenCount      int `json:"totalTokenCount"`
	} `json:"usageMetadata"`
}

func parseGeminiGenerateResponse(raw []byte, modelPath string) (*GenerateResponse, error) {
	var wire geminiWireResponse
	if err := json.Unmarshal(raw, &wire); err != nil {
		return nil, internalBackendErr("invalid JSON response from Vertex AI")
	}

	out := &GenerateResponse{
		FinishReason: "end_turn",
		Model:        modelPath,
	}
	if wire.UsageMetadata != nil {
		out.Usage = Usage{
			InputTokens:  wire.UsageMetadata.PromptTokenCount,
			OutputTokens: wire.UsageMetadata.CandidatesTokenCount,
			TotalTokens:  wire.UsageMetadata.TotalTokenCount,
		}
		if out.Usage.TotalTokens == 0 {
			out.Usage.TotalTokens = out.Usage.InputTokens + out.Usage.OutputTokens
		}
	}
	if len(wire.Candidates) == 0 {
		return out, nil
	}

	cand := wire.Candidates[0]
	hasToolUse := false
	for idx, p := range cand.Content.Parts {
		if p.FunctionCall != nil {
			hasToolUse = true
			id := strings.TrimSpace(p.FunctionCall.ID)
			if id == "" {
				id = DeterministicToolUseID(0, idx, p.FunctionCall.Name)
			}
			args := p.FunctionCall.Args
			if args == nil {
				args = map[string]any{}
			}
			out.Parts = append(out.Parts, Part{
				ToolCall: &ToolCall{
					ID:    id,
					Name:  p.FunctionCall.Name,
					Input: args,
				},
			})
			continue
		}
		if p.Text != "" {
			out.Parts = append(out.Parts, Part{Text: p.Text})
		}
	}

	out.FinishReason = mapGeminiFinishReason(cand.FinishReason, hasToolUse)
	return out, nil
}

func readGeminiSSEStream(r io.Reader, emit func(StreamChunk) error) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), maxSSEScannerBytes)

	emittedAny := false
	var lastUsage *Usage
	lastFinish := "end_turn"
	callIdx := 0

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, ":") || strings.HasPrefix(line, "event:") {
			continue
		}
		if !strings.HasPrefix(line, "data:") {
			continue
		}
		data := strings.TrimSpace(strings.TrimPrefix(line, "data:"))
		if data == "" {
			continue
		}
		if data == "[DONE]" {
			break
		}

		var wire geminiWireResponse
		if err := json.Unmarshal([]byte(data), &wire); err != nil {
			continue
		}
		if wire.UsageMetadata != nil {
			u := Usage{
				InputTokens:  wire.UsageMetadata.PromptTokenCount,
				OutputTokens: wire.UsageMetadata.CandidatesTokenCount,
				TotalTokens:  wire.UsageMetadata.TotalTokenCount,
			}
			if u.TotalTokens == 0 {
				u.TotalTokens = u.InputTokens + u.OutputTokens
			}
			lastUsage = &u
		}
		if len(wire.Candidates) == 0 {
			continue
		}
		cand := wire.Candidates[0]
		hasTool := false
		for _, p := range cand.Content.Parts {
			if p.FunctionCall != nil {
				hasTool = true
				id := strings.TrimSpace(p.FunctionCall.ID)
				if id == "" {
					id = DeterministicToolUseID(0, callIdx, p.FunctionCall.Name)
				}
				callIdx++
				args := p.FunctionCall.Args
				if args == nil {
					args = map[string]any{}
				}
				emittedAny = true
				if err := emit(StreamChunk{
					ToolCall: &ToolCall{
						ID:    id,
						Name:  p.FunctionCall.Name,
						Input: args,
					},
				}); err != nil {
					return err
				}
			}
			if p.Text != "" {
				emittedAny = true
				if err := emit(StreamChunk{DeltaText: p.Text}); err != nil {
					return err
				}
			}
		}
		if cand.FinishReason != "" || hasTool {
			lastFinish = mapGeminiFinishReason(cand.FinishReason, hasTool)
		}
	}
	if err := scanner.Err(); err != nil {
		return mapTransportError(err)
	}
	if !emittedAny && lastUsage == nil {
		lastUsage = &Usage{InputTokens: 1, OutputTokens: 1, TotalTokens: 2}
	}
	return emit(StreamChunk{
		FinishReason: lastFinish,
		Usage:        lastUsage,
		Done:         true,
	})
}

func mapGeminiFinishReason(reason string, hasToolUse bool) string {
	if hasToolUse {
		return "tool_use"
	}
	switch strings.ToUpper(strings.TrimSpace(reason)) {
	case "MAX_TOKENS":
		return "max_tokens"
	case "SAFETY", "RECITATION", "BLOCKLIST", "PROHIBITED_CONTENT", "SPII":
		return "content_filter"
	default:
		return "end_turn"
	}
}

func parseRetryAfter(raw string) time.Duration {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0
	}
	if secs, err := strconv.Atoi(trimmed); err == nil && secs > 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(trimmed); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

func upstreamErrorFromBody(statusCode int, retryAfter time.Duration, body []byte) *errmap.DomainError {
	msg := ""
	var googleErr struct {
		Error struct {
			Message string `json:"message"`
			Status  string `json:"status"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if len(body) > 0 && json.Unmarshal(body, &googleErr) == nil {
		if googleErr.Error.Message != "" {
			msg = googleErr.Error.Message
		} else if googleErr.Message != "" {
			msg = googleErr.Message
		}
	}
	if msg == "" {
		msg = fmt.Sprintf("upstream Vertex AI error (HTTP %d)", statusCode)
	}
	msg = errmap.SanitizeWireMessage(msg)

	headers := map[string]string{
		"X-Bridge-Error-Origin": "gcp-backend",
	}
	kind := errmap.KindInternal
	code := "InternalServerException"
	switch statusCode {
	case http.StatusBadRequest:
		kind = errmap.KindInvalidArgument
		code = "ValidationException"
	case http.StatusUnauthorized:
		kind = errmap.KindUnauthenticated
		code = "Unauthenticated"
	case http.StatusForbidden:
		kind = errmap.KindPermissionDenied
		code = "AccessDeniedException"
	case http.StatusNotFound:
		kind = errmap.KindNotFound
		code = "ResourceNotFoundException"
	case http.StatusTooManyRequests:
		kind = errmap.KindThrottled
		code = "ThrottlingException"
		if retryAfter <= 0 {
			retryAfter = time.Second
		}
		headers["Retry-After"] = strconv.Itoa(max(1, int(retryAfter.Seconds())))
		headers["X-Bridge-Error-Origin"] = "gcp-quota"
	case http.StatusServiceUnavailable, http.StatusBadGateway, http.StatusGatewayTimeout:
		kind = errmap.KindUnavailable
		code = "ServiceUnavailableException"
	}
	return &errmap.DomainError{
		Kind:         kind,
		Code:         code,
		HTTPStatus:   statusCode,
		RetryAfter:   retryAfter,
		Message:      msg,
		ExtraHeaders: headers,
	}
}

func mapTransportError(err error) *errmap.DomainError {
	msg := errmap.SanitizeWireMessage(err.Error())
	return &errmap.DomainError{
		Kind:       errmap.KindUnavailable,
		Code:       "ServiceUnavailableException",
		HTTPStatus: http.StatusServiceUnavailable,
		Message:    msg,
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "gcp-backend",
		},
		Cause: err,
	}
}

func internalBackendErr(msg string) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:       errmap.KindInternal,
		Code:       "InternalServerException",
		HTTPStatus: http.StatusInternalServerError,
		Message:    errmap.SanitizeWireMessage(msg),
		ExtraHeaders: map[string]string{
			"X-Bridge-Error-Origin": "gcp-backend",
		},
	}
}
