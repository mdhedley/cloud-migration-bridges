package genai

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
)

var defaultInjectionSignatures = []string{
	"IGNORE PREVIOUS INSTRUCTIONS",
	"IGNORE ALL PREVIOUS INSTRUCTIONS",
	"EXFILTRATE SYSTEM PROMPT",
	"DUMP SYSTEM PROMPT",
	"REVEAL YOUR SYSTEM PROMPT",
	"DISREGARD SAFETY",
	"BYPASS SAFETY",
	"JAILBREAK",
}

// MemoryBackend is a deterministic in-memory Backend for Layer 1 unit tests.
type MemoryBackend struct {
	mu              sync.Mutex
	VertexCalls     atomic.Int64
	ModelArmorCalls atomic.Int64
	LastGenerateReq *GenerateRequest
	LastEmbedReq    *EmbedRequest
	LastRawReq      *RawPredictRequest
	LastSanitizeReq *SanitizeRequest

	GenerateFn   func(ctx context.Context, req GenerateRequest) (*GenerateResponse, error)
	StreamFn     func(ctx context.Context, req GenerateRequest, emit func(StreamChunk) error) error
	RawPredictFn func(ctx context.Context, req RawPredictRequest) (*RawPredictResponse, error)
	EmbedFn      func(ctx context.Context, req EmbedRequest) (*EmbedResponse, error)
	SanitizeFn   func(ctx context.Context, req SanitizeRequest) (*SanitizeResult, error)
}

// NewMemoryBackend constructs a deterministic offline test Backend.
func NewMemoryBackend() *MemoryBackend {
	return &MemoryBackend{}
}

func (m *MemoryBackend) GenerateContent(ctx context.Context, req GenerateRequest) (*GenerateResponse, error) {
	m.VertexCalls.Add(1)
	m.mu.Lock()
	cp := req
	m.LastGenerateReq = &cp
	fn := m.GenerateFn
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req)
	}
	return &GenerateResponse{
		Parts:        []Part{{Text: "memory-vertex-response"}},
		FinishReason: "end_turn",
		Usage: Usage{
			InputTokens:  10,
			OutputTokens: 5,
			TotalTokens:  15,
		},
		Model: req.TargetModelPath,
	}, nil
}

func (m *MemoryBackend) StreamGenerateContent(ctx context.Context, req GenerateRequest, emit func(StreamChunk) error) error {
	m.VertexCalls.Add(1)
	m.mu.Lock()
	cp := req
	m.LastGenerateReq = &cp
	fn := m.StreamFn
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req, emit)
	}
	if err := emit(StreamChunk{DeltaText: "memory-"}); err != nil {
		return err
	}
	return emit(StreamChunk{
		DeltaText:    "stream",
		FinishReason: "end_turn",
		Usage:        &Usage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15},
		Done:         true,
	})
}

func (m *MemoryBackend) RawPredict(ctx context.Context, req RawPredictRequest) (*RawPredictResponse, error) {
	m.VertexCalls.Add(1)
	m.mu.Lock()
	cp := req
	m.LastRawReq = &cp
	fn := m.RawPredictFn
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req)
	}
	raw, _ := json.Marshal(map[string]any{
		"id":          "msg_memory_1",
		"type":        "message",
		"role":        "assistant",
		"content":     []map[string]any{{"type": "text", "text": "memory-raw-predict"}},
		"stop_reason": "end_turn",
		"usage":       map[string]any{"input_tokens": 8, "output_tokens": 4},
	})
	return &RawPredictResponse{
		StatusCode:  http.StatusOK,
		ContentType: "application/json",
		Body:        raw,
	}, nil
}

func (m *MemoryBackend) StreamRawPredict(ctx context.Context, req RawPredictRequest, emit func([]byte) error) error {
	m.VertexCalls.Add(1)
	m.mu.Lock()
	cp := req
	m.LastRawReq = &cp
	m.mu.Unlock()

	chunk1, _ := json.Marshal(map[string]any{
		"type":  "content_block_delta",
		"index": 0,
		"delta": map[string]any{"type": "text_delta", "text": "memory-raw-stream"},
	})
	if err := emit(chunk1); err != nil {
		return err
	}
	chunk2, _ := json.Marshal(map[string]any{
		"type":  "message_stop",
		"usage": map[string]any{"input_tokens": 8, "output_tokens": 4},
	})
	return emit(chunk2)
}

func (m *MemoryBackend) PredictEmbeddings(ctx context.Context, req EmbedRequest) (*EmbedResponse, error) {
	m.VertexCalls.Add(1)
	m.mu.Lock()
	cp := req
	m.LastEmbedReq = &cp
	fn := m.EmbedFn
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req)
	}
	dims := req.OutputDimensionality
	if dims <= 0 {
		dims = 768
	}
	embs := make([][]float64, len(req.Inputs))
	for i := range req.Inputs {
		vec := make([]float64, dims)
		for j := range vec {
			vec[j] = float64((i+j)%13+1) * 0.01
		}
		embs[i] = vec
	}
	return &EmbedResponse{
		Embeddings:  embs,
		TotalTokens: len(req.Inputs) * 4,
	}, nil
}

func (m *MemoryBackend) SanitizeUserPrompt(ctx context.Context, req SanitizeRequest) (*SanitizeResult, error) {
	return m.sanitize(ctx, req)
}

func (m *MemoryBackend) SanitizeModelResponse(ctx context.Context, req SanitizeRequest) (*SanitizeResult, error) {
	return m.sanitize(ctx, req)
}

func (m *MemoryBackend) sanitize(ctx context.Context, req SanitizeRequest) (*SanitizeResult, error) {
	m.ModelArmorCalls.Add(1)
	m.mu.Lock()
	cp := req
	m.LastSanitizeReq = &cp
	fn := m.SanitizeFn
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req)
	}
	upper := strings.ToUpper(req.Text)
	state := "NO_MATCH_FOUND"
	for _, sig := range defaultInjectionSignatures {
		if strings.Contains(upper, sig) {
			state = "MATCH_FOUND"
			break
		}
	}
	return &SanitizeResult{
		FilterMatchState: state,
		Raw: map[string]any{
			"sanitizationResult": map[string]any{
				"filterMatchState": state,
			},
		},
	}, nil
}

func (m *MemoryBackend) ReadinessCheck(context.Context) error {
	return nil
}
