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
	mu                     sync.Mutex
	VertexCalls            atomic.Int64
	ModelArmorCalls        atomic.Int64
	LastGenerateReq        *GenerateRequest
	LastEmbedReq           *EmbedRequest
	LastRawReq             *RawPredictRequest
	LastOpenAIResponsesReq *OpenAIResponsesRequest
	LastOpenAIMaaSReq      *OpenAIMaaSRequest
	LastSanitizeReq        *SanitizeRequest

	GenerateFn              func(ctx context.Context, req GenerateRequest) (*GenerateResponse, error)
	StreamFn                func(ctx context.Context, req GenerateRequest, emit func(StreamChunk) error) error
	RawPredictFn            func(ctx context.Context, req RawPredictRequest) (*RawPredictResponse, error)
	StreamRawPredictFn      func(ctx context.Context, req RawPredictRequest, emit func([]byte) error) error
	OpenAIResponsesFn       func(ctx context.Context, req OpenAIResponsesRequest) (*RawPredictResponse, error)
	StreamOpenAIResponsesFn func(ctx context.Context, req OpenAIResponsesRequest, emit func([]byte) error) error
	OpenAIMaaSFn            func(ctx context.Context, req OpenAIMaaSRequest) (*RawPredictResponse, error)
	StreamOpenAIMaaSFn      func(ctx context.Context, req OpenAIMaaSRequest, emit func([]byte) error) error
	EmbedFn                 func(ctx context.Context, req EmbedRequest) (*EmbedResponse, error)
	SanitizeFn              func(ctx context.Context, req SanitizeRequest) (*SanitizeResult, error)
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
	fn := m.StreamRawPredictFn
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req, emit)
	}
	events := []map[string]any{
		{
			"type": "message_start",
			"message": map[string]any{
				"id":          "msg_memory_1",
				"type":        "message",
				"role":        "assistant",
				"content":     []any{},
				"stop_reason": nil,
				"usage":       map[string]any{"input_tokens": 8, "output_tokens": 0},
			},
		},
		{
			"type":          "content_block_start",
			"index":         0,
			"content_block": map[string]any{"type": "text", "text": ""},
		},
		{
			"type":  "content_block_delta",
			"index": 0,
			"delta": map[string]any{"type": "text_delta", "text": "memory-raw-stream"},
		},
		{
			"type":  "content_block_stop",
			"index": 0,
		},
		{
			"type":  "message_delta",
			"delta": map[string]any{"stop_reason": "end_turn"},
			"usage": map[string]any{"output_tokens": 4},
		},
		{
			"type": "message_stop",
		},
	}
	for _, ev := range events {
		raw, _ := json.Marshal(ev)
		if err := emit(raw); err != nil {
			return err
		}
	}
	return nil
}

func (m *MemoryBackend) OpenAIResponses(ctx context.Context, req OpenAIResponsesRequest) (*RawPredictResponse, error) {
	m.VertexCalls.Add(1)
	m.mu.Lock()
	cp := req
	m.LastOpenAIResponsesReq = &cp
	fn := m.OpenAIResponsesFn
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req)
	}
	model := req.ModelName
	if model == "" {
		model = "gpt-6.1-sol"
	}
	raw, _ := json.Marshal(map[string]any{
		"id":          "resp_memory_1",
		"object":      "response",
		"status":      "completed",
		"model":       model,
		"output_text": "memory-openai-responses",
		"output": []map[string]any{
			{
				"type":   "message",
				"id":     "msg_memory_oai_1",
				"role":   "assistant",
				"status": "completed",
				"content": []map[string]any{
					{"type": "output_text", "text": "memory-openai-responses", "annotations": []any{}},
				},
			},
		},
		"usage": map[string]any{
			"input_tokens":  10,
			"output_tokens": 6,
			"total_tokens":  16,
		},
	})
	return &RawPredictResponse{
		StatusCode:  http.StatusOK,
		ContentType: "application/json",
		Body:        raw,
	}, nil
}

func (m *MemoryBackend) StreamOpenAIResponses(ctx context.Context, req OpenAIResponsesRequest, emit func([]byte) error) error {
	m.VertexCalls.Add(1)
	m.mu.Lock()
	cp := req
	m.LastOpenAIResponsesReq = &cp
	fn := m.StreamOpenAIResponsesFn
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req, emit)
	}
	model := req.ModelName
	if model == "" {
		model = "gpt-6.1-sol"
	}
	events := []map[string]any{
		{
			"type":     "response.created",
			"response": map[string]any{"id": "resp_memory_1", "object": "response", "status": "in_progress", "model": model},
		},
		{
			"type":    "response.output_text.delta",
			"item_id": "msg_memory_oai_1",
			"delta":   "memory-",
		},
		{
			"type":    "response.output_text.delta",
			"item_id": "msg_memory_oai_1",
			"delta":   "openai-stream",
		},
		{
			"type": "response.completed",
			"response": map[string]any{
				"id":          "resp_memory_1",
				"object":      "response",
				"status":      "completed",
				"model":       model,
				"output_text": "memory-openai-stream",
				"usage":       map[string]any{"input_tokens": 10, "output_tokens": 6, "total_tokens": 16},
			},
		},
	}
	for _, ev := range events {
		raw, _ := json.Marshal(ev)
		if err := emit(raw); err != nil {
			return err
		}
	}
	return nil
}

func (m *MemoryBackend) OpenAIMaaSChatCompletions(ctx context.Context, req OpenAIMaaSRequest) (*RawPredictResponse, error) {
	m.VertexCalls.Add(1)
	m.mu.Lock()
	cp := req
	m.LastOpenAIMaaSReq = &cp
	fn := m.OpenAIMaaSFn
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req)
	}
	model := req.ModelName
	if model == "" {
		model = "openai/gpt-oss-120b-maas"
	}
	raw, _ := json.Marshal(map[string]any{
		"id":     "chatcmpl-memory-maas-1",
		"object": "chat.completion",
		"model":  model,
		"choices": []map[string]any{
			{
				"index":         0,
				"message":       map[string]any{"role": "assistant", "content": "memory-openai-maas"},
				"finish_reason": "stop",
			},
		},
		"usage": map[string]any{"prompt_tokens": 9, "completion_tokens": 5, "total_tokens": 14},
	})
	return &RawPredictResponse{
		StatusCode:  http.StatusOK,
		ContentType: "application/json",
		Body:        raw,
	}, nil
}

func (m *MemoryBackend) StreamOpenAIMaaSChatCompletions(ctx context.Context, req OpenAIMaaSRequest, emit func([]byte) error) error {
	m.VertexCalls.Add(1)
	m.mu.Lock()
	cp := req
	m.LastOpenAIMaaSReq = &cp
	fn := m.StreamOpenAIMaaSFn
	m.mu.Unlock()

	if fn != nil {
		return fn(ctx, req, emit)
	}
	model := req.ModelName
	if model == "" {
		model = "openai/gpt-oss-120b-maas"
	}
	chunks := []map[string]any{
		{
			"id":     "chatcmpl-memory-maas-1",
			"object": "chat.completion.chunk",
			"model":  model,
			"choices": []map[string]any{
				{"index": 0, "delta": map[string]any{"role": "assistant", "content": "memory-"}, "finish_reason": nil},
			},
		},
		{
			"id":     "chatcmpl-memory-maas-1",
			"object": "chat.completion.chunk",
			"model":  model,
			"choices": []map[string]any{
				{"index": 0, "delta": map[string]any{"content": "maas-stream"}, "finish_reason": nil},
			},
		},
		{
			"id":     "chatcmpl-memory-maas-1",
			"object": "chat.completion.chunk",
			"model":  model,
			"choices": []map[string]any{
				{"index": 0, "delta": map[string]any{}, "finish_reason": "stop"},
			},
			"usage": map[string]any{"prompt_tokens": 9, "completion_tokens": 5, "total_tokens": 14},
		},
	}
	for _, ch := range chunks {
		raw, _ := json.Marshal(ch)
		if err := emit(raw); err != nil {
			return err
		}
	}
	return nil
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
	const maxEmbedDims = 4096
	dims := req.OutputDimensionality
	if dims <= 0 {
		dims = 768
	} else if dims > maxEmbedDims {
		dims = maxEmbedDims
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
