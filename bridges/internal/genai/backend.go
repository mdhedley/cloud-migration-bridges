package genai

import (
	"context"
)

// Message represents a single normalized conversation turn across Bedrock, AOAI, and Vertex AI.
type Message struct {
	Role  string
	Parts []Part
}

// Part represents a single content element inside a Message.
type Part struct {
	Text       string
	ToolCall   *ToolCall
	ToolResult *ToolResult
}

// ToolCall represents an assistant tool invocation.
type ToolCall struct {
	ID    string
	Name  string
	Input map[string]any
}

// ToolResult represents a user-supplied tool execution result.
type ToolResult struct {
	ToolUseID string
	Name      string
	Content   string
	IsError   bool
}

// ToolDef describes a callable function tool in neutral IR form.
type ToolDef struct {
	Name        string
	Description string
	InputSchema map[string]any
}

// GenerationConfig captures normalized sampling and structured output settings.
type GenerationConfig struct {
	Temperature      *float64
	TopP             *float64
	MaxTokens        *int
	StopSequences    []string
	ResponseMIMEType string
	ResponseSchema   map[string]any
}

// GenerateRequest is the normalized non-streaming/streaming generation request.
type GenerateRequest struct {
	TargetModelPath string
	Location        string
	GeoResidency    string
	SystemPrompt    string
	Messages        []Message
	Tools           []ToolDef
	ToolChoice      any
	Config          GenerationConfig
}

// Usage captures normalized token accounting.
type Usage struct {
	InputTokens  int
	OutputTokens int
	TotalTokens  int
}

// GenerateResponse is the normalized generation response from Vertex AI.
type GenerateResponse struct {
	Parts        []Part
	FinishReason string // "end_turn", "tool_use", "max_tokens", "content_filter"
	Usage        Usage
	Model        string
}

// StreamChunk represents one incremental streaming event from Vertex AI.
type StreamChunk struct {
	DeltaText    string
	ToolCall     *ToolCall
	FinishReason string
	Usage        *Usage
	Done         bool
}

// RawPredictRequest sends raw model JSON (e.g. Anthropic Messages) to Vertex :rawPredict.
type RawPredictRequest struct {
	TargetModelPath string
	Location        string
	GeoResidency    string
	Body            []byte
	ContentType     string
}

// RawPredictResponse carries the raw HTTP response from Vertex :rawPredict or OpenAI publisher calls.
type RawPredictResponse struct {
	StatusCode  int
	ContentType string
	Body        []byte
}

// OpenAIResponsesRequest sends an OpenAI Responses JSON payload to Vertex AI
// POST /v1/projects/{project}/locations/{loc}/publishers/openai/v1/responses.
type OpenAIResponsesRequest struct {
	ProjectID    string
	Location     string
	GeoResidency string
	ModelName    string
	Body         []byte
	ContentType  string
}

// OpenAIMaaSRequest sends an OpenAI-compatible Chat Completions JSON payload to Vertex AI
// POST /v1beta1/projects/{project}/locations/{loc}/endpoints/openapi/chat/completions.
type OpenAIMaaSRequest struct {
	ProjectID    string
	Location     string
	GeoResidency string
	ModelName    string
	Body         []byte
	ContentType  string
}

// EmbedRequest describes a normalized Vertex AI :predict embedding call.
type EmbedRequest struct {
	TargetModelPath      string
	Location             string
	GeoResidency         string
	Inputs               []string
	OutputDimensionality int
}

// EmbedResponse contains the generated embedding vectors and token stats.
type EmbedResponse struct {
	Embeddings  [][]float64
	TotalTokens int
}

// SanitizeRequest describes a Model Armor prompt or response sanitization call.
type SanitizeRequest struct {
	TemplatePath string
	Text         string
}

// SanitizeResult summarizes Model Armor sanitization output.
type SanitizeResult struct {
	FilterMatchState string
	Raw              map[string]any
}

// Matched reports whether Model Armor detected a policy violation.
func (s *SanitizeResult) Matched() bool {
	return s != nil && s.FilterMatchState == "MATCH_FOUND"
}

// Backend abstracts Vertex AI and Google Cloud Model Armor RPCs for unit tests and live/mockgcp runtime.
type Backend interface {
	GenerateContent(ctx context.Context, req GenerateRequest) (*GenerateResponse, error)
	StreamGenerateContent(ctx context.Context, req GenerateRequest, emit func(StreamChunk) error) error
	RawPredict(ctx context.Context, req RawPredictRequest) (*RawPredictResponse, error)
	StreamRawPredict(ctx context.Context, req RawPredictRequest, emit func([]byte) error) error
	OpenAIResponses(ctx context.Context, req OpenAIResponsesRequest) (*RawPredictResponse, error)
	StreamOpenAIResponses(ctx context.Context, req OpenAIResponsesRequest, emit func([]byte) error) error
	OpenAIMaaSChatCompletions(ctx context.Context, req OpenAIMaaSRequest) (*RawPredictResponse, error)
	StreamOpenAIMaaSChatCompletions(ctx context.Context, req OpenAIMaaSRequest, emit func([]byte) error) error
	PredictEmbeddings(ctx context.Context, req EmbedRequest) (*EmbedResponse, error)
	SanitizeUserPrompt(ctx context.Context, req SanitizeRequest) (*SanitizeResult, error)
	SanitizeModelResponse(ctx context.Context, req SanitizeRequest) (*SanitizeResult, error)
	ReadinessCheck(ctx context.Context) error
}
