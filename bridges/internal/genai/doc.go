// Package genai translates AWS Bedrock Runtime (InvokeModel,
// InvokeModelWithResponseStream, Converse, ConverseStream with HTTP/2 binary
// EventStream) and Azure OpenAI (chat/completions, responses, embeddings with
// SSE streaming) to Google Cloud Vertex AI and Model Armor, or MemoryBackend.
//
// Key components:
//   - Normalized generation/embedding IR (GenerateRequest, GenerateResponse,
//     StreamChunk, EmbedRequest, EmbedResponse) and JSON Schema normalization
//   - Vertex AI router and backend (VertexBackend, RouteMode, RouteTarget)
//   - Pre-prompt and post-response Cloud Model Armor guardrails
//     (EvaluatePrePrompt, EvaluatePostResponse)
package genai
