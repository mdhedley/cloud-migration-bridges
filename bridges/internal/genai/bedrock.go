package genai

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func (h *Handler) handleBedrockConverse(w http.ResponseWriter, r *http.Request, rawModelID string, stream bool) error {
	ctx := r.Context()
	opName := "Converse"
	if stream {
		opName = "ConverseStream"
	}
	route, err := h.resolveRouteForSurface(ctx, rawModelID, opName, false)
	if err != nil {
		return err
	}
	if route.Mode == RouteVertexEmbed {
		return validationErr("embedding models cannot be invoked via Bedrock Converse; use InvokeModel")
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxInboundBodyBytes))
	if err != nil {
		return validationErr("failed to read Bedrock Converse request body")
	}
	var req struct {
		Messages []struct {
			Role    string `json:"role"`
			Content []struct {
				Text    string `json:"text,omitempty"`
				ToolUse *struct {
					ToolUseID string         `json:"toolUseId"`
					Name      string         `json:"name"`
					Input     map[string]any `json:"input"`
				} `json:"toolUse,omitempty"`
				ToolResult *struct {
					ToolUseID string `json:"toolUseId"`
					Status    string `json:"status"`
					Content   []struct {
						Text string         `json:"text,omitempty"`
						JSON map[string]any `json:"json,omitempty"`
					} `json:"content"`
				} `json:"toolResult,omitempty"`
			} `json:"content"`
		} `json:"messages"`
		System []struct {
			Text string `json:"text,omitempty"`
		} `json:"system"`
		InferenceConfig *struct {
			MaxTokens     *int     `json:"maxTokens,omitempty"`
			Temperature   *float64 `json:"temperature,omitempty"`
			TopP          *float64 `json:"topP,omitempty"`
			StopSequences []string `json:"stopSequences,omitempty"`
		} `json:"inferenceConfig,omitempty"`
		ToolConfig *struct {
			Tools []struct {
				ToolSpec *struct {
					Name        string `json:"name"`
					Description string `json:"description"`
					InputSchema *struct {
						JSON map[string]any `json:"json"`
					} `json:"inputSchema"`
				} `json:"toolSpec"`
			} `json:"tools"`
			ToolChoice any `json:"toolChoice"`
		} `json:"toolConfig,omitempty"`
		GuardrailConfig *struct {
			GuardrailIdentifier string `json:"guardrailIdentifier"`
			GuardrailVersion    string `json:"guardrailVersion"`
		} `json:"guardrailConfig,omitempty"`
	}
	if err := json.Unmarshal(rawBody, &req); err != nil {
		return validationErr("invalid JSON in Bedrock Converse request")
	}
	if len(req.Messages) == 0 {
		return validationErr("messages must be non-empty")
	}

	// Validate optional guardrail identifier (header takes precedence over body).
	guardrailID := strings.TrimSpace(r.Header.Get("X-Amzn-Bedrock-GuardrailIdentifier"))
	if guardrailID == "" && req.GuardrailConfig != nil {
		guardrailID = strings.TrimSpace(req.GuardrailConfig.GuardrailIdentifier)
	}
	if guardrailID != "" {
		if _, err := NormalizeGuardrailTemplate(h.cfg.ProjectID, h.cfg.Region, guardrailID); err != nil {
			return err
		}
	}

	var sysBuf strings.Builder
	for _, s := range req.System {
		if s.Text != "" {
			if sysBuf.Len() > 0 {
				sysBuf.WriteByte('\n')
			}
			sysBuf.WriteString(s.Text)
		}
	}

	var promptBuf strings.Builder
	irMsgs := make([]Message, 0, len(req.Messages))
	toolIDToName := make(map[string]string)

	for _, m := range req.Messages {
		role := strings.ToLower(strings.TrimSpace(m.Role))
		if role == "" {
			role = "user"
		}
		var parts []Part
		for _, c := range m.Content {
			if c.Text != "" {
				parts = append(parts, Part{Text: c.Text})
				if role == "user" {
					if promptBuf.Len() > 0 {
						promptBuf.WriteByte('\n')
					}
					promptBuf.WriteString(c.Text)
				}
			}
			if c.ToolUse != nil {
				toolIDToName[c.ToolUse.ToolUseID] = c.ToolUse.Name
				parts = append(parts, Part{
					ToolCall: &ToolCall{
						ID:    c.ToolUse.ToolUseID,
						Name:  c.ToolUse.Name,
						Input: c.ToolUse.Input,
					},
				})
			}
			if c.ToolResult != nil {
				var trBuf strings.Builder
				for _, trc := range c.ToolResult.Content {
					if trc.Text != "" {
						trBuf.WriteString(trc.Text)
					} else if trc.JSON != nil {
						b, _ := json.Marshal(trc.JSON)
						trBuf.Write(b)
					}
				}
				parts = append(parts, Part{
					ToolResult: &ToolResult{
						ToolUseID: c.ToolResult.ToolUseID,
						Name:      toolIDToName[c.ToolResult.ToolUseID],
						Content:   trBuf.String(),
						IsError:   strings.EqualFold(c.ToolResult.Status, "error"),
					},
				})
			}
		}
		irMsgs = append(irMsgs, Message{Role: role, Parts: parts})
	}

	// Pre-prompt Google Cloud Model Armor evaluation runs uniformly BEFORE every route mode.
	sanRes, err := EvaluatePrePrompt(ctx, h.cfg, h.backend, guardrailID, promptBuf.String())
	if err != nil {
		return err
	}
	if sanRes.Matched() {
		if stream {
			WriteBedrockConverseStreamBlocked(w)
		} else {
			WriteBedrockGuardrailBlocked(w)
		}
		return nil
	}

	genReq := GenerateRequest{
		TargetModelPath: route.ModelPath,
		Location:        route.Location,
		GeoResidency:    route.GeoResidency,
		SystemPrompt:    sysBuf.String(),
		Messages:        irMsgs,
	}
	if req.InferenceConfig != nil {
		genReq.Config.MaxTokens = req.InferenceConfig.MaxTokens
		genReq.Config.Temperature = req.InferenceConfig.Temperature
		genReq.Config.TopP = req.InferenceConfig.TopP
		genReq.Config.StopSequences = req.InferenceConfig.StopSequences
	}
	if req.ToolConfig != nil {
		for _, t := range req.ToolConfig.Tools {
			if t.ToolSpec == nil {
				continue
			}
			var schema map[string]any
			if t.ToolSpec.InputSchema != nil {
				schema = SanitizeToolSchema(t.ToolSpec.InputSchema.JSON)
			}
			genReq.Tools = append(genReq.Tools, ToolDef{
				Name:        t.ToolSpec.Name,
				Description: t.ToolSpec.Description,
				InputSchema: schema,
			})
		}
		genReq.ToolChoice = req.ToolConfig.ToolChoice
	}

	start := time.Now()
	setResolvedModelHeader(w, route)
	if !stream {
		resp, err := h.executeNormalizedGenerate(ctx, route, genReq)
		if err != nil {
			return err
		}
		if h.cfg.ModelArmorScanOutput {
			var outTxt strings.Builder
			for _, p := range resp.Parts {
				if p.Text != "" {
					outTxt.WriteString(p.Text)
				}
			}
			postRes, err := EvaluatePostResponse(ctx, h.cfg, h.backend, guardrailID, outTxt.String())
			if err != nil {
				return err
			}
			if postRes.Matched() {
				WriteBedrockGuardrailBlocked(w)
				return nil
			}
		}
		writeBedrockConverseJSON(w, resp, start)
		return nil
	}

	// Streaming ConverseStream -> AWS binary application/vnd.amazon.eventstream
	switch route.Mode {
	case RouteAnthropicRawPredict:
		return h.streamBedrockConverseFromAnthropic(ctx, w, route, genReq, start)
	case RouteOpenAIResponses:
		return h.streamBedrockConverseFromOpenAIResponses(ctx, w, route, genReq, start)
	case RouteOpenAIMaaS:
		return h.streamBedrockConverseFromOpenAIMaaS(ctx, w, route, genReq, start)
	case RouteGeminiGenerate:
		return h.streamBedrockConverseFromGemini(ctx, w, genReq, start)
	default:
		return validationErr(fmt.Sprintf("unsupported route mode %q for Bedrock ConverseStream", route.Mode))
	}
}

func (h *Handler) executeNormalizedGenerate(ctx context.Context, route RouteTarget, genReq GenerateRequest) (*GenerateResponse, error) {
	switch route.Mode {
	case RouteAnthropicRawPredict:
		body, err := buildAnthropicMessagesPayload(genReq, false)
		if err != nil {
			return nil, validationErr("failed to encode Anthropic Messages request")
		}
		rawResp, err := h.backend.RawPredict(ctx, RawPredictRequest{
			TargetModelPath: route.ModelPath,
			Location:        route.Location,
			GeoResidency:    route.GeoResidency,
			Body:            body,
			ContentType:     "application/json",
		})
		if err != nil {
			return nil, err
		}
		return parseAnthropicMessagesResponse(rawResp.Body, route.ModelName)

	case RouteOpenAIResponses:
		body, err := buildOpenAIResponsesPayloadFromIR(route, genReq, false)
		if err != nil {
			return nil, validationErr("failed to encode Vertex OpenAI Responses request")
		}
		rawResp, err := h.backend.OpenAIResponses(ctx, OpenAIResponsesRequest{
			ProjectID:    projectFromResource(route.ModelPath, h.cfg.ProjectID),
			Location:     route.Location,
			GeoResidency: route.GeoResidency,
			ModelName:    route.ModelName,
			Body:         body,
			ContentType:  "application/json",
		})
		if err != nil {
			return nil, err
		}
		return parseOpenAIResponsesToGenerateResponse(rawResp.Body, route.ModelName)

	case RouteOpenAIMaaS:
		body, err := buildOpenAIChatPayloadFromIR(route, genReq, false)
		if err != nil {
			return nil, validationErr("failed to encode Vertex OpenAI MaaS request")
		}
		rawResp, err := h.backend.OpenAIMaaSChatCompletions(ctx, OpenAIMaaSRequest{
			ProjectID:    projectFromResource(route.ModelPath, h.cfg.ProjectID),
			Location:     route.Location,
			GeoResidency: route.GeoResidency,
			ModelName:    route.ModelName,
			Body:         body,
			ContentType:  "application/json",
		})
		if err != nil {
			return nil, err
		}
		return parseOpenAIChatToGenerateResponse(rawResp.Body, route.ModelName)

	case RouteGeminiGenerate:
		return h.backend.GenerateContent(ctx, genReq)

	default:
		return nil, validationErr(fmt.Sprintf("unsupported route mode %q for generation", route.Mode))
	}
}

func writeBedrockConverseJSON(w http.ResponseWriter, resp *GenerateResponse, start time.Time) {
	content := make([]map[string]any, 0, len(resp.Parts))
	for _, p := range resp.Parts {
		if p.ToolCall != nil {
			inp := p.ToolCall.Input
			if inp == nil {
				inp = map[string]any{}
			}
			content = append(content, map[string]any{
				"toolUse": map[string]any{
					"toolUseId": p.ToolCall.ID,
					"name":      p.ToolCall.Name,
					"input":     inp,
				},
			})
		} else if p.Text != "" {
			content = append(content, map[string]any{"text": p.Text})
		}
	}
	if len(content) == 0 {
		content = append(content, map[string]any{"text": ""})
	}
	totalTok := resp.Usage.TotalTokens
	if totalTok == 0 {
		totalTok = resp.Usage.InputTokens + resp.Usage.OutputTokens
	}
	latencyMs := max(int64(1), time.Since(start).Milliseconds())
	writeJSONResponse(w, http.StatusOK, map[string]any{
		"output": map[string]any{
			"message": map[string]any{
				"role":    "assistant",
				"content": content,
			},
		},
		"stopReason": bedrockStopReason(resp.FinishReason),
		"usage": map[string]any{
			"inputTokens":  resp.Usage.InputTokens,
			"outputTokens": resp.Usage.OutputTokens,
			"totalTokens":  totalTok,
		},
		"metrics": map[string]any{
			"latencyMs": latencyMs,
		},
	}, map[string]string{
		"X-Amzn-RequestId": uuid.NewString(),
	})
}

func (h *Handler) streamBedrockConverseFromGemini(ctx context.Context, w http.ResponseWriter, genReq GenerateRequest, start time.Time) error {
	rc := http.NewResponseController(w)
	started := false
	blockIndex := 0
	textBlockOpen := false
	finishReason := "end_turn"
	usage := Usage{InputTokens: 10, OutputTokens: 5, TotalTokens: 15}

	ensureStarted := func() {
		if started {
			return
		}
		started = true
		w.Header().Set("Content-Type", protocol.ContentTypeEventStream)
		w.Header().Set("X-Amzn-RequestId", uuid.NewString())
		w.WriteHeader(http.StatusOK)
		writeEventFrame(w, rc, "messageStart", map[string]any{"role": "assistant"})
	}

	streamErr := h.backend.StreamGenerateContent(ctx, genReq, func(chunk StreamChunk) error {
		ensureStarted()
		if chunk.DeltaText != "" {
			if !textBlockOpen {
				textBlockOpen = true
				writeEventFrame(w, rc, "contentBlockStart", map[string]any{
					"contentBlockIndex": blockIndex,
					"start":             map[string]any{},
				})
			}
			writeEventFrame(w, rc, "contentBlockDelta", map[string]any{
				"contentBlockIndex": blockIndex,
				"delta":             map[string]any{"text": chunk.DeltaText},
			})
		}
		if chunk.ToolCall != nil {
			if textBlockOpen {
				writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": blockIndex})
				blockIndex++
				textBlockOpen = false
			}
			writeEventFrame(w, rc, "contentBlockStart", map[string]any{
				"contentBlockIndex": blockIndex,
				"start": map[string]any{
					"toolUse": map[string]any{
						"toolUseId": chunk.ToolCall.ID,
						"name":      chunk.ToolCall.Name,
					},
				},
			})
			argsBytes, _ := json.Marshal(chunk.ToolCall.Input)
			writeEventFrame(w, rc, "contentBlockDelta", map[string]any{
				"contentBlockIndex": blockIndex,
				"delta": map[string]any{
					"toolUse": map[string]any{
						"input": string(argsBytes),
					},
				},
			})
			writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": blockIndex})
			blockIndex++
		}
		if chunk.FinishReason != "" {
			finishReason = bedrockStopReason(chunk.FinishReason)
		}
		if chunk.Usage != nil {
			usage = *chunk.Usage
		}
		return nil
	})
	if streamErr != nil {
		return writeBedrockStreamErr(w, rc, started, streamErr)
	}

	ensureStarted()
	if textBlockOpen {
		writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": blockIndex})
	} else if blockIndex == 0 {
		writeEventFrame(w, rc, "contentBlockStart", map[string]any{"contentBlockIndex": 0, "start": map[string]any{}})
		writeEventFrame(w, rc, "contentBlockDelta", map[string]any{"contentBlockIndex": 0, "delta": map[string]any{"text": ""}})
		writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": 0})
	}
	writeBedrockStreamTail(w, rc, finishReason, usage, start)
	return nil
}

func (h *Handler) streamBedrockConverseFromAnthropic(ctx context.Context, w http.ResponseWriter, route RouteTarget, genReq GenerateRequest, start time.Time) error {
	body, err := buildAnthropicMessagesPayload(genReq, true)
	if err != nil {
		return validationErr("failed to encode Anthropic Messages streaming request")
	}

	rc := http.NewResponseController(w)
	started := false
	openBlocks := make(map[int]bool)
	emittedBlocks := 0
	finishReason := "end_turn"
	usage := Usage{}

	ensureStarted := func() {
		if started {
			return
		}
		started = true
		w.Header().Set("Content-Type", protocol.ContentTypeEventStream)
		w.Header().Set("X-Amzn-RequestId", uuid.NewString())
		w.WriteHeader(http.StatusOK)
		writeEventFrame(w, rc, "messageStart", map[string]any{"role": "assistant"})
	}

	streamErr := h.backend.StreamRawPredict(ctx, RawPredictRequest{
		TargetModelPath: route.ModelPath,
		Location:        route.Location,
		GeoResidency:    route.GeoResidency,
		Body:            body,
		ContentType:     "application/json",
	}, func(raw []byte) error {
		var ev struct {
			Type    string `json:"type"`
			Index   int    `json:"index"`
			Message *struct {
				Usage *struct {
					InputTokens  int `json:"input_tokens"`
					OutputTokens int `json:"output_tokens"`
				} `json:"usage"`
			} `json:"message"`
			ContentBlock *struct {
				Type string `json:"type"`
				Text string `json:"text,omitempty"`
				ID   string `json:"id,omitempty"`
				Name string `json:"name,omitempty"`
			} `json:"content_block"`
			Delta *struct {
				Type        string `json:"type"`
				Text        string `json:"text,omitempty"`
				PartialJSON string `json:"partial_json,omitempty"`
				StopReason  string `json:"stop_reason,omitempty"`
			} `json:"delta"`
			Usage *struct {
				InputTokens  int `json:"input_tokens"`
				OutputTokens int `json:"output_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(raw, &ev) != nil {
			return nil
		}

		switch ev.Type {
		case "message_start":
			ensureStarted()
			if ev.Message != nil && ev.Message.Usage != nil {
				usage.InputTokens = ev.Message.Usage.InputTokens
				if ev.Message.Usage.OutputTokens > 0 {
					usage.OutputTokens = ev.Message.Usage.OutputTokens
				}
			}

		case "content_block_start":
			ensureStarted()
			if ev.ContentBlock == nil {
				return nil
			}
			switch ev.ContentBlock.Type {
			case "text":
				openBlocks[ev.Index] = true
				emittedBlocks++
				writeEventFrame(w, rc, "contentBlockStart", map[string]any{
					"contentBlockIndex": ev.Index,
					"start":             map[string]any{},
				})
				if ev.ContentBlock.Text != "" {
					writeEventFrame(w, rc, "contentBlockDelta", map[string]any{
						"contentBlockIndex": ev.Index,
						"delta":             map[string]any{"text": ev.ContentBlock.Text},
					})
				}
			case "tool_use":
				openBlocks[ev.Index] = true
				emittedBlocks++
				toolID := ev.ContentBlock.ID
				if toolID == "" {
					toolID = DeterministicToolUseID(0, ev.Index, ev.ContentBlock.Name)
				}
				writeEventFrame(w, rc, "contentBlockStart", map[string]any{
					"contentBlockIndex": ev.Index,
					"start": map[string]any{
						"toolUse": map[string]any{
							"toolUseId": toolID,
							"name":      ev.ContentBlock.Name,
						},
					},
				})
			}

		case "content_block_delta":
			ensureStarted()
			if ev.Delta == nil {
				return nil
			}
			switch ev.Delta.Type {
			case "text_delta":
				if ev.Delta.Text != "" {
					if !openBlocks[ev.Index] {
						openBlocks[ev.Index] = true
						emittedBlocks++
						writeEventFrame(w, rc, "contentBlockStart", map[string]any{
							"contentBlockIndex": ev.Index,
							"start":             map[string]any{},
						})
					}
					writeEventFrame(w, rc, "contentBlockDelta", map[string]any{
						"contentBlockIndex": ev.Index,
						"delta":             map[string]any{"text": ev.Delta.Text},
					})
				}
			case "input_json_delta":
				if ev.Delta.PartialJSON != "" {
					writeEventFrame(w, rc, "contentBlockDelta", map[string]any{
						"contentBlockIndex": ev.Index,
						"delta": map[string]any{
							"toolUse": map[string]any{
								"input": ev.Delta.PartialJSON,
							},
						},
					})
				}
			}

		case "content_block_stop":
			if openBlocks[ev.Index] {
				writeEventFrame(w, rc, "contentBlockStop", map[string]any{
					"contentBlockIndex": ev.Index,
				})
				delete(openBlocks, ev.Index)
			}

		case "message_delta":
			if ev.Delta != nil && ev.Delta.StopReason != "" {
				finishReason = bedrockStopReason(mapAnthropicStopReason(ev.Delta.StopReason, false))
			}
			if ev.Usage != nil {
				if ev.Usage.InputTokens > 0 {
					usage.InputTokens = ev.Usage.InputTokens
				}
				if ev.Usage.OutputTokens > 0 {
					usage.OutputTokens = ev.Usage.OutputTokens
				}
			}

		case "message_stop":
			if ev.Usage != nil {
				if ev.Usage.InputTokens > 0 {
					usage.InputTokens = ev.Usage.InputTokens
				}
				if ev.Usage.OutputTokens > 0 {
					usage.OutputTokens = ev.Usage.OutputTokens
				}
			}
		}
		return nil
	})
	if streamErr != nil {
		return writeBedrockStreamErr(w, rc, started, streamErr)
	}

	ensureStarted()
	for idx := range openBlocks {
		writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": idx})
	}
	if emittedBlocks == 0 {
		writeEventFrame(w, rc, "contentBlockStart", map[string]any{"contentBlockIndex": 0, "start": map[string]any{}})
		writeEventFrame(w, rc, "contentBlockDelta", map[string]any{"contentBlockIndex": 0, "delta": map[string]any{"text": ""}})
		writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": 0})
	}
	usage.TotalTokens = usage.InputTokens + usage.OutputTokens
	writeBedrockStreamTail(w, rc, finishReason, usage, start)
	return nil
}

func (h *Handler) streamBedrockConverseFromOpenAIResponses(ctx context.Context, w http.ResponseWriter, route RouteTarget, genReq GenerateRequest, start time.Time) error {
	body, err := buildOpenAIResponsesPayloadFromIR(route, genReq, true)
	if err != nil {
		return validationErr("failed to encode Vertex OpenAI Responses streaming request")
	}

	rc := http.NewResponseController(w)
	started := false
	nextBlockIdx := 0
	textBlockIdx := -1
	toolBlockByItem := make(map[string]int)
	toolArgDeltaSeen := make(map[string]bool)
	openBlocks := make(map[int]bool)
	finishReason := "end_turn"
	usage := Usage{}

	ensureStarted := func() {
		if started {
			return
		}
		started = true
		w.Header().Set("Content-Type", protocol.ContentTypeEventStream)
		w.Header().Set("X-Amzn-RequestId", uuid.NewString())
		w.WriteHeader(http.StatusOK)
		writeEventFrame(w, rc, "messageStart", map[string]any{"role": "assistant"})
	}

	streamErr := h.backend.StreamOpenAIResponses(ctx, OpenAIResponsesRequest{
		ProjectID:    projectFromResource(route.ModelPath, h.cfg.ProjectID),
		Location:     route.Location,
		GeoResidency: route.GeoResidency,
		ModelName:    route.ModelName,
		Body:         body,
		ContentType:  "application/json",
	}, func(raw []byte) error {
		var ev struct {
			Type   string `json:"type"`
			ItemID string `json:"item_id"`
			Delta  string `json:"delta"`
			Item   *struct {
				Type      string `json:"type"`
				ID        string `json:"id"`
				CallID    string `json:"call_id"`
				Name      string `json:"name"`
				Arguments string `json:"arguments"`
			} `json:"item"`
			Response *struct {
				Status string `json:"status"`
				Usage  *struct {
					InputTokens  int `json:"input_tokens"`
					OutputTokens int `json:"output_tokens"`
					TotalTokens  int `json:"total_tokens"`
				} `json:"usage"`
			} `json:"response"`
		}
		if json.Unmarshal(raw, &ev) != nil {
			return nil
		}

		switch ev.Type {
		case "response.created":
			ensureStarted()
		case "response.output_text.delta":
			if ev.Delta != "" {
				ensureStarted()
				if textBlockIdx < 0 {
					textBlockIdx = nextBlockIdx
					nextBlockIdx++
					openBlocks[textBlockIdx] = true
					writeEventFrame(w, rc, "contentBlockStart", map[string]any{
						"contentBlockIndex": textBlockIdx,
						"start":             map[string]any{},
					})
				}
				writeEventFrame(w, rc, "contentBlockDelta", map[string]any{
					"contentBlockIndex": textBlockIdx,
					"delta":             map[string]any{"text": ev.Delta},
				})
			}
		case "response.output_item.added":
			if ev.Item != nil && ev.Item.Type == "function_call" {
				ensureStarted()
				if textBlockIdx >= 0 && openBlocks[textBlockIdx] {
					writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": textBlockIdx})
					delete(openBlocks, textBlockIdx)
					textBlockIdx = -1
				}
				idx := nextBlockIdx
				nextBlockIdx++
				key := firstNonEmpty(ev.Item.ID, ev.Item.CallID)
				toolBlockByItem[key] = idx
				openBlocks[idx] = true
				finishReason = "tool_use"
				writeEventFrame(w, rc, "contentBlockStart", map[string]any{
					"contentBlockIndex": idx,
					"start": map[string]any{
						"toolUse": map[string]any{
							"toolUseId": firstNonEmpty(ev.Item.CallID, ev.Item.ID, DeterministicToolUseID(0, idx, ev.Item.Name)),
							"name":      ev.Item.Name,
						},
					},
				})
			}
		case "response.function_call_arguments.delta":
			if ev.Delta != "" {
				if idx, ok := toolBlockByItem[ev.ItemID]; ok {
					toolArgDeltaSeen[ev.ItemID] = true
					writeEventFrame(w, rc, "contentBlockDelta", map[string]any{
						"contentBlockIndex": idx,
						"delta": map[string]any{
							"toolUse": map[string]any{"input": ev.Delta},
						},
					})
				}
			}
		case "response.output_item.done":
			if ev.Item != nil && ev.Item.Type == "function_call" {
				key := firstNonEmpty(ev.Item.ID, ev.Item.CallID)
				if idx, ok := toolBlockByItem[key]; ok {
					if !toolArgDeltaSeen[key] && ev.Item.Arguments != "" {
						writeEventFrame(w, rc, "contentBlockDelta", map[string]any{
							"contentBlockIndex": idx,
							"delta": map[string]any{
								"toolUse": map[string]any{"input": ev.Item.Arguments},
							},
						})
					}
					if openBlocks[idx] {
						writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": idx})
						delete(openBlocks, idx)
					}
				}
			}
		case "response.completed", "response.incomplete":
			if ev.Type == "response.incomplete" && finishReason == "end_turn" {
				finishReason = "max_tokens"
			}
			if ev.Response != nil && ev.Response.Usage != nil {
				usage = Usage{
					InputTokens:  ev.Response.Usage.InputTokens,
					OutputTokens: ev.Response.Usage.OutputTokens,
					TotalTokens:  ev.Response.Usage.TotalTokens,
				}
				if usage.TotalTokens == 0 {
					usage.TotalTokens = usage.InputTokens + usage.OutputTokens
				}
			}
		}
		return nil
	})
	if streamErr != nil {
		return writeBedrockStreamErr(w, rc, started, streamErr)
	}

	ensureStarted()
	for idx := range openBlocks {
		writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": idx})
	}
	if nextBlockIdx == 0 {
		writeEventFrame(w, rc, "contentBlockStart", map[string]any{"contentBlockIndex": 0, "start": map[string]any{}})
		writeEventFrame(w, rc, "contentBlockDelta", map[string]any{"contentBlockIndex": 0, "delta": map[string]any{"text": ""}})
		writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": 0})
	}
	writeBedrockStreamTail(w, rc, finishReason, usage, start)
	return nil
}

func (h *Handler) streamBedrockConverseFromOpenAIMaaS(ctx context.Context, w http.ResponseWriter, route RouteTarget, genReq GenerateRequest, start time.Time) error {
	body, err := buildOpenAIChatPayloadFromIR(route, genReq, true)
	if err != nil {
		return validationErr("failed to encode Vertex OpenAI MaaS streaming request")
	}

	rc := http.NewResponseController(w)
	started := false
	nextBlockIdx := 0
	textBlockIdx := -1
	toolBlockByIdx := make(map[int]int)
	openBlocks := make(map[int]bool)
	finishReason := "end_turn"
	usage := Usage{}

	ensureStarted := func() {
		if started {
			return
		}
		started = true
		w.Header().Set("Content-Type", protocol.ContentTypeEventStream)
		w.Header().Set("X-Amzn-RequestId", uuid.NewString())
		w.WriteHeader(http.StatusOK)
		writeEventFrame(w, rc, "messageStart", map[string]any{"role": "assistant"})
	}

	streamErr := h.backend.StreamOpenAIMaaSChatCompletions(ctx, OpenAIMaaSRequest{
		ProjectID:    projectFromResource(route.ModelPath, h.cfg.ProjectID),
		Location:     route.Location,
		GeoResidency: route.GeoResidency,
		ModelName:    route.ModelName,
		Body:         body,
		ContentType:  "application/json",
	}, func(raw []byte) error {
		var chunk struct {
			Choices []struct {
				FinishReason string `json:"finish_reason"`
				Delta        struct {
					Content   string `json:"content"`
					ToolCalls []struct {
						Index    int    `json:"index"`
						ID       string `json:"id"`
						Function struct {
							Name      string `json:"name"`
							Arguments string `json:"arguments"`
						} `json:"function"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
			Usage *struct {
				PromptTokens     int `json:"prompt_tokens"`
				CompletionTokens int `json:"completion_tokens"`
				TotalTokens      int `json:"total_tokens"`
			} `json:"usage"`
		}
		if json.Unmarshal(raw, &chunk) != nil {
			return nil
		}
		if chunk.Usage != nil {
			usage = Usage{
				InputTokens:  chunk.Usage.PromptTokens,
				OutputTokens: chunk.Usage.CompletionTokens,
				TotalTokens:  chunk.Usage.TotalTokens,
			}
			if usage.TotalTokens == 0 {
				usage.TotalTokens = usage.InputTokens + usage.OutputTokens
			}
		}
		if len(chunk.Choices) == 0 {
			return nil
		}
		ch := chunk.Choices[0]
		if ch.Delta.Content != "" {
			ensureStarted()
			if textBlockIdx < 0 {
				textBlockIdx = nextBlockIdx
				nextBlockIdx++
				openBlocks[textBlockIdx] = true
				writeEventFrame(w, rc, "contentBlockStart", map[string]any{
					"contentBlockIndex": textBlockIdx,
					"start":             map[string]any{},
				})
			}
			writeEventFrame(w, rc, "contentBlockDelta", map[string]any{
				"contentBlockIndex": textBlockIdx,
				"delta":             map[string]any{"text": ch.Delta.Content},
			})
		}
		for _, tc := range ch.Delta.ToolCalls {
			ensureStarted()
			if textBlockIdx >= 0 && openBlocks[textBlockIdx] {
				writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": textBlockIdx})
				delete(openBlocks, textBlockIdx)
				textBlockIdx = -1
			}
			blkIdx, exists := toolBlockByIdx[tc.Index]
			if !exists {
				blkIdx = nextBlockIdx
				nextBlockIdx++
				toolBlockByIdx[tc.Index] = blkIdx
				openBlocks[blkIdx] = true
				finishReason = "tool_use"
				writeEventFrame(w, rc, "contentBlockStart", map[string]any{
					"contentBlockIndex": blkIdx,
					"start": map[string]any{
						"toolUse": map[string]any{
							"toolUseId": firstNonEmpty(tc.ID, DeterministicToolUseID(0, tc.Index, tc.Function.Name)),
							"name":      tc.Function.Name,
						},
					},
				})
			}
			if tc.Function.Arguments != "" {
				writeEventFrame(w, rc, "contentBlockDelta", map[string]any{
					"contentBlockIndex": blkIdx,
					"delta": map[string]any{
						"toolUse": map[string]any{"input": tc.Function.Arguments},
					},
				})
			}
		}
		if ch.FinishReason != "" {
			finishReason = bedrockStopReason(mapOpenAIFinishReasonToIR(ch.FinishReason, false))
		}
		return nil
	})
	if streamErr != nil {
		return writeBedrockStreamErr(w, rc, started, streamErr)
	}

	ensureStarted()
	for idx := range openBlocks {
		writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": idx})
	}
	if nextBlockIdx == 0 {
		writeEventFrame(w, rc, "contentBlockStart", map[string]any{"contentBlockIndex": 0, "start": map[string]any{}})
		writeEventFrame(w, rc, "contentBlockDelta", map[string]any{"contentBlockIndex": 0, "delta": map[string]any{"text": ""}})
		writeEventFrame(w, rc, "contentBlockStop", map[string]any{"contentBlockIndex": 0})
	}
	writeBedrockStreamTail(w, rc, finishReason, usage, start)
	return nil
}

func writeBedrockStreamErr(w http.ResponseWriter, rc *http.ResponseController, started bool, err error) error {
	if !started {
		return err
	}
	excPayload, _ := json.Marshal(map[string]any{"message": errmap.NormalizeDomainError(err).Message})
	_ = protocol.EncodeEventStreamMessage(w, protocol.NewExceptionMessage("internalServerException", "application/json", excPayload))
	_ = rc.Flush()
	return nil
}

func writeBedrockStreamTail(w http.ResponseWriter, rc *http.ResponseController, finishReason string, usage Usage, start time.Time) {
	if usage.TotalTokens == 0 {
		usage.TotalTokens = usage.InputTokens + usage.OutputTokens
	}
	writeEventFrame(w, rc, "messageStop", map[string]any{"stopReason": finishReason})
	latencyMs := max(int64(1), time.Since(start).Milliseconds())
	writeEventFrame(w, rc, "metadata", map[string]any{
		"usage": map[string]any{
			"inputTokens":  usage.InputTokens,
			"outputTokens": usage.OutputTokens,
			"totalTokens":  usage.TotalTokens,
		},
		"metrics": map[string]any{"latencyMs": latencyMs},
	})
}

func (h *Handler) handleBedrockInvoke(w http.ResponseWriter, r *http.Request, rawModelID string, stream bool) error {
	ctx := r.Context()
	opName := "InvokeModel"
	if stream {
		opName = "InvokeModelWithResponseStream"
	}
	route, err := h.resolveRouteForSurface(ctx, rawModelID, opName, false)
	if err != nil {
		return err
	}

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxInboundBodyBytes))
	if err != nil {
		return validationErr("failed to read Bedrock InvokeModel body")
	}
	var payload map[string]any
	if err := json.Unmarshal(rawBody, &payload); err != nil {
		return validationErr("invalid JSON in Bedrock InvokeModel request")
	}

	guardrailID := strings.TrimSpace(r.Header.Get("X-Amzn-Bedrock-GuardrailIdentifier"))
	if guardrailID != "" {
		if _, err := NormalizeGuardrailTemplate(h.cfg.ProjectID, h.cfg.Region, guardrailID); err != nil {
			return err
		}
	}

	// Embeddings branch (direct gemini-embedding-* or explicit MODEL_ROUTING_MAP embedding opt-in)
	if route.Mode == RouteVertexEmbed {
		if stream {
			return validationErr("streaming is not supported for embedding models")
		}
		setResolvedModelHeader(w, route)
		return h.handleBedrockEmbedInvoke(w, r, route, payload)
	}

	// Pre-prompt Model Armor evaluation runs uniformly BEFORE every route mode.
	promptText := extractPromptTextFromInvokePayload(payload)
	sanRes, err := EvaluatePrePrompt(ctx, h.cfg, h.backend, guardrailID, promptText)
	if err != nil {
		return err
	}
	if sanRes.Matched() {
		return validationErr(modelArmorBlockedMessage)
	}

	setResolvedModelHeader(w, route)

	switch route.Mode {
	case RouteAnthropicRawPredict:
		cloned := make(map[string]any, len(payload)+2)
		for k, v := range payload {
			cloned[k] = v
		}
		cloned["anthropic_version"] = vertexAnthropicVersion
		if _, hasMax := cloned["max_tokens"]; !hasMax {
			cloned["max_tokens"] = defaultAnthropicMaxTokens
		}
		if stream {
			cloned["stream"] = true
		} else {
			delete(cloned, "stream")
		}
		rewritten, _ := json.Marshal(cloned)

		if !stream {
			rawResp, err := h.backend.RawPredict(ctx, RawPredictRequest{
				TargetModelPath: route.ModelPath,
				Location:        route.Location,
				GeoResidency:    route.GeoResidency,
				Body:            rewritten,
				ContentType:     "application/json",
			})
			if err != nil {
				return err
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Amzn-RequestId", uuid.NewString())
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(rawResp.Body)
			return nil
		}

		rc := http.NewResponseController(w)
		started := false
		err := h.backend.StreamRawPredict(ctx, RawPredictRequest{
			TargetModelPath: route.ModelPath,
			Location:        route.Location,
			GeoResidency:    route.GeoResidency,
			Body:            rewritten,
			ContentType:     "application/json",
		}, func(chunk []byte) error {
			if !started {
				started = true
				w.Header().Set("Content-Type", protocol.ContentTypeEventStream)
				w.Header().Set("X-Amzn-RequestId", uuid.NewString())
				w.WriteHeader(http.StatusOK)
			}
			wrapped, _ := json.Marshal(map[string]any{"bytes": base64.StdEncoding.EncodeToString(chunk)})
			_ = protocol.EncodeEventStreamMessage(w, protocol.NewEventMessage("chunk", "application/json", wrapped))
			_ = rc.Flush()
			return nil
		})
		if err != nil {
			return writeBedrockStreamErr(w, rc, started, err)
		}
		return nil

	case RouteOpenAIResponses:
		genReq := buildGenerateRequestFromInvokePayload(route, payload)
		body, err := buildOpenAIResponsesPayloadFromIR(route, genReq, stream)
		if err != nil {
			return validationErr("failed to encode Vertex OpenAI Responses invoke payload")
		}
		req := OpenAIResponsesRequest{
			ProjectID:    projectFromResource(route.ModelPath, h.cfg.ProjectID),
			Location:     route.Location,
			GeoResidency: route.GeoResidency,
			ModelName:    route.ModelName,
			Body:         body,
			ContentType:  "application/json",
		}
		if !stream {
			rawResp, err := h.backend.OpenAIResponses(ctx, req)
			if err != nil {
				return err
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Amzn-RequestId", uuid.NewString())
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(rawResp.Body)
			return nil
		}
		rc := http.NewResponseController(w)
		started := false
		err = h.backend.StreamOpenAIResponses(ctx, req, func(chunk []byte) error {
			if !started {
				started = true
				w.Header().Set("Content-Type", protocol.ContentTypeEventStream)
				w.Header().Set("X-Amzn-RequestId", uuid.NewString())
				w.WriteHeader(http.StatusOK)
			}
			wrapped, _ := json.Marshal(map[string]any{"bytes": base64.StdEncoding.EncodeToString(chunk)})
			_ = protocol.EncodeEventStreamMessage(w, protocol.NewEventMessage("chunk", "application/json", wrapped))
			_ = rc.Flush()
			return nil
		})
		if err != nil {
			return writeBedrockStreamErr(w, rc, started, err)
		}
		return nil

	case RouteOpenAIMaaS:
		genReq := buildGenerateRequestFromInvokePayload(route, payload)
		body, err := buildOpenAIChatPayloadFromIR(route, genReq, stream)
		if err != nil {
			return validationErr("failed to encode Vertex OpenAI MaaS invoke payload")
		}
		req := OpenAIMaaSRequest{
			ProjectID:    projectFromResource(route.ModelPath, h.cfg.ProjectID),
			Location:     route.Location,
			GeoResidency: route.GeoResidency,
			ModelName:    route.ModelName,
			Body:         body,
			ContentType:  "application/json",
		}
		if !stream {
			rawResp, err := h.backend.OpenAIMaaSChatCompletions(ctx, req)
			if err != nil {
				return err
			}
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Amzn-RequestId", uuid.NewString())
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(rawResp.Body)
			return nil
		}
		rc := http.NewResponseController(w)
		started := false
		err = h.backend.StreamOpenAIMaaSChatCompletions(ctx, req, func(chunk []byte) error {
			if !started {
				started = true
				w.Header().Set("Content-Type", protocol.ContentTypeEventStream)
				w.Header().Set("X-Amzn-RequestId", uuid.NewString())
				w.WriteHeader(http.StatusOK)
			}
			wrapped, _ := json.Marshal(map[string]any{"bytes": base64.StdEncoding.EncodeToString(chunk)})
			_ = protocol.EncodeEventStreamMessage(w, protocol.NewEventMessage("chunk", "application/json", wrapped))
			_ = rc.Flush()
			return nil
		})
		if err != nil {
			return writeBedrockStreamErr(w, rc, started, err)
		}
		return nil

	case RouteGeminiGenerate:
		genReq := buildGenerateRequestFromInvokePayload(route, payload)
		if !stream {
			resp, err := h.backend.GenerateContent(ctx, genReq)
			if err != nil {
				return err
			}
			var textOut strings.Builder
			for _, p := range resp.Parts {
				textOut.WriteString(p.Text)
			}
			if strings.Contains(strings.ToLower(route.SourceModel), "claude") {
				writeJSONResponse(w, http.StatusOK, map[string]any{
					"id":          "msg_" + uuid.NewString()[:12],
					"type":        "message",
					"role":        "assistant",
					"model":       route.SourceModel,
					"content":     []map[string]any{{"type": "text", "text": textOut.String()}},
					"stop_reason": bedrockAnthropicStopReason(resp.FinishReason),
					"usage": map[string]any{
						"input_tokens":  resp.Usage.InputTokens,
						"output_tokens": resp.Usage.OutputTokens,
					},
				}, map[string]string{"X-Amzn-RequestId": uuid.NewString()})
				return nil
			}
			writeJSONResponse(w, http.StatusOK, map[string]any{
				"results": []map[string]any{{"outputText": textOut.String(), "tokenCount": resp.Usage.OutputTokens}},
			}, map[string]string{"X-Amzn-RequestId": uuid.NewString()})
			return nil
		}

		rc := http.NewResponseController(w)
		started := false
		err = h.backend.StreamGenerateContent(ctx, genReq, func(chunk StreamChunk) error {
			if !started {
				started = true
				w.Header().Set("Content-Type", protocol.ContentTypeEventStream)
				w.Header().Set("X-Amzn-RequestId", uuid.NewString())
				w.WriteHeader(http.StatusOK)
			}
			if chunk.DeltaText != "" {
				inner, _ := json.Marshal(map[string]any{
					"type":  "content_block_delta",
					"index": 0,
					"delta": map[string]any{"type": "text_delta", "text": chunk.DeltaText},
				})
				wrapped, _ := json.Marshal(map[string]any{"bytes": base64.StdEncoding.EncodeToString(inner)})
				_ = protocol.EncodeEventStreamMessage(w, protocol.NewEventMessage("chunk", "application/json", wrapped))
				_ = rc.Flush()
			}
			if chunk.Done {
				inTok, outTok := 0, 0
				if chunk.Usage != nil {
					inTok = chunk.Usage.InputTokens
					outTok = chunk.Usage.OutputTokens
				}
				inner, _ := json.Marshal(map[string]any{
					"type":  "message_stop",
					"usage": map[string]any{"input_tokens": inTok, "output_tokens": outTok},
				})
				wrapped, _ := json.Marshal(map[string]any{"bytes": base64.StdEncoding.EncodeToString(inner)})
				_ = protocol.EncodeEventStreamMessage(w, protocol.NewEventMessage("chunk", "application/json", wrapped))
				_ = rc.Flush()
			}
			return nil
		})
		if err != nil {
			return writeBedrockStreamErr(w, rc, started, err)
		}
		return nil

	default:
		return validationErr(fmt.Sprintf("unsupported route mode %q for Bedrock InvokeModel", route.Mode))
	}
}

func (h *Handler) handleBedrockEmbedInvoke(w http.ResponseWriter, r *http.Request, route RouteTarget, payload map[string]any) error {
	var inputs []string
	if s, ok := payload["inputText"].(string); ok && s != "" {
		inputs = []string{s}
	} else if texts, ok := payload["texts"].([]any); ok {
		for _, item := range texts {
			if s, ok := item.(string); ok {
				inputs = append(inputs, s)
			}
		}
	}
	if len(inputs) == 0 {
		return validationErr("embedding inputText or texts is required")
	}
	dims := DefaultEmbeddingDimensions(route.SourceModel)
	if rawDims, exists := payload["dimensions"]; exists && rawDims != nil {
		d, ok := rawDims.(float64)
		if !ok || math.IsNaN(d) || math.IsInf(d, 0) || math.Trunc(d) != d || d < 1 || d > 4096 {
			return validationErr("dimensions must be between 1 and 4096")
		}
		dims = int(d)
	}
	resp, err := h.backend.PredictEmbeddings(r.Context(), EmbedRequest{
		TargetModelPath:      route.ModelPath,
		Location:             route.Location,
		GeoResidency:         route.GeoResidency,
		Inputs:               inputs,
		OutputDimensionality: dims,
	})
	if err != nil {
		return err
	}
	if strings.Contains(strings.ToLower(route.SourceModel), "cohere") {
		writeJSONResponse(w, http.StatusOK, map[string]any{
			"id":         uuid.NewString(),
			"embeddings": resp.Embeddings,
		}, map[string]string{"X-Amzn-RequestId": uuid.NewString()})
		return nil
	}
	var vec []float64
	if len(resp.Embeddings) > 0 {
		vec = resp.Embeddings[0]
	}
	writeJSONResponse(w, http.StatusOK, map[string]any{
		"embedding":           vec,
		"inputTextTokenCount": resp.TotalTokens,
	}, map[string]string{"X-Amzn-RequestId": uuid.NewString()})
	return nil
}

func (h *Handler) handleBedrockApplyGuardrail(w http.ResponseWriter, r *http.Request, rawGuardrailID string) error {
	decodedID := rawGuardrailID
	if u, err := url.PathUnescape(rawGuardrailID); err == nil {
		decodedID = u
	}
	templatePath, err := NormalizeGuardrailTemplate(h.cfg.ProjectID, h.cfg.Region, decodedID)
	if err != nil {
		return err
	}
	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxInboundBodyBytes))
	if err != nil {
		return validationErr("failed to read ApplyGuardrail request body")
	}
	var req struct {
		Source  string `json:"source"`
		Content []struct {
			Text *struct {
				Text string `json:"text"`
			} `json:"text,omitempty"`
		} `json:"content"`
	}
	if err := json.Unmarshal(rawBody, &req); err != nil {
		return validationErr("invalid JSON in ApplyGuardrail request")
	}
	var buf strings.Builder
	for _, c := range req.Content {
		if c.Text != nil && c.Text.Text != "" {
			if buf.Len() > 0 {
				buf.WriteByte('\n')
			}
			buf.WriteString(c.Text.Text)
		}
	}
	var sanRes *SanitizeResult
	if strings.EqualFold(req.Source, "OUTPUT") {
		sanRes, err = h.backend.SanitizeModelResponse(r.Context(), SanitizeRequest{
			TemplatePath: templatePath,
			Text:         buf.String(),
		})
	} else {
		sanRes, err = h.backend.SanitizeUserPrompt(r.Context(), SanitizeRequest{
			TemplatePath: templatePath,
			Text:         buf.String(),
		})
	}
	if err != nil {
		return err
	}
	action := "NONE"
	outputs := []map[string]any{}
	if sanRes.Matched() {
		action = "GUARDRAIL_INTERVENED"
		outputs = append(outputs, map[string]any{"text": modelArmorBlockedMessage})
	}
	writeJSONResponse(w, http.StatusOK, map[string]any{
		"usage": map[string]any{
			"topicPolicyUnits":                1,
			"contentPolicyUnits":              1,
			"wordPolicyUnits":                 1,
			"sensitiveInformationPolicyUnits": 1,
			"contextualGroundingPolicyUnits":  0,
		},
		"action":  action,
		"outputs": outputs,
		"assessments": []map[string]any{
			{
				"modelArmor": map[string]any{
					"filterMatchState": sanRes.FilterMatchState,
				},
			},
		},
	}, map[string]string{"X-Amzn-RequestId": uuid.NewString()})
	return nil
}

func writeEventFrame(w http.ResponseWriter, rc *http.ResponseController, eventType string, payload any) {
	raw, _ := json.Marshal(payload)
	_ = protocol.EncodeEventStreamMessage(w, protocol.NewEventMessage(eventType, "application/json", raw))
	_ = rc.Flush()
}

func bedrockStopReason(irReason string) string {
	switch irReason {
	case "tool_use":
		return "tool_use"
	case "max_tokens":
		return "max_tokens"
	case "content_filter":
		return "content_filtered"
	default:
		return "end_turn"
	}
}

func bedrockAnthropicStopReason(irReason string) string {
	switch irReason {
	case "tool_use":
		return "tool_use"
	case "max_tokens":
		return "max_tokens"
	default:
		return "end_turn"
	}
}

func extractPromptTextFromInvokePayload(payload map[string]any) string {
	var buf strings.Builder
	if p, ok := payload["prompt"].(string); ok {
		buf.WriteString(p)
	}
	if p, ok := payload["inputText"].(string); ok {
		buf.WriteString(p)
	}
	if msgs, ok := payload["messages"].([]any); ok {
		for _, item := range msgs {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if s, ok := m["content"].(string); ok {
				if buf.Len() > 0 {
					buf.WriteByte('\n')
				}
				buf.WriteString(s)
			} else if arr, ok := m["content"].([]any); ok {
				for _, part := range arr {
					if pm, ok := part.(map[string]any); ok {
						if txt, ok := pm["text"].(string); ok {
							if buf.Len() > 0 {
								buf.WriteByte('\n')
							}
							buf.WriteString(txt)
						}
					}
				}
			}
		}
	}
	return buf.String()
}

func buildGenerateRequestFromInvokePayload(route RouteTarget, payload map[string]any) GenerateRequest {
	req := GenerateRequest{
		TargetModelPath: route.ModelPath,
		Location:        route.Location,
		GeoResidency:    route.GeoResidency,
	}
	if sys, ok := payload["system"].(string); ok {
		req.SystemPrompt = sys
	}
	if maxTok, ok := payload["max_tokens"].(float64); ok && int(maxTok) > 0 {
		v := int(maxTok)
		req.Config.MaxTokens = &v
	}
	if temp, ok := payload["temperature"].(float64); ok {
		req.Config.Temperature = &temp
	}
	if topP, ok := payload["top_p"].(float64); ok {
		req.Config.TopP = &topP
	}
	if msgs, ok := payload["messages"].([]any); ok {
		for _, item := range msgs {
			m, ok := item.(map[string]any)
			if !ok {
				continue
			}
			role, _ := m["role"].(string)
			if role == "" {
				role = "user"
			}
			var parts []Part
			switch c := m["content"].(type) {
			case string:
				parts = append(parts, Part{Text: c})
			case []any:
				for _, p := range c {
					if pm, ok := p.(map[string]any); ok {
						if txt, ok := pm["text"].(string); ok {
							parts = append(parts, Part{Text: txt})
						}
					}
				}
			}
			req.Messages = append(req.Messages, Message{Role: role, Parts: parts})
		}
	}
	if len(req.Messages) == 0 {
		txt := extractPromptTextFromInvokePayload(payload)
		req.Messages = []Message{{Role: "user", Parts: []Part{{Text: txt}}}}
	}
	return req
}
