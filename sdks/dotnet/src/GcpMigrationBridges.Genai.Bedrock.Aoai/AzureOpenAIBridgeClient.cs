using System.Text;
using System.Text.Json;
using GcpMigrationBridges.Core;
using Google.GenAI;

namespace GcpMigrationBridges.Genai.Bedrock.Aoai;

public sealed class AzureOpenAIBridgeClient : BridgeClient<Client>, IDisposable
{
    private readonly string _projectId;
    private readonly string _region;
    private readonly string _modelArmorTemplate;
    private readonly bool _modelArmorEnabled;
    private readonly IReadOnlyDictionary<string, string> _routingMap;
    private readonly IGenAiTransport _transport;
    private int _disposed;

    public AzureOpenAIBridgeClient(
        Client? nativeClient = null,
        string projectId = "e2e-project",
        string region = "us-central1",
        string modelArmorTemplate = "",
        bool modelArmorEnabled = true,
        IReadOnlyDictionary<string, string>? routingMap = null,
        IGenAiTransport? transport = null,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
        : base(nativeClient ?? new Client(apiKey: "offline-stage2-placeholder"), schemaMode, boundAuditActor)
    {
        _projectId = string.IsNullOrWhiteSpace(projectId) ? "e2e-project" : projectId;
        _region = string.IsNullOrWhiteSpace(region) ? "us-central1" : region;
        _modelArmorTemplate = modelArmorTemplate;
        _modelArmorEnabled = modelArmorEnabled;
        _routingMap = routingMap ?? new Dictionary<string, string>();
        _transport = transport ?? new InMemoryGenAiTransport();
    }

    public new AzureOpenAIBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new AzureOpenAIBridgeClient(
            NativeClient,
            _projectId,
            _region,
            _modelArmorTemplate,
            _modelArmorEnabled,
            _routingMap,
            _transport,
            SchemaMode,
            actor);
    }

    private Dictionary<string, string> OutgoingHeaders(string srcOp)
    {
        var audit = BuildAuditHeaders(new AuditHeaderOptions { SrcOp = srcOp });
        var headers = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["X-Bridge-Schema-Mode"] = SchemaMode.ToWireValue(),
        };
        if (!string.IsNullOrEmpty(audit.RequestReason))
        {
            headers["X-Goog-Request-Reason"] = audit.RequestReason;
        }
        if (EffectiveAuditActor is { OidcToken.Length: > 0 } actor)
        {
            headers["Authorization"] = $"Bearer {actor.OidcToken}";
        }
        return headers;
    }

    private static Exception MapAoaiError(Exception ex)
    {
        if (ex is GenAiBridgeException) return ex;
        if (ex.Message.Contains("429", StringComparison.Ordinal) ||
            ex.Message.Contains("RESOURCE_EXHAUSTED", StringComparison.Ordinal))
        {
            return new RateLimitException(ex.Message);
        }
        return ex;
    }

    private static string ExtractPromptText(IReadOnlyList<Dictionary<string, object?>> messages)
    {
        var parts = new List<string>();
        foreach (var msg in messages)
        {
            if (!msg.TryGetValue("content", out var raw) || raw is null) continue;
            if (raw is string s)
            {
                parts.Add(s);
            }
            else
            {
                foreach (var item in BedrockRuntimeBridgeClient.AsDictList(raw))
                {
                    if (item.TryGetValue("text", out var txt) && txt is string itemText)
                    {
                        parts.Add(itemText);
                    }
                }
            }
        }
        return string.Join("\n", parts);
    }

    private static List<Dictionary<string, object?>>? SanitizeAoaiTools(IReadOnlyList<Dictionary<string, object?>>? tools)
    {
        if (tools is null || tools.Count == 0) return null;
        var cleaned = new List<Dictionary<string, object?>>(tools.Count);
        foreach (var t in tools)
        {
            if (t.TryGetValue("function", out var fnObj) &&
                BedrockRuntimeBridgeClient.AsDict(fnObj) is { } fn &&
                fn.TryGetValue("parameters", out var paramVal))
            {
                var cleanedFn = new Dictionary<string, object?>(fn, StringComparer.Ordinal)
                {
                    ["parameters"] = GenAiRouting.NormalizeToolSchema(paramVal),
                };
                var cleanedTool = new Dictionary<string, object?>(t, StringComparer.Ordinal)
                {
                    ["function"] = cleanedFn,
                };
                cleaned.Add(cleanedTool);
            }
            else
            {
                cleaned.Add(new Dictionary<string, object?>(t, StringComparer.Ordinal));
            }
        }
        return cleaned;
    }

    private void EnforcePromptArmor(string promptText, IReadOnlyDictionary<string, string> headers)
    {
        if (string.IsNullOrEmpty(_modelArmorTemplate) && !_modelArmorEnabled) return;
        var tmpl = ModelArmorGuardrail.ResolveTemplate(_projectId, _region, _modelArmorTemplate, null);
        SanitizationResult san;
        try
        {
            san = _transport.SanitizeUserPrompt(tmpl, promptText, headers);
        }
        catch (Exception ex)
        {
            throw MapAoaiError(ex);
        }
        if (san.Matched)
        {
            throw new ContentFilterException();
        }
    }

    public Dictionary<string, object?> ChatCompletions(
        string model,
        IReadOnlyList<Dictionary<string, object?>> messages,
        Dictionary<string, object?>? responseFormat = null,
        IReadOnlyList<Dictionary<string, object?>>? tools = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (messages.Count == 0)
        {
            throw new ValidationException("messages must contain at least one message");
        }
        var headers = OutgoingHeaders("aoai.ChatCompletionsCreate");
        EnforcePromptArmor(ExtractPromptText(messages), headers);

        var target = GenAiRouting.ResolveModelTarget(model, _projectId, _region, _routingMap, forceGeminiTranslation: true);
        var genCfg = new Dictionary<string, object?>();
        if (responseFormat is not null && responseFormat.TryGetValue("type", out var rfTypeObj))
        {
            var rfType = rfTypeObj?.ToString();
            if (string.Equals(rfType, "json_object", StringComparison.Ordinal))
            {
                genCfg["responseMimeType"] = "application/json";
            }
            else if (string.Equals(rfType, "json_schema", StringComparison.Ordinal))
            {
                genCfg["responseMimeType"] = "application/json";
                if (responseFormat.TryGetValue("json_schema", out var jsObj) &&
                    BedrockRuntimeBridgeClient.AsDict(jsObj) is { } js &&
                    js.TryGetValue("schema", out var schemaObj) &&
                    schemaObj is not null)
                {
                    genCfg["responseSchema"] = GenAiRouting.NormalizeToolSchema(schemaObj);
                }
            }
        }

        var payload = new Dictionary<string, object?>
        {
            ["contents"] = messages,
            ["generationConfig"] = genCfg,
        };
        var cleanedTools = SanitizeAoaiTools(tools);
        if (cleanedTools is not null)
        {
            payload["tools"] = cleanedTools;
        }

        Dictionary<string, object?> resp;
        try
        {
            resp = _transport.GenerateContent(target.ResourcePath, payload, headers);
        }
        catch (Exception ex)
        {
            throw MapAoaiError(ex);
        }

        var textSb = new StringBuilder();
        var toolCalls = new List<Dictionary<string, object?>>();
        var cands = resp.TryGetValue("candidates", out var candsObj) ? BedrockRuntimeBridgeClient.AsDictList(candsObj) : [];
        if (cands.Count > 0 &&
            cands[0].TryGetValue("content", out var contObj) &&
            BedrockRuntimeBridgeClient.AsDict(contObj) is { } cont &&
            cont.TryGetValue("parts", out var partsObj))
        {
            var parts = BedrockRuntimeBridgeClient.AsDictList(partsObj);
            for (int i = 0; i < parts.Count; i++)
            {
                var p = parts[i];
                if (p.TryGetValue("text", out var txt) && txt is string s)
                {
                    textSb.Append(s);
                }
                else if (p.TryGetValue("functionCall", out var fcObj) && BedrockRuntimeBridgeClient.AsDict(fcObj) is { } fc)
                {
                    var fn = fc.TryGetValue("name", out var n) ? n?.ToString() ?? "fn" : "fn";
                    if (string.IsNullOrEmpty(fn)) fn = "fn";
                    var existing = fc.TryGetValue("id", out var id) ? id?.ToString() ?? "" : "";
                    var args = fc.TryGetValue("args", out var argsObj) && argsObj is not null
                        ? argsObj
                        : new Dictionary<string, object?>();
                    toolCalls.Add(new Dictionary<string, object?>
                    {
                        ["id"] = GenAiRouting.DeterministicToolUseId(0, i, fn, existing),
                        ["type"] = "function",
                        ["function"] = new Dictionary<string, object?>
                        {
                            ["name"] = fn,
                            ["arguments"] = JsonSerializer.Serialize(args),
                        },
                    });
                }
            }
        }

        var um = resp.TryGetValue("usageMetadata", out var umObj) ? BedrockRuntimeBridgeClient.AsDict(umObj) : null;
        var inTok = BedrockRuntimeBridgeClient.ReadInt(um, "promptTokenCount");
        var outTok = BedrockRuntimeBridgeClient.ReadInt(um, "candidatesTokenCount");
        var totalTok = BedrockRuntimeBridgeClient.ReadInt(um, "totalTokenCount");
        if (totalTok == 0)
        {
            totalTok = inTok + outTok;
        }

        var textOut = textSb.ToString();
        var msgObj = new Dictionary<string, object?>
        {
            ["role"] = "assistant",
            ["content"] = (!string.IsNullOrEmpty(textOut) || toolCalls.Count == 0) ? textOut : null,
        };
        if (toolCalls.Count > 0)
        {
            msgObj["tool_calls"] = toolCalls;
        }

        return new Dictionary<string, object?>
        {
            ["id"] = "chatcmpl-bridge",
            ["object"] = "chat.completion",
            ["created"] = DateTimeOffset.UtcNow.ToUnixTimeSeconds(),
            ["model"] = model,
            ["choices"] = new List<Dictionary<string, object?>>
            {
                new()
                {
                    ["index"] = 0,
                    ["message"] = msgObj,
                    ["finish_reason"] = toolCalls.Count > 0 ? "tool_calls" : "stop",
                },
            },
            ["usage"] = new Dictionary<string, object?>
            {
                ["prompt_tokens"] = inTok,
                ["completion_tokens"] = outTok,
                ["total_tokens"] = totalTok,
            },
        };
    }

    public List<Dictionary<string, object?>> ChatCompletionsStream(
        string model,
        IReadOnlyList<Dictionary<string, object?>> messages,
        bool includeUsage = false)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (messages.Count == 0)
        {
            throw new ValidationException("messages must contain at least one message");
        }
        var headers = OutgoingHeaders("aoai.ChatCompletionsCreate");
        EnforcePromptArmor(ExtractPromptText(messages), headers);
        var target = GenAiRouting.ResolveModelTarget(model, _projectId, _region, _routingMap, forceGeminiTranslation: true);
        List<Dictionary<string, object?>> chunks;
        try
        {
            chunks = _transport.StreamGenerateContent(
                target.ResourcePath,
                new Dictionary<string, object?>
                {
                    ["contents"] = messages,
                    ["generationConfig"] = new Dictionary<string, object?>(),
                },
                headers);
        }
        catch (Exception ex)
        {
            throw MapAoaiError(ex);
        }

        var created = DateTimeOffset.UtcNow.ToUnixTimeSeconds();
        var sse = new List<Dictionary<string, object?>>
        {
            new()
            {
                ["id"] = "chatcmpl-bridge",
                ["object"] = "chat.completion.chunk",
                ["created"] = created,
                ["model"] = model,
                ["choices"] = new List<Dictionary<string, object?>>
                {
                    new()
                    {
                        ["index"] = 0,
                        ["delta"] = new Dictionary<string, object?> { ["role"] = "assistant" },
                        ["finish_reason"] = null,
                    },
                },
            },
        };

        int inTok = 0;
        int outTok = 0;
        foreach (var chunk in chunks)
        {
            var cands = chunk.TryGetValue("candidates", out var candsObj) ? BedrockRuntimeBridgeClient.AsDictList(candsObj) : [];
            if (cands.Count > 0 &&
                cands[0].TryGetValue("content", out var contObj) &&
                BedrockRuntimeBridgeClient.AsDict(contObj) is { } cont &&
                cont.TryGetValue("parts", out var partsObj))
            {
                foreach (var p in BedrockRuntimeBridgeClient.AsDictList(partsObj))
                {
                    if (p.TryGetValue("text", out var txt) && txt is string s)
                    {
                        sse.Add(new Dictionary<string, object?>
                        {
                            ["id"] = "chatcmpl-bridge",
                            ["object"] = "chat.completion.chunk",
                            ["created"] = created,
                            ["model"] = model,
                            ["choices"] = new List<Dictionary<string, object?>>
                            {
                                new()
                                {
                                    ["index"] = 0,
                                    ["delta"] = new Dictionary<string, object?> { ["content"] = s },
                                    ["finish_reason"] = null,
                                },
                            },
                        });
                    }
                }
            }
            if (chunk.TryGetValue("usageMetadata", out var umObj) && BedrockRuntimeBridgeClient.AsDict(umObj) is { } um)
            {
                if (um.ContainsKey("promptTokenCount")) inTok = BedrockRuntimeBridgeClient.ReadInt(um, "promptTokenCount");
                if (um.ContainsKey("candidatesTokenCount")) outTok = BedrockRuntimeBridgeClient.ReadInt(um, "candidatesTokenCount");
            }
        }

        sse.Add(new Dictionary<string, object?>
        {
            ["id"] = "chatcmpl-bridge",
            ["object"] = "chat.completion.chunk",
            ["created"] = created,
            ["model"] = model,
            ["choices"] = new List<Dictionary<string, object?>>
            {
                new()
                {
                    ["index"] = 0,
                    ["delta"] = new Dictionary<string, object?>(),
                    ["finish_reason"] = "stop",
                },
            },
        });
        if (includeUsage)
        {
            sse.Add(new Dictionary<string, object?>
            {
                ["id"] = "chatcmpl-bridge",
                ["object"] = "chat.completion.chunk",
                ["created"] = created,
                ["model"] = model,
                ["choices"] = new List<Dictionary<string, object?>>(),
                ["usage"] = new Dictionary<string, object?>
                {
                    ["prompt_tokens"] = inTok,
                    ["completion_tokens"] = outTok,
                    ["total_tokens"] = inTok + outTok,
                },
            });
        }
        sse.Add(new Dictionary<string, object?> { ["done"] = true, ["sse_terminal"] = "[DONE]" });
        return sse;
    }

    public Dictionary<string, object?> Responses(
        string model,
        string input,
        string? instructions = null,
        IReadOnlyList<Dictionary<string, object?>>? tools = null,
        Dictionary<string, object?>? text = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (string.IsNullOrEmpty(input))
        {
            throw new ValidationException("input must not be empty");
        }
        var headers = OutgoingHeaders("aoai.ResponsesCreate");
        var promptParts = new List<string>();
        if (!string.IsNullOrEmpty(instructions)) promptParts.Add(instructions);
        promptParts.Add(input);
        EnforcePromptArmor(string.Join("\n", promptParts), headers);

        var target = GenAiRouting.ResolveModelTarget(model, _projectId, _region, _routingMap, forceGeminiTranslation: true);
        var genCfg = new Dictionary<string, object?>();
        if (text is not null &&
            text.TryGetValue("format", out var fmtObj) &&
            BedrockRuntimeBridgeClient.AsDict(fmtObj) is { } fmt &&
            fmt.TryGetValue("type", out var fmtType) &&
            string.Equals(fmtType?.ToString(), "json_schema", StringComparison.Ordinal) &&
            fmt.TryGetValue("schema", out var schemaObj) &&
            schemaObj is not null)
        {
            genCfg["responseMimeType"] = "application/json";
            genCfg["responseSchema"] = GenAiRouting.NormalizeToolSchema(schemaObj);
        }

        var payload = new Dictionary<string, object?>
        {
            ["contents"] = promptParts.Select(p => new Dictionary<string, object?>
            {
                ["role"] = "user",
                ["parts"] = new List<Dictionary<string, object?>> { new() { ["text"] = p } },
            }).ToList(),
            ["generationConfig"] = genCfg,
        };
        var cleanedTools = SanitizeAoaiTools(tools);
        if (cleanedTools is not null)
        {
            payload["tools"] = cleanedTools;
        }

        Dictionary<string, object?> resp;
        try
        {
            resp = _transport.GenerateContent(target.ResourcePath, payload, headers);
        }
        catch (Exception ex)
        {
            throw MapAoaiError(ex);
        }

        var outSb = new StringBuilder();
        var cands = resp.TryGetValue("candidates", out var candsObj) ? BedrockRuntimeBridgeClient.AsDictList(candsObj) : [];
        if (cands.Count > 0 &&
            cands[0].TryGetValue("content", out var contObj) &&
            BedrockRuntimeBridgeClient.AsDict(contObj) is { } cont &&
            cont.TryGetValue("parts", out var partsObj))
        {
            foreach (var p in BedrockRuntimeBridgeClient.AsDictList(partsObj))
            {
                if (p.TryGetValue("text", out var t) && t is string s)
                {
                    outSb.Append(s);
                }
            }
        }
        var um = resp.TryGetValue("usageMetadata", out var umObj) ? BedrockRuntimeBridgeClient.AsDict(umObj) : null;
        var inTok = BedrockRuntimeBridgeClient.ReadInt(um, "promptTokenCount");
        var outTok = BedrockRuntimeBridgeClient.ReadInt(um, "candidatesTokenCount");
        var totalTok = BedrockRuntimeBridgeClient.ReadInt(um, "totalTokenCount");
        if (totalTok == 0)
        {
            totalTok = inTok + outTok;
        }

        return new Dictionary<string, object?>
        {
            ["id"] = "resp-bridge",
            ["object"] = "response",
            ["status"] = "completed",
            ["model"] = model,
            ["output"] = new List<Dictionary<string, object?>>
            {
                new()
                {
                    ["type"] = "message",
                    ["role"] = "assistant",
                    ["content"] = new List<Dictionary<string, object?>>
                    {
                        new() { ["type"] = "output_text", ["text"] = outSb.ToString() },
                    },
                },
            },
            ["usage"] = new Dictionary<string, object?>
            {
                ["input_tokens"] = inTok,
                ["output_tokens"] = outTok,
                ["total_tokens"] = totalTok,
            },
        };
    }

    public Dictionary<string, object?> Embeddings(string model, IReadOnlyList<string> inputs, int? dimensions = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (inputs.Count == 0 || inputs.Any(string.IsNullOrEmpty))
        {
            throw new ValidationException("input must contain at least one non-empty string");
        }
        var headers = OutgoingHeaders("aoai.EmbeddingsCreate");
        var dims = GenAiRouting.ResolveEmbeddingDimensions(model, dimensions);
        var target = GenAiRouting.ResolveModelTarget(model, _projectId, _region, _routingMap);
        Dictionary<string, object?> pred;
        try
        {
            pred = _transport.PredictEmbeddings(target.ResourcePath, inputs, dims, headers);
        }
        catch (Exception ex)
        {
            throw MapAoaiError(ex);
        }
        var data = new List<Dictionary<string, object?>>();
        int totalTokens = 0;
        var preds = pred.TryGetValue("predictions", out var predsObj) ? BedrockRuntimeBridgeClient.AsDictList(predsObj) : [];
        for (int i = 0; i < preds.Count; i++)
        {
            if (preds[i].TryGetValue("embeddings", out var embObj) && BedrockRuntimeBridgeClient.AsDict(embObj) is { } emb)
            {
                data.Add(new Dictionary<string, object?>
                {
                    ["object"] = "embedding",
                    ["index"] = i,
                    ["embedding"] = emb.TryGetValue("values", out var vals) ? vals : null,
                });
                int tok = 0;
                if (emb.TryGetValue("statistics", out var statsObj) && BedrockRuntimeBridgeClient.AsDict(statsObj) is { } stats)
                {
                    tok = BedrockRuntimeBridgeClient.ReadInt(stats, "token_count");
                }
                if (tok == 0) tok = 4;
                totalTokens += tok;
            }
        }
        return new Dictionary<string, object?>
        {
            ["object"] = "list",
            ["data"] = data,
            ["model"] = model,
            ["usage"] = new Dictionary<string, object?>
            {
                ["prompt_tokens"] = totalTokens,
                ["total_tokens"] = totalTokens,
            },
        };
    }

    public void Dispose()
    {
        Interlocked.Exchange(ref _disposed, 1);
    }
}
