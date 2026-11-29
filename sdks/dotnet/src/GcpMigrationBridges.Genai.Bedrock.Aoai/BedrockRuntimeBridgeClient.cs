using System.Text;
using System.Text.Json;
using GcpMigrationBridges.Core;
using Google.GenAI;

namespace GcpMigrationBridges.Genai.Bedrock.Aoai;

public sealed class BedrockRuntimeBridgeClient : BridgeClient<Client>, IDisposable
{
    private readonly string _projectId;
    private readonly string _region;
    private readonly string _modelArmorTemplate;
    private readonly bool _modelArmorEnabled;
    private readonly bool _modelArmorScanOutput;
    private readonly IReadOnlyDictionary<string, string> _routingMap;
    private readonly bool _forceGeminiTranslation;
    private readonly IGenAiTransport _transport;
    private int _disposed;

    public BedrockRuntimeBridgeClient(
        Client? nativeClient = null,
        string projectId = "e2e-project",
        string region = "us-central1",
        string modelArmorTemplate = "",
        bool modelArmorEnabled = true,
        bool modelArmorScanOutput = false,
        IReadOnlyDictionary<string, string>? routingMap = null,
        bool forceGeminiTranslation = false,
        IGenAiTransport? transport = null,
        SchemaMode schemaMode = SchemaMode.BilingualNative,
        AuditActor? boundAuditActor = null)
        : base(nativeClient ?? new Client(apiKey: "offline-stage2-placeholder"), schemaMode, boundAuditActor)
    {
        _projectId = string.IsNullOrWhiteSpace(projectId) ? "e2e-project" : projectId;
        _region = string.IsNullOrWhiteSpace(region) ? "us-central1" : region;
        _modelArmorTemplate = modelArmorTemplate;
        _modelArmorEnabled = modelArmorEnabled;
        _modelArmorScanOutput = modelArmorScanOutput;
        _routingMap = routingMap ?? new Dictionary<string, string>();
        _forceGeminiTranslation = forceGeminiTranslation;
        _transport = transport ?? new InMemoryGenAiTransport();
    }

    public new BedrockRuntimeBridgeClient ForAuditActor(AuditActor actor)
    {
        ArgumentNullException.ThrowIfNull(actor);
        return new BedrockRuntimeBridgeClient(
            NativeClient,
            _projectId,
            _region,
            _modelArmorTemplate,
            _modelArmorEnabled,
            _modelArmorScanOutput,
            _routingMap,
            _forceGeminiTranslation,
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

    private bool ShouldRunGuardrail(string? guardrailId)
    {
        if (!string.IsNullOrEmpty(guardrailId))
        {
            ModelArmorGuardrail.ValidateGuardrailIdentifier(guardrailId);
            return true;
        }
        return !string.IsNullOrEmpty(_modelArmorTemplate) || _modelArmorEnabled;
    }

    private static Exception MapVertexError(Exception ex)
    {
        if (ex is GenAiBridgeException) return ex;
        if (ex.Message.Contains("429", StringComparison.Ordinal) ||
            ex.Message.Contains("RESOURCE_EXHAUSTED", StringComparison.Ordinal))
        {
            return new ThrottlingException(ex.Message);
        }
        return ex;
    }

    internal static IDictionary<string, object?>? AsDict(object? raw) =>
        raw as IDictionary<string, object?>;

    internal static List<IDictionary<string, object?>> AsDictList(object? raw)
    {
        var list = new List<IDictionary<string, object?>>();
        if (raw is IEnumerable<Dictionary<string, object?>> dicts)
        {
            foreach (var d in dicts) list.Add(d);
            return list;
        }
        if (raw is System.Collections.IEnumerable seq && raw is not string)
        {
            foreach (var item in seq)
            {
                if (item is IDictionary<string, object?> d) list.Add(d);
            }
        }
        return list;
    }

    internal static int ReadInt(IDictionary<string, object?>? map, string key)
    {
        if (map is null || !map.TryGetValue(key, out var val) || val is null) return 0;
        return val switch
        {
            int i => i,
            long l => (int)l,
            double d => (int)d,
            float f => (int)f,
            decimal dec => (int)dec,
            JsonElement je when je.ValueKind == JsonValueKind.Number && je.TryGetInt32(out var ji) => ji,
            IConvertible conv => Convert.ToInt32(conv, System.Globalization.CultureInfo.InvariantCulture),
            _ => 0,
        };
    }

    internal static string? ReadString(object? val) => val switch
    {
        string s => s,
        JsonElement je when je.ValueKind == JsonValueKind.String => je.GetString(),
        _ => null,
    };

    private static Dictionary<string, object?>? SanitizeToolConfig(Dictionary<string, object?>? toolConfig)
    {
        if (toolConfig is null) return null;
        if (!toolConfig.TryGetValue("tools", out var rawTools)) return toolConfig;
        var tools = AsDictList(rawTools);
        var cleaned = new List<Dictionary<string, object?>>(tools.Count);
        foreach (var t in tools)
        {
            if (t.TryGetValue("toolSpec", out var specObj) && AsDict(specObj) is { } spec)
            {
                if (spec.TryGetValue("inputSchema", out var inSchemaObj) &&
                    AsDict(inSchemaObj) is { } inSchema &&
                    inSchema.TryGetValue("json", out var jsonVal))
                {
                    var cleanedSpec = new Dictionary<string, object?>(spec, StringComparer.Ordinal)
                    {
                        ["inputSchema"] = new Dictionary<string, object?>
                        {
                            ["json"] = GenAiRouting.NormalizeToolSchema(jsonVal),
                        },
                    };
                    var cleanedTool = new Dictionary<string, object?>(t, StringComparer.Ordinal)
                    {
                        ["toolSpec"] = cleanedSpec,
                    };
                    cleaned.Add(cleanedTool);
                    continue;
                }
            }
            cleaned.Add(new Dictionary<string, object?>(t, StringComparer.Ordinal));
        }
        var outCfg = new Dictionary<string, object?>(toolConfig, StringComparer.Ordinal)
        {
            ["tools"] = cleaned,
        };
        return outCfg;
    }

    private static string ExtractPromptText(IReadOnlyList<Dictionary<string, object?>> messages)
    {
        var parts = new List<string>();
        foreach (var msg in messages)
        {
            if (msg.TryGetValue("content", out var raw))
            {
                foreach (var b in AsDictList(raw))
                {
                    if (b.TryGetValue("text", out var txt) && txt is string s)
                    {
                        parts.Add(s);
                    }
                }
            }
        }
        return string.Join("\n", parts);
    }

    public Dictionary<string, object?> Converse(
        string modelId,
        IReadOnlyList<Dictionary<string, object?>> messages,
        Dictionary<string, object?>? toolConfig = null,
        string? guardrailIdentifier = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (messages.Count == 0)
        {
            throw new ValidationException("messages must contain at least one message");
        }
        var headers = OutgoingHeaders("bedrock.Converse");
        if (ShouldRunGuardrail(guardrailIdentifier))
        {
            var tmpl = ModelArmorGuardrail.ResolveTemplate(_projectId, _region, _modelArmorTemplate, guardrailIdentifier);
            SanitizationResult san;
            try
            {
                san = _transport.SanitizeUserPrompt(tmpl, ExtractPromptText(messages), headers);
            }
            catch (Exception ex)
            {
                throw MapVertexError(ex);
            }
            if (san.Matched)
            {
                return new Dictionary<string, object?>
                {
                    ["output"] = new Dictionary<string, object?>
                    {
                        ["message"] = new Dictionary<string, object?>
                        {
                            ["role"] = "assistant",
                            ["content"] = new List<Dictionary<string, object?>>
                            {
                                new() { ["text"] = "Request blocked by Google Cloud Model Armor guardrail policy." },
                            },
                        },
                    },
                    ["stopReason"] = "guardrail_intervened",
                    ["usage"] = new Dictionary<string, object?> { ["inputTokens"] = 0, ["outputTokens"] = 0, ["totalTokens"] = 0 },
                };
            }
        }

        var target = GenAiRouting.ResolveModelTarget(modelId, _projectId, _region, _routingMap, _forceGeminiTranslation);
        var payload = new Dictionary<string, object?>
        {
            ["contents"] = messages,
            ["generationConfig"] = new Dictionary<string, object?>(),
        };
        var cleanedTools = SanitizeToolConfig(toolConfig);
        if (cleanedTools is not null && cleanedTools.TryGetValue("tools", out var toolsVal))
        {
            payload["tools"] = toolsVal;
        }

        Dictionary<string, object?> resp;
        try
        {
            resp = _transport.GenerateContent(target.ResourcePath, payload, headers);
        }
        catch (Exception ex)
        {
            throw MapVertexError(ex);
        }

        var outContent = new List<Dictionary<string, object?>>();
        var stopReason = "end_turn";
        var cands = resp.TryGetValue("candidates", out var candsObj) ? AsDictList(candsObj) : [];
        if (cands.Count > 0 &&
            cands[0].TryGetValue("content", out var contObj) &&
            AsDict(contObj) is { } cont &&
            cont.TryGetValue("parts", out var partsObj))
        {
            var parts = AsDictList(partsObj);
            for (int i = 0; i < parts.Count; i++)
            {
                var p = parts[i];
                if (p.TryGetValue("text", out var txt) && txt is string s)
                {
                    outContent.Add(new Dictionary<string, object?> { ["text"] = s });
                }
                else if (p.TryGetValue("functionCall", out var fcObj) && AsDict(fcObj) is { } fc)
                {
                    var fn = fc.TryGetValue("name", out var n) ? n?.ToString() ?? "tool" : "tool";
                    if (string.IsNullOrEmpty(fn)) fn = "tool";
                    var existing = fc.TryGetValue("id", out var id) ? id?.ToString() ?? "" : "";
                    outContent.Add(new Dictionary<string, object?>
                    {
                        ["toolUse"] = new Dictionary<string, object?>
                        {
                            ["toolUseId"] = GenAiRouting.DeterministicToolUseId(0, i, fn, existing),
                            ["name"] = fn,
                            ["input"] = fc.TryGetValue("args", out var args) && args is not null ? args : new Dictionary<string, object?>(),
                        },
                    });
                    stopReason = "tool_use";
                }
            }
        }

        if (_modelArmorScanOutput)
        {
            var tmpl = ModelArmorGuardrail.ResolveTemplate(_projectId, _region, _modelArmorTemplate, guardrailIdentifier);
            var outTxt = string.Join("\n", outContent
                .Select(c => c.TryGetValue("text", out var t) && t is string s ? s : string.Empty)
                .Where(s => !string.IsNullOrEmpty(s)));
            SanitizationResult outSan;
            try
            {
                outSan = _transport.SanitizeModelResponse(tmpl, outTxt, headers);
            }
            catch (Exception ex)
            {
                throw MapVertexError(ex);
            }
            if (outSan.Matched)
            {
                return new Dictionary<string, object?>
                {
                    ["output"] = new Dictionary<string, object?>
                    {
                        ["message"] = new Dictionary<string, object?>
                        {
                            ["role"] = "assistant",
                            ["content"] = new List<Dictionary<string, object?>>
                            {
                                new() { ["text"] = "Response blocked by Google Cloud Model Armor guardrail policy." },
                            },
                        },
                    },
                    ["stopReason"] = "guardrail_intervened",
                    ["usage"] = new Dictionary<string, object?> { ["inputTokens"] = 0, ["outputTokens"] = 0, ["totalTokens"] = 0 },
                    ["metrics"] = new Dictionary<string, object?> { ["latencyMs"] = 1 },
                };
            }
        }

        var um = resp.TryGetValue("usageMetadata", out var umObj) ? AsDict(umObj) : null;
        var inTok = ReadInt(um, "promptTokenCount");
        var outTok = ReadInt(um, "candidatesTokenCount");
        var totalTok = ReadInt(um, "totalTokenCount");
        if (totalTok == 0)
        {
            totalTok = inTok + outTok;
        }

        var result = new Dictionary<string, object?>
        {
            ["output"] = new Dictionary<string, object?>
            {
                ["message"] = new Dictionary<string, object?>
                {
                    ["role"] = "assistant",
                    ["content"] = outContent,
                },
            },
            ["stopReason"] = stopReason,
            ["usage"] = new Dictionary<string, object?>
            {
                ["inputTokens"] = inTok,
                ["outputTokens"] = outTok,
                ["totalTokens"] = totalTok,
            },
            ["metrics"] = new Dictionary<string, object?> { ["latencyMs"] = 5 },
        };
        if (SchemaMode == SchemaMode.StrictEnvelope)
        {
            result["_bridgeMeta"] = new Dictionary<string, object?>
            {
                ["targetResource"] = target.ResourcePath,
                ["schemaMode"] = SchemaMode.ToWireValue(),
            };
        }
        return result;
    }

    public List<Dictionary<string, object?>> ConverseStream(
        string modelId,
        IReadOnlyList<Dictionary<string, object?>> messages,
        string? guardrailIdentifier = null,
        Dictionary<string, object?>? toolConfig = null)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        if (messages.Count == 0)
        {
            throw new ValidationException("messages must contain at least one message");
        }
        var headers = OutgoingHeaders("bedrock.ConverseStream");
        var events = new List<Dictionary<string, object?>>();
        if (ShouldRunGuardrail(guardrailIdentifier))
        {
            var tmpl = ModelArmorGuardrail.ResolveTemplate(_projectId, _region, _modelArmorTemplate, guardrailIdentifier);
            SanitizationResult san;
            try
            {
                san = _transport.SanitizeUserPrompt(tmpl, ExtractPromptText(messages), headers);
            }
            catch (Exception ex)
            {
                throw MapVertexError(ex);
            }
            if (san.Matched)
            {
                events.Add(new() { ["messageStart"] = new Dictionary<string, object?> { ["role"] = "assistant" } });
                events.Add(new() { ["contentBlockStart"] = new Dictionary<string, object?> { ["contentBlockIndex"] = 0, ["start"] = new Dictionary<string, object?>() } });
                events.Add(new()
                {
                    ["contentBlockDelta"] = new Dictionary<string, object?>
                    {
                        ["contentBlockIndex"] = 0,
                        ["delta"] = new Dictionary<string, object?> { ["text"] = "Request blocked by Google Cloud Model Armor guardrail policy." },
                    },
                });
                events.Add(new() { ["contentBlockStop"] = new Dictionary<string, object?> { ["contentBlockIndex"] = 0 } });
                events.Add(new() { ["messageStop"] = new Dictionary<string, object?> { ["stopReason"] = "guardrail_intervened" } });
                events.Add(new()
                {
                    ["metadata"] = new Dictionary<string, object?>
                    {
                        ["usage"] = new Dictionary<string, object?> { ["inputTokens"] = 0, ["outputTokens"] = 0, ["totalTokens"] = 0 },
                        ["metrics"] = new Dictionary<string, object?> { ["latencyMs"] = 1 },
                    },
                });
                return events;
            }
        }

        var target = GenAiRouting.ResolveModelTarget(modelId, _projectId, _region, _routingMap, _forceGeminiTranslation);
        var streamPayload = new Dictionary<string, object?>
        {
            ["contents"] = messages,
            ["generationConfig"] = new Dictionary<string, object?>(),
        };
        var cleanedTools = SanitizeToolConfig(toolConfig);
        if (cleanedTools is not null && cleanedTools.TryGetValue("tools", out var toolsVal))
        {
            streamPayload["tools"] = toolsVal;
        }
        List<Dictionary<string, object?>> chunks;
        try
        {
            chunks = _transport.StreamGenerateContent(target.ResourcePath, streamPayload, headers);
        }
        catch (Exception ex)
        {
            throw MapVertexError(ex);
        }

        events.Add(new() { ["messageStart"] = new Dictionary<string, object?> { ["role"] = "assistant" } });
        events.Add(new() { ["contentBlockStart"] = new Dictionary<string, object?> { ["contentBlockIndex"] = 0, ["start"] = new Dictionary<string, object?>() } });
        int inTok = 0;
        int outTok = 0;
        var stopReason = "end_turn";
        foreach (var chunk in chunks)
        {
            var cands = chunk.TryGetValue("candidates", out var candsObj) ? AsDictList(candsObj) : [];
            if (cands.Count > 0 &&
                cands[0].TryGetValue("content", out var contObj) &&
                AsDict(contObj) is { } cont &&
                cont.TryGetValue("parts", out var partsObj))
            {
                var parts = AsDictList(partsObj);
                for (int i = 0; i < parts.Count; i++)
                {
                    var p = parts[i];
                    if (p.TryGetValue("text", out var txt) && txt is string s)
                    {
                        events.Add(new()
                        {
                            ["contentBlockDelta"] = new Dictionary<string, object?>
                            {
                                ["contentBlockIndex"] = 0,
                                ["delta"] = new Dictionary<string, object?> { ["text"] = s },
                            },
                        });
                    }
                    else if (p.TryGetValue("functionCall", out var fcObj) && AsDict(fcObj) is { } fc)
                    {
                        var fn = fc.TryGetValue("name", out var n) ? n?.ToString() ?? "tool" : "tool";
                        if (string.IsNullOrEmpty(fn)) fn = "tool";
                        var existing = fc.TryGetValue("id", out var id) ? id?.ToString() ?? "" : "";
                        var args = fc.TryGetValue("args", out var argsObj) && argsObj is not null ? argsObj : new Dictionary<string, object?>();
                        events.Add(new()
                        {
                            ["contentBlockDelta"] = new Dictionary<string, object?>
                            {
                                ["contentBlockIndex"] = 0,
                                ["delta"] = new Dictionary<string, object?>
                                {
                                    ["toolUse"] = new Dictionary<string, object?>
                                    {
                                        ["toolUseId"] = GenAiRouting.DeterministicToolUseId(0, i, fn, existing),
                                        ["name"] = fn,
                                        ["input"] = JsonSerializer.Serialize(args),
                                    },
                                },
                            },
                        });
                        stopReason = "tool_use";
                    }
                }
            }
            if (chunk.TryGetValue("usageMetadata", out var umObj) && AsDict(umObj) is { } um)
            {
                if (um.ContainsKey("promptTokenCount")) inTok = ReadInt(um, "promptTokenCount");
                if (um.ContainsKey("candidatesTokenCount")) outTok = ReadInt(um, "candidatesTokenCount");
            }
        }
        events.Add(new() { ["contentBlockStop"] = new Dictionary<string, object?> { ["contentBlockIndex"] = 0 } });
        events.Add(new() { ["messageStop"] = new Dictionary<string, object?> { ["stopReason"] = stopReason } });
        events.Add(new()
        {
            ["metadata"] = new Dictionary<string, object?>
            {
                ["usage"] = new Dictionary<string, object?>
                {
                    ["inputTokens"] = inTok,
                    ["outputTokens"] = outTok,
                    ["totalTokens"] = inTok + outTok,
                },
                ["metrics"] = new Dictionary<string, object?> { ["latencyMs"] = 5 },
            },
        });
        return events;
    }

    public Dictionary<string, object?> InvokeModel(string modelId, string jsonBody)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        var parsed = JsonSerializer.Deserialize<Dictionary<string, object?>>(jsonBody)
            ?? throw new ValidationException("InvokeModel body must be a JSON object");
        var headers = OutgoingHeaders("bedrock.InvokeModel");
        var target = GenAiRouting.ResolveModelTarget(modelId, _projectId, _region, _routingMap, _forceGeminiTranslation);

        if (string.Equals(target.EndpointMode, "predict", StringComparison.Ordinal))
        {
            var texts = new List<string>();
            if (parsed.TryGetValue("inputText", out var inTextObj) && ReadString(inTextObj) is { } inText)
            {
                texts.Add(inText);
            }
            else if (parsed.TryGetValue("texts", out var textsObj))
            {
                if (ReadString(textsObj) is { } singleText)
                {
                    texts.Add(singleText);
                }
                else if (textsObj is JsonElement je && je.ValueKind == JsonValueKind.Array)
                {
                    foreach (var el in je.EnumerateArray())
                    {
                        texts.Add(el.ValueKind == JsonValueKind.String ? el.GetString() ?? string.Empty : el.ToString());
                    }
                }
                else if (textsObj is System.Collections.IEnumerable seq && textsObj is not string)
                {
                    foreach (var item in seq)
                    {
                        texts.Add(item?.ToString() ?? string.Empty);
                    }
                }
            }
            if (texts.Count == 0)
            {
                texts.Add(string.Empty);
            }
            int? dimsArg = parsed.ContainsKey("dimensions") ? ReadInt(parsed, "dimensions") : null;
            if (dimsArg == 0) dimsArg = null;
            var dims = GenAiRouting.ResolveEmbeddingDimensions(modelId, dimsArg);
            Dictionary<string, object?> emb;
            try
            {
                emb = _transport.PredictEmbeddings(target.ResourcePath, texts, dims, headers);
            }
            catch (Exception ex)
            {
                throw MapVertexError(ex);
            }
            object? vec = new List<double>();
            int tokCount = 0;
            var preds = emb.TryGetValue("predictions", out var predsObj) ? AsDictList(predsObj) : [];
            if (preds.Count > 0 && preds[0].TryGetValue("embeddings", out var embObj) && AsDict(embObj) is { } embMap)
            {
                if (embMap.TryGetValue("values", out var valsObj) && valsObj is not null)
                {
                    vec = valsObj;
                }
                if (embMap.TryGetValue("statistics", out var statsObj) && AsDict(statsObj) is { } stats)
                {
                    tokCount = ReadInt(stats, "token_count");
                }
                if (tokCount == 0) tokCount = 4;
            }
            return new Dictionary<string, object?>
            {
                ["embedding"] = vec,
                ["inputTextTokenCount"] = tokCount,
            };
        }

        var rewritten = GenAiRouting.RewriteAnthropicVersion(parsed);
        Dictionary<string, object?> resp;
        try
        {
            resp = _transport.GenerateContent(target.ResourcePath, rewritten, headers);
        }
        catch (Exception ex)
        {
            throw MapVertexError(ex);
        }
        var textSb = new StringBuilder();
        var cands = resp.TryGetValue("candidates", out var candsObj) ? AsDictList(candsObj) : [];
        if (cands.Count > 0 &&
            cands[0].TryGetValue("content", out var contObj) &&
            AsDict(contObj) is { } cont &&
            cont.TryGetValue("parts", out var partsObj))
        {
            foreach (var part in AsDictList(partsObj))
            {
                if (part.TryGetValue("text", out var txt) && txt is string s)
                {
                    textSb.Append(s);
                }
            }
        }
        var um = resp.TryGetValue("usageMetadata", out var umObj) ? AsDict(umObj) : null;
        var inTok = ReadInt(um, "promptTokenCount");
        var outTok = ReadInt(um, "candidatesTokenCount");
        return new Dictionary<string, object?>
        {
            ["id"] = "msg_bridge",
            ["type"] = "message",
            ["role"] = "assistant",
            ["content"] = new List<Dictionary<string, object?>>
            {
                new() { ["type"] = "text", ["text"] = textSb.ToString() },
            },
            ["model"] = target.ModelId,
            ["stop_reason"] = "end_turn",
            ["usage"] = new Dictionary<string, object?>
            {
                ["input_tokens"] = inTok,
                ["output_tokens"] = outTok,
            },
            ["_vertexPayload"] = rewritten,
        };
    }

    public List<Dictionary<string, object?>> InvokeModelWithResponseStream(string modelId, string jsonBody)
    {
        var res = InvokeModel(modelId, jsonBody);
        var txt = string.Empty;
        if (res.TryGetValue("content", out var contentObj))
        {
            var content = AsDictList(contentObj);
            if (content.Count > 0 && content[0].TryGetValue("text", out var t) && t is string s)
            {
                txt = s;
            }
        }
        var jsonPayload = JsonSerializer.Serialize(new Dictionary<string, object?>
        {
            ["type"] = "content_block_delta",
            ["delta"] = new Dictionary<string, object?>
            {
                ["type"] = "text_delta",
                ["text"] = txt,
            },
        });
        var chunk = Convert.ToBase64String(Encoding.UTF8.GetBytes(jsonPayload));
        return [new Dictionary<string, object?> { ["chunk"] = new Dictionary<string, object?> { ["bytes"] = chunk } }];
    }

    public Dictionary<string, object?> ApplyGuardrail(string guardrailIdentifier, string source, IReadOnlyList<string> texts)
    {
        ObjectDisposedException.ThrowIf(_disposed != 0, this);
        ModelArmorGuardrail.ValidateGuardrailIdentifier(guardrailIdentifier);
        var headers = OutgoingHeaders("bedrock.ApplyGuardrail");
        var tmpl = ModelArmorGuardrail.ResolveTemplate(_projectId, _region, _modelArmorTemplate, guardrailIdentifier);
        var joined = string.Join("\n", texts);
        SanitizationResult res;
        try
        {
            res = string.Equals(source, "OUTPUT", StringComparison.OrdinalIgnoreCase)
                ? _transport.SanitizeModelResponse(tmpl, joined, headers)
                : _transport.SanitizeUserPrompt(tmpl, joined, headers);
        }
        catch (Exception ex)
        {
            throw MapVertexError(ex);
        }
        return new Dictionary<string, object?>
        {
            ["action"] = res.Matched ? "GUARDRAIL_INTERVENED" : "NONE",
            ["template"] = tmpl,
        };
    }

    public void Dispose()
    {
        Interlocked.Exchange(ref _disposed, 1);
    }
}
