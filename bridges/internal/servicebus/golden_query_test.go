package servicebus

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
)

type sbQueryVectorFile struct {
	SchemaVersion string `json:"schemaVersion"`
	Vectors       []struct {
		ID                 string         `json:"id"`
		DSL                string         `json:"dsl"`
		SubMode            string         `json:"subMode"`
		StrictModeExpected bool           `json:"strictModeExpected"`
		Input              map[string]any `json:"input"`
		Expected           struct {
			Status  int            `json:"status"`
			Matched *bool          `json:"matched"`
			Result  map[string]any `json:"result"`
		} `json:"expected"`
	} `json:"vectors"`
}

func buildSBMessageFromInput(raw map[string]any) Message {
	msgMap := raw
	if sub, ok := raw["message"].(map[string]any); ok {
		msgMap = sub
	}
	msg := Message{
		AppProperties: make(map[string]any),
	}
	if id, ok := msgMap["messageId"].(string); ok {
		msg.MessageID = id
		msg.Properties.MessageId = id
	}
	if ct, ok := msgMap["contentType"].(string); ok {
		msg.ContentType = ct
		msg.Properties.ContentType = ct
	}
	if propsRaw, ok := msgMap["properties"].(map[string]any); ok {
		b, _ := json.Marshal(propsRaw)
		_ = json.Unmarshal(b, &msg.Properties)
		if msg.MessageID == "" {
			msg.MessageID = msg.Properties.MessageId
		}
		if msg.ContentType == "" {
			msg.ContentType = msg.Properties.ContentType
		}
	}
	if ap, ok := msgMap["appProperties"].(map[string]any); ok {
		for k, v := range ap {
			msg.AppProperties[k] = v
		}
	}
	if ap, ok := msgMap["userProperties"].(map[string]any); ok {
		for k, v := range ap {
			msg.AppProperties[k] = v
		}
	}
	if attrs, ok := msgMap["attributes"].(map[string]any); ok {
		msg.Attributes = make(map[string]string, len(attrs))
		for k, v := range attrs {
			if s, ok := v.(string); ok {
				msg.Attributes[k] = s
			}
		}
	}
	return msg
}

func TestGoldenServiceBusFilterVectors(t *testing.T) {
	p := filepath.Join("..", "..", "..", "conformance", "vectors", "queries", "servicebus-eventgrid-filter.golden.json")
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		t.Skipf("golden vector file %s not yet generated", p)
		return
	}
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	var vf sbQueryVectorFile
	if err := json.Unmarshal(raw, &vf); err != nil {
		t.Fatalf("unmarshal %s: %v", p, err)
	}
	if vf.SchemaVersion != "bridge.query.vector.v1" {
		t.Fatalf("schemaVersion = %q, want bridge.query.vector.v1", vf.SchemaVersion)
	}
	if len(vf.Vectors) == 0 {
		t.Fatal("expected non-empty vectors")
	}

	executed := 0
	for _, vec := range vf.Vectors {
		if vec.SubMode != "sb-sql" && vec.SubMode != "sb-corr" && vec.SubMode != "sb-action" {
			continue
		}
		executed++
		t.Run(vec.ID, func(t *testing.T) {
			msg := buildSBMessageFromInput(vec.Input)

			switch vec.SubMode {
			case "sb-sql":
				sqlExpr, _ := vec.Input["sqlExpression"].(string)
				if sqlExpr == "" {
					sqlExpr, _ = vec.Input["sqlFilter"].(string)
				}
				if sqlExpr == "" {
					sqlExpr, _ = vec.Input["filter"].(string)
				}
				rule := RuleMeta{FilterType: RuleFilterSql, SqlFilter: sqlExpr}
				got := MatchesRule(rule, msg)
				if vec.Expected.Matched != nil && got != *vec.Expected.Matched {
					t.Fatalf("MatchesRule(%q) = %v, want %v", sqlExpr, got, *vec.Expected.Matched)
				}
				if compiled := CompileSQLFilterToPubSub(sqlExpr); compiled != "" {
					if len(compiled) > 256 {
						t.Fatalf("compiled filter exceeded 256 bytes: %d", len(compiled))
					}
					_, psAttrs, _ := encodeMessageToPubSub(msg, codec.SchemaModeBilingualNative)
					psMatch, perr := evalSBPubSubFilter(compiled, psAttrs)
					if perr != nil {
						t.Fatalf("evalSBPubSubFilter(%q): %v", compiled, perr)
					}
					if got && !psMatch {
						t.Fatalf("soundness violation: MatchesRule=true but PubSub=%v (%q)", psMatch, compiled)
					}
				}
				if action, _ := vec.Input["action"].(string); action != "" && got {
					updated, aerr := ApplySQLRuleAction(action, msg)
					if aerr != nil {
						t.Fatalf("ApplySQLRuleAction(%q): %v", action, aerr)
					}
					for k, wantV := range vec.Expected.Result {
						if !reflect.DeepEqual(updated.AppProperties[k], wantV) {
							t.Fatalf("action result[%q] = %#v, want %#v", k, updated.AppProperties[k], wantV)
						}
					}
				}

			case "sb-corr":
				b, _ := json.Marshal(vec.Input["correlationFilter"])
				var cf CorrelationFilter
				if err := json.Unmarshal(b, &cf); err != nil {
					t.Fatalf("unmarshal correlationFilter: %v", err)
				}
				rule := RuleMeta{FilterType: RuleFilterCorrelation, Correlation: &cf}
				got := MatchesRule(rule, msg)
				if vec.Expected.Matched != nil && got != *vec.Expected.Matched {
					t.Fatalf("MatchesRule(corr) = %v, want %v", got, *vec.Expected.Matched)
				}
				if compiled := CompileCorrelationFilter(&cf); compiled != "" {
					if len(compiled) > 256 {
						t.Fatalf("compiled correlation filter exceeded 256 bytes: %d", len(compiled))
					}
					_, psAttrs, _ := encodeMessageToPubSub(msg, codec.SchemaModeBilingualNative)
					psMatch, perr := evalSBPubSubFilter(compiled, psAttrs)
					if perr != nil {
						t.Fatalf("evalSBPubSubFilter(%q): %v", compiled, perr)
					}
					if got && !psMatch {
						t.Fatalf("correlation soundness violation: MatchesRule=true but PubSub=%v (%q)", psMatch, compiled)
					}
				}

			case "sb-action":
				action, _ := vec.Input["action"].(string)
				updated, aerr := ApplySQLRuleAction(action, msg)
				if vec.Expected.Status >= 400 {
					if aerr == nil {
						t.Fatalf("expected error for status %d", vec.Expected.Status)
					}
					return
				}
				if aerr != nil {
					t.Fatalf("ApplySQLRuleAction(%q): %v", action, aerr)
				}
				for k, wantV := range vec.Expected.Result {
					if !reflect.DeepEqual(updated.AppProperties[k], wantV) {
						t.Fatalf("action result[%q] = %#v, want %#v", k, updated.AppProperties[k], wantV)
					}
				}
			}
		})
	}
	if executed == 0 {
		t.Log("no sb-sql/sb-corr/sb-action vectors present in servicebus-eventgrid-filter.golden.json")
	}
}
