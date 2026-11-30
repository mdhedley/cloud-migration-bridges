package sqssns

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

type snsQueryVectorFile struct {
	SchemaVersion string `json:"schemaVersion"`
	Vectors       []struct {
		ID                 string         `json:"id"`
		DSL                string         `json:"dsl"`
		SubMode            string         `json:"subMode"`
		StrictModeExpected bool           `json:"strictModeExpected"`
		Input              map[string]any `json:"input"`
		Expected           struct {
			Status  int   `json:"status"`
			Matched *bool `json:"matched"`
		} `json:"expected"`
	} `json:"vectors"`
}

func TestGoldenSNSPatternVectors(t *testing.T) {
	p := filepath.Join("..", "..", "..", "conformance", "vectors", "queries", "sns-eventbridge-pattern.golden.json")
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		t.Skipf("golden vector file %s not yet generated", p)
		return
	}
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	var vf snsQueryVectorFile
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
		if vec.SubMode != "sns-filter" {
			continue
		}
		executed++
		t.Run(vec.ID, func(t *testing.T) {
			var policyStr string
			if rawPol, ok := vec.Input["policy"]; ok {
				switch tv := rawPol.(type) {
				case string:
					policyStr = tv
				default:
					b, _ := json.Marshal(tv)
					policyStr = string(b)
				}
			} else if rawPol, ok := vec.Input["filterPolicy"]; ok {
				switch tv := rawPol.(type) {
				case string:
					policyStr = tv
				default:
					b, _ := json.Marshal(tv)
					policyStr = string(b)
				}
			}

			scope, _ := vec.Input["scope"].(string)
			if scope == "" {
				scope, _ = vec.Input["filterPolicyScope"].(string)
			}
			if scope == "" {
				scope = "MessageAttributes"
			}

			fp, err := ParseFilterPolicy(policyStr, scope)
			if vec.Expected.Status >= 400 {
				if err == nil {
					t.Fatalf("expected ParseFilterPolicy error for status %d", vec.Expected.Status)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseFilterPolicy: %v", err)
			}

			var bodyStr string
			if bRaw, ok := vec.Input["messageBody"]; ok {
				switch tv := bRaw.(type) {
				case string:
					bodyStr = tv
				default:
					b, _ := json.Marshal(tv)
					bodyStr = string(b)
				}
			} else if bRaw, ok := vec.Input["body"]; ok {
				switch tv := bRaw.(type) {
				case string:
					bodyStr = tv
				default:
					b, _ := json.Marshal(tv)
					bodyStr = string(b)
				}
			}

			attrs := map[string]MessageAttribute{}
			attrSource := vec.Input["messageAttributes"]
			if attrSource == nil {
				attrSource = vec.Input["attributes"]
			}
			if rawAttrs, ok := attrSource.(map[string]any); ok {
				for k, v := range rawAttrs {
					switch tv := v.(type) {
					case map[string]any:
						dt, _ := tv["DataType"].(string)
						if dt == "" {
							dt, _ = tv["Type"].(string)
						}
						if dt == "" {
							dt = "String"
						}
						sv, _ := tv["StringValue"].(string)
						if sv == "" && tv["Value"] != nil {
							sv = fmt.Sprint(tv["Value"])
						}
						attrs[k] = MessageAttribute{DataType: dt, StringValue: sv}
					case string:
						attrs[k] = MessageAttribute{DataType: "String", StringValue: tv}
					default:
						attrs[k] = MessageAttribute{DataType: "Number", StringValue: fmt.Sprint(tv)}
					}
				}
			}

			got := fp.Match(bodyStr, attrs)
			if vec.Expected.Matched != nil && got != *vec.Expected.Matched {
				t.Fatalf("fp.Match = %v, want %v", got, *vec.Expected.Matched)
			}

			if compiled, ok := CompilePubSubFilter(policyStr, scope); ok {
				if len(compiled) > maxPubSubFilterBytes {
					t.Fatalf("compiled filter exceeded %d bytes: %d", maxPubSubFilterBytes, len(compiled))
				}
				psMatch, perr := evalPubSubFilter(compiled, EncodePubSubAttributes(attrs))
				if perr != nil {
					t.Fatalf("evalPubSubFilter(%q): %v", compiled, perr)
				}
				if got && !psMatch {
					t.Fatalf("soundness violation: fp.Match=true but PubSub=%v (%q)", psMatch, compiled)
				}
			}
		})
	}
	if executed == 0 {
		t.Log("no sns-filter vectors present in sns-eventbridge-pattern.golden.json")
	}
}
