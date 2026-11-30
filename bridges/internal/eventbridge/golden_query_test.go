package eventbridge

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

type ebQueryVectorFile struct {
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

func TestGoldenEventBridgePatternVectors(t *testing.T) {
	p := filepath.Join("..", "..", "..", "conformance", "vectors", "queries", "sns-eventbridge-pattern.golden.json")
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		t.Skipf("golden vector file %s not yet generated", p)
		return
	}
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	var vf ebQueryVectorFile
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
		if vec.SubMode != "eb-pattern" {
			continue
		}
		executed++
		t.Run(vec.ID, func(t *testing.T) {
			var patStr string
			if rawPat, ok := vec.Input["pattern"]; ok {
				switch tv := rawPat.(type) {
				case string:
					patStr = tv
				default:
					b, _ := json.Marshal(tv)
					patStr = string(b)
				}
			} else if rawPat, ok := vec.Input["eventPattern"]; ok {
				switch tv := rawPat.(type) {
				case string:
					patStr = tv
				default:
					b, _ := json.Marshal(tv)
					patStr = string(b)
				}
			}

			cp, err := ParseAndValidatePattern(patStr)
			if vec.Expected.Status >= 400 {
				if err == nil {
					t.Fatalf("expected ParseAndValidatePattern error for status %d", vec.Expected.Status)
				}
				return
			}
			if err != nil {
				t.Fatalf("ParseAndValidatePattern: %v", err)
			}

			var evStr string
			if rawEv, ok := vec.Input["event"]; ok {
				switch tv := rawEv.(type) {
				case string:
					evStr = tv
				default:
					b, _ := json.Marshal(tv)
					evStr = string(b)
				}
			}

			got, err := cp.MatchJSON(evStr)
			if err != nil {
				t.Fatalf("MatchJSON: %v", err)
			}
			if vec.Expected.Matched != nil && got != *vec.Expected.Matched {
				t.Fatalf("MatchJSON = %v, want %v", got, *vec.Expected.Matched)
			}
		})
	}
	if executed == 0 {
		t.Log("no eb-pattern vectors present in sns-eventbridge-pattern.golden.json")
	}
}
