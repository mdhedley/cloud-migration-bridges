package eventgrid

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEventGridCompileToPubSubFilter256ByteGuard(t *testing.T) {
	// Exceeding 256 bytes returns "" so the bridge evaluates full SubscriptionFilter.
	longType := strings.Repeat("a", 260)
	if got := CompileToPubSubFilter(&SubscriptionFilter{
		IncludedEventTypes: []string{longType},
	}); got != "" {
		t.Fatalf("CompileToPubSubFilter(>256B) = %q, want \"\"", got)
	}

	// "All" in IncludedEventTypes must not restrict ce-type.
	gotAll := CompileToPubSubFilter(&SubscriptionFilter{
		IncludedEventTypes:     []string{"All"},
		SubjectBeginsWith:      "/orders/",
		IsSubjectCaseSensitive: true,
	})
	if strings.Contains(gotAll, "ce-type") || !strings.Contains(gotAll, `hasPrefix(attributes."ce-subject", "/orders/")`) {
		t.Fatalf("CompileToPubSubFilter(All) = %q", gotAll)
	}
}

type egQueryVectorFile struct {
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

func TestGoldenEventGridFilterVectors(t *testing.T) {
	p := filepath.Join("..", "..", "..", "conformance", "vectors", "queries", "servicebus-eventgrid-filter.golden.json")
	raw, err := os.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) {
		t.Skipf("golden vector file %s not yet generated", p)
		return
	}
	if err != nil {
		t.Fatalf("read %s: %v", p, err)
	}
	var vf egQueryVectorFile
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
		if vec.SubMode != "eg-filter" {
			continue
		}
		executed++
		t.Run(vec.ID, func(t *testing.T) {
			fRaw := vec.Input["filter"]
			if fRaw == nil {
				fRaw = vec.Input["subscriptionFilter"]
			}
			fb, _ := json.Marshal(fRaw)
			var filter SubscriptionFilter
			if err := json.Unmarshal(fb, &filter); err != nil {
				t.Fatalf("unmarshal SubscriptionFilter: %v", err)
			}

			evRaw := vec.Input["cloudEvent"]
			if evRaw == nil {
				evRaw = vec.Input["event"]
			}
			eb, _ := json.Marshal(evRaw)
			var ce CloudEvent
			if err := json.Unmarshal(eb, &ce); err != nil {
				t.Fatalf("unmarshal CloudEvent: %v", err)
			}

			got := filter.Matches(ce)
			if vec.Expected.Matched != nil && got != *vec.Expected.Matched {
				t.Fatalf("SubscriptionFilter.Matches = %v, want %v", got, *vec.Expected.Matched)
			}

			compiled := CompileToPubSubFilter(&filter)
			if len(compiled) > 256 {
				t.Fatalf("CompileToPubSubFilter exceeded 256 bytes (%d): %q", len(compiled), compiled)
			}
		})
	}
	if executed == 0 {
		t.Log("no eg-filter vectors present in servicebus-eventgrid-filter.golden.json")
	}
}
