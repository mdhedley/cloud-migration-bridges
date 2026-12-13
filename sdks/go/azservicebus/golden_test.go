package azservicebus

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"

	"github.com/google/uuid"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/sbcore"
)

type sbGolden struct {
	SchemaVersion string `json:"schemaVersion"`
	BridgeID      string `json:"bridgeId"`
	DotnetGuid    struct {
		RoundTrip []struct {
			Name        string `json:"name"`
			UUID        string `json:"uuid"`
			ExpectedHex string `json:"expectedHex"`
		} `json:"roundTrip"`
		InvalidBytesHex []struct {
			Name        string `json:"name"`
			Hex         string `json:"hex"`
			ExpectError bool   `json:"expectError"`
		} `json:"invalidBytesHex"`
	} `json:"dotnetGuid"`
	SQLFilter struct {
		Message struct {
			MessageID     string         `json:"messageId"`
			Subject       string         `json:"subject"`
			ContentType   string         `json:"contentType"`
			CorrelationID string         `json:"correlationId"`
			SessionID     string         `json:"sessionId"`
			ReplyTo       string         `json:"replyTo"`
			To            string         `json:"to"`
			AppProperties map[string]any `json:"appProperties"`
		} `json:"message"`
		Cases []struct {
			Name     string `json:"name"`
			Expr     string `json:"expr"`
			Expected bool   `json:"expected"`
		} `json:"cases"`
	} `json:"sqlFilter"`
	SQLAction struct {
		Cases []struct {
			Name    string `json:"name"`
			Action  string `json:"action"`
			Message struct {
				Subject       string         `json:"subject"`
				AppProperties map[string]any `json:"appProperties"`
			} `json:"message"`
			ExpectedSubject       string         `json:"expectedSubject"`
			ExpectedAppProperties map[string]any `json:"expectedAppProperties"`
			RemovedKeys           []string       `json:"removedKeys"`
			ExpectError           bool           `json:"expectError"`
		} `json:"cases"`
	} `json:"sqlAction"`
	ReservedApplicationProperties []struct {
		Name       string `json:"name"`
		Key        string `json:"key"`
		IsReserved bool   `json:"isReserved"`
	} `json:"reservedApplicationProperties"`
}

func loadSbGolden(t *testing.T) sbGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "azure-servicebus-queues.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g sbGolden
			if err := json.Unmarshal(raw, &g); err != nil {
				t.Fatalf("unmarshal %s: %v", cand, err)
			}
			return g
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}
	t.Fatal("azure-servicebus-queues.golden.json not found")
	return sbGolden{}
}

func TestGoldenVectors(t *testing.T) {
	g := loadSbGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "azure-servicebus-queues" {
		t.Fatalf("unexpected header: %+v", g)
	}

	for _, tc := range g.DotnetGuid.RoundTrip {
		u := uuid.MustParse(tc.UUID)
		raw := UUIDToDotNetGuidBytes(u)
		if got := hex.EncodeToString(raw); got != tc.ExpectedHex {
			t.Errorf("guid/%s encode: got %q, want %q", tc.Name, got, tc.ExpectedHex)
		}
		decoded, err := DotNetGuidBytesToUUID(raw)
		if err != nil || decoded != u {
			t.Errorf("guid/%s decode: got (%v, %v), want %v", tc.Name, decoded, err, u)
		}
	}
	for _, inv := range g.DotnetGuid.InvalidBytesHex {
		raw, err := hex.DecodeString(inv.Hex)
		if err != nil {
			t.Fatalf("%s hex: %v", inv.Name, err)
		}
		if _, err := DotNetGuidBytesToUUID(raw); (err != nil) != inv.ExpectError {
			t.Errorf("guidInvalid/%s: err=%v, expectError=%v", inv.Name, err, inv.ExpectError)
		}
	}

	msg := sbcore.Message{
		MessageID:   g.SQLFilter.Message.MessageID,
		ContentType: g.SQLFilter.Message.ContentType,
		Properties: sbcore.BrokerProperties{
			MessageId:     g.SQLFilter.Message.MessageID,
			Label:         g.SQLFilter.Message.Subject,
			Subject:       g.SQLFilter.Message.Subject,
			ContentType:   g.SQLFilter.Message.ContentType,
			CorrelationId: g.SQLFilter.Message.CorrelationID,
			SessionId:     g.SQLFilter.Message.SessionID,
			ReplyTo:       g.SQLFilter.Message.ReplyTo,
			To:            g.SQLFilter.Message.To,
		},
		AppProperties: g.SQLFilter.Message.AppProperties,
	}
	for _, tc := range g.SQLFilter.Cases {
		if got := sbcore.EvalSQLFilter(tc.Expr, msg); got != tc.Expected {
			t.Errorf("sqlFilter/%s: got %v, want %v", tc.Name, got, tc.Expected)
		}
	}

	for _, tc := range g.SQLAction.Cases {
		m := sbcore.Message{
			Properties: sbcore.BrokerProperties{
				Label:   tc.Message.Subject,
				Subject: tc.Message.Subject,
			},
			AppProperties: tc.Message.AppProperties,
		}
		updated, err := sbcore.ApplySQLRuleAction(tc.Action, m)
		if tc.ExpectError {
			if err == nil {
				t.Errorf("sqlAction/%s: expected error", tc.Name)
			}
			continue
		}
		if err != nil {
			t.Errorf("sqlAction/%s: unexpected error: %v", tc.Name, err)
			continue
		}
		if tc.ExpectedSubject != "" && updated.Properties.Subject != tc.ExpectedSubject {
			t.Errorf("sqlAction/%s subject: got %q, want %q", tc.Name, updated.Properties.Subject, tc.ExpectedSubject)
		}
		for k, wantVal := range tc.ExpectedAppProperties {
			gotVal, ok := updated.AppProperties[k]
			if !ok {
				t.Errorf("sqlAction/%s missing %q", tc.Name, k)
				continue
			}
			if wf, isFloat := wantVal.(float64); isFloat {
				if gi, isInt := gotVal.(int64); isInt && float64(gi) == wf {
					continue
				}
			}
			if !reflect.DeepEqual(gotVal, wantVal) {
				t.Errorf("sqlAction/%s[%q]: got %#v, want %#v", tc.Name, k, gotVal, wantVal)
			}
		}
		for _, rk := range tc.RemovedKeys {
			if _, exists := updated.AppProperties[rk]; exists {
				t.Errorf("sqlAction/%s expected %q removed", tc.Name, rk)
			}
		}
	}

	for _, tc := range g.ReservedApplicationProperties {
		if got := IsReservedApplicationProperty(tc.Key); got != tc.IsReserved {
			t.Errorf("reservedAppProp/%s (%q): got %v, want %v", tc.Name, tc.Key, got, tc.IsReserved)
		}
	}
}
