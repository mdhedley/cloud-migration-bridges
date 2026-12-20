package servicebus

import (
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/sbcore"
)

type sbTierAGolden struct {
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

func loadSbTierAGolden(t *testing.T) sbTierAGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "azure-servicebus-queues.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g sbTierAGolden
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
	return sbTierAGolden{}
}

func TestTierAGoldenVectors(t *testing.T) {
	g := loadSbTierAGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "azure-servicebus-queues" {
		t.Fatalf("unexpected header: %+v", g)
	}

	t.Run("dotnetGuid", func(t *testing.T) {
		for _, tc := range g.DotnetGuid.RoundTrip {
			raw, err := sbcore.UUIDStringToDotNetGuidBytes(tc.UUID)
			if err != nil {
				t.Fatalf("%s encode: %v", tc.Name, err)
			}
			if got := hex.EncodeToString(raw); got != tc.ExpectedHex {
				t.Errorf("%s encode: got %q, want %q", tc.Name, got, tc.ExpectedHex)
			}
			roundTrip, err := sbcore.DotNetGuidBytesToUUIDString(raw)
			if err != nil || roundTrip != tc.UUID {
				t.Errorf("%s decode: got (%q, %v), want %q", tc.Name, roundTrip, err, tc.UUID)
			}
		}
		for _, inv := range g.DotnetGuid.InvalidBytesHex {
			raw, err := hex.DecodeString(inv.Hex)
			if err != nil {
				t.Fatalf("%s hex: %v", inv.Name, err)
			}
			if _, err := sbcore.DotNetGuidBytesToUUID(raw); (err != nil) != inv.ExpectError {
				t.Errorf("%s: err=%v, expectError=%v", inv.Name, err, inv.ExpectError)
			}
		}
	})

	t.Run("sqlFilter", func(t *testing.T) {
		msg := Message{
			MessageID:   g.SQLFilter.Message.MessageID,
			ContentType: g.SQLFilter.Message.ContentType,
			Properties: BrokerProperties{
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
			got := MatchesRule(RuleMeta{FilterType: RuleFilterSql, SqlFilter: tc.Expr}, msg)
			if got != tc.Expected {
				t.Errorf("%s (%s): got %v, want %v", tc.Name, tc.Expr, got, tc.Expected)
			}
		}
	})

	t.Run("sqlAction", func(t *testing.T) {
		for _, tc := range g.SQLAction.Cases {
			msg := Message{
				Properties: BrokerProperties{
					Label:   tc.Message.Subject,
					Subject: tc.Message.Subject,
				},
				AppProperties: tc.Message.AppProperties,
			}
			updated, err := ApplySQLRuleAction(tc.Action, msg)
			if tc.ExpectError {
				if err == nil {
					t.Errorf("%s: expected error for %q", tc.Name, tc.Action)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s: unexpected error: %v", tc.Name, err)
				continue
			}
			if tc.ExpectedSubject != "" && updated.Properties.Subject != tc.ExpectedSubject {
				t.Errorf("%s subject: got %q, want %q", tc.Name, updated.Properties.Subject, tc.ExpectedSubject)
			}
			for k, wantVal := range tc.ExpectedAppProperties {
				gotVal, ok := updated.AppProperties[k]
				if !ok {
					t.Errorf("%s missing appProperty %q", tc.Name, k)
					continue
				}
				// JSON unmarshals numbers as float64; sbcore action produces int64 for integers.
				if wf, isFloat := wantVal.(float64); isFloat {
					if gi, isInt := gotVal.(int64); isInt && float64(gi) == wf {
						continue
					}
				}
				if !reflect.DeepEqual(gotVal, wantVal) {
					t.Errorf("%s appProperty[%q]: got %#v, want %#v", tc.Name, k, gotVal, wantVal)
				}
			}
			for _, rk := range tc.RemovedKeys {
				if _, exists := updated.AppProperties[rk]; exists {
					t.Errorf("%s expected key %q to be removed", tc.Name, rk)
				}
			}
		}
	})

	t.Run("reservedApplicationProperties", func(t *testing.T) {
		for _, tc := range g.ReservedApplicationProperties {
			got := sbcore.IsInternalSBAttribute(tc.Key)
			if got != tc.IsReserved {
				t.Errorf("%s (%q): IsInternalSBAttribute=%v, want %v", tc.Name, tc.Key, got, tc.IsReserved)
			}
			err := validateAppProperties(map[string]any{tc.Key: "val"})
			if (err != nil) != tc.IsReserved {
				t.Errorf("%s (%q): validateAppProperties err=%v, wantErr=%v", tc.Name, tc.Key, err, tc.IsReserved)
			}
		}
	})
}
