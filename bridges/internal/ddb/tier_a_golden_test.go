package ddb

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

type ddbTierAGolden struct {
	SchemaVersion  string `json:"schemaVersion"`
	BridgeID       string `json:"bridgeId"`
	DocKeyEncoding []struct {
		Name               string `json:"name"`
		Input              string `json:"input"`
		IsPlainSafe        bool   `json:"isPlainSafe"`
		ExpectedDocKey     string `json:"expectedDocKey"`
		ExpectedOrderedKey string `json:"expectedOrderedKey"`
	} `json:"docKeyEncoding"`
	EncodeElen []struct {
		Name        string `json:"name"`
		Input       string `json:"input"`
		Expected    string `json:"expected"`
		ExpectError bool   `json:"expectError"`
	} `json:"encodeElen"`
	ItemBilingualRoundTrip struct {
		Modes        []string        `json:"modes"`
		Item         json.RawMessage `json:"item"`
		InvalidItems []struct {
			Name        string          `json:"name"`
			Item        json.RawMessage `json:"item"`
			ExpectError bool            `json:"expectError"`
		} `json:"invalidItems"`
	} `json:"itemBilingualRoundTrip"`
	StaleMetaCases []struct {
		Name         string          `json:"name"`
		Fields       json.RawMessage `json:"fields"`
		ExpectedItem json.RawMessage `json:"expectedItem"`
	} `json:"staleMetaCases"`
	SetDedupCases []struct {
		Name         string          `json:"name"`
		InputItem    json.RawMessage `json:"inputItem"`
		ExpectedItem json.RawMessage `json:"expectedItem"`
	} `json:"setDedupCases"`
	FloatFormattingCases []struct {
		Name     string  `json:"name"`
		Value    float64 `json:"value"`
		Expected string  `json:"expected"`
	} `json:"floatFormattingCases"`
	FloatRoundTripItem    json.RawMessage `json:"floatRoundTripItem"`
	MetaPathEscapingCases []struct {
		Name         string          `json:"name"`
		Item         json.RawMessage `json:"item"`
		ExpectedMeta json.RawMessage `json:"expectedMeta"`
		Stage1Fields json.RawMessage `json:"stage1Fields"`
	} `json:"metaPathEscapingCases"`
}

func loadDdbTierAGolden(t *testing.T) ddbTierAGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "aws-dynamodb.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g ddbTierAGolden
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
	t.Fatal("aws-dynamodb.golden.json not found")
	return ddbTierAGolden{}
}

func TestTierAGoldenVectors(t *testing.T) {
	g := loadDdbTierAGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "aws-dynamodb" {
		t.Fatalf("unexpected header: %+v", g)
	}

	t.Run("docKeyEncoding", func(t *testing.T) {
		for _, tc := range g.DocKeyEncoding {
			if got := coretypes.IsPlainSafeKey(tc.Input); got != tc.IsPlainSafe {
				t.Errorf("%s IsPlainSafeKey: got %v, want %v", tc.Name, got, tc.IsPlainSafe)
			}
			if got := coretypes.EncodeDocKeyComponent(tc.Input); got != tc.ExpectedDocKey {
				t.Errorf("%s EncodeDocKeyComponent: got %q, want %q", tc.Name, got, tc.ExpectedDocKey)
			}
			if got := coretypes.EncodeOrderedStringKey(tc.Input); got != tc.ExpectedOrderedKey {
				t.Errorf("%s EncodeOrderedStringKey: got %q, want %q", tc.Name, got, tc.ExpectedOrderedKey)
			}
		}
	})

	t.Run("encodeElen", func(t *testing.T) {
		for _, tc := range g.EncodeElen {
			got, err := coretypes.EncodeELEN(tc.Input)
			if tc.ExpectError {
				if err == nil {
					t.Errorf("%s: expected error for %q, got %q", tc.Name, tc.Input, got)
				}
				continue
			}
			if err != nil {
				t.Errorf("%s: unexpected error: %v", tc.Name, err)
				continue
			}
			if got != tc.Expected {
				t.Errorf("%s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("itemBilingualRoundTrip", func(t *testing.T) {
		bv, err := batchcodec.DecodeJSONValue(g.ItemBilingualRoundTrip.Item)
		if err != nil {
			t.Fatalf("DecodeJSONValue: %v", err)
		}
		item, err := ddbcore.BatchValueToWireItem(bv)
		if err != nil {
			t.Fatalf("BatchValueToWireItem: %v", err)
		}
		if _, err := ddbcore.ValidateItem(item, true); err != nil {
			t.Fatalf("ValidateItem: %v", err)
		}

		for _, m := range g.ItemBilingualRoundTrip.Modes {
			mode := codec.SchemaMode(m)
			fields, err := ItemToDocumentFields(item, mode)
			if err != nil {
				t.Fatalf("mode %s ItemToDocumentFields: %v", m, err)
			}
			if mode == codec.SchemaModeBilingualNative {
				if fields["PK"] != "ORD#1001" {
					t.Errorf("BILINGUAL_NATIVE PK = %v", fields["PK"])
				}
				if _, ok := fields[metaFieldName]; !ok {
					t.Errorf("BILINGUAL_NATIVE missing %s", metaFieldName)
				}
			} else if mode == codec.SchemaModeStrictEnvelope {
				if _, ok := fields[strictRawFieldName]; !ok {
					t.Errorf("STRICT_ENVELOPE missing %s", strictRawFieldName)
				}
			}
			roundTripped, err := DocumentFieldsToItem(fields, mode)
			if err != nil {
				t.Fatalf("mode %s DocumentFieldsToItem: %v", m, err)
			}
			if !reflect.DeepEqual(roundTripped, item) {
				t.Errorf("mode %s roundTrip mismatch:\ngot:  %#v\nwant: %#v", m, roundTripped, item)
			}
		}

		for _, inv := range g.ItemBilingualRoundTrip.InvalidItems {
			ibv, err := batchcodec.DecodeJSONValue(inv.Item)
			if err != nil {
				t.Fatalf("%s DecodeJSONValue: %v", inv.Name, err)
			}
			badItem, err := ddbcore.BatchValueToWireItem(ibv)
			if err == nil {
				_, err = ddbcore.ValidateItem(badItem, true)
			}
			if (err != nil) != inv.ExpectError {
				t.Errorf("%s: err=%v, expectError=%v", inv.Name, err, inv.ExpectError)
			}
		}
	})

	t.Run("staleMetaCases", func(t *testing.T) {
		for _, tc := range g.StaleMetaCases {
			dec := json.NewDecoder(strings.NewReader(string(tc.Fields)))
			dec.UseNumber()
			var rawFields map[string]any
			if err := dec.Decode(&rawFields); err != nil {
				t.Fatalf("%s decode fields: %v", tc.Name, err)
			}
			fields := normalizeGoldenFields(rawFields)
			got, err := DocumentFieldsToItem(fields, codec.SchemaModeBilingualNative)
			if err != nil {
				t.Fatalf("%s DocumentFieldsToItem: %v", tc.Name, err)
			}
			ebv, err := batchcodec.DecodeJSONValue(tc.ExpectedItem)
			if err != nil {
				t.Fatalf("%s decode expectedItem: %v", tc.Name, err)
			}
			want, err := ddbcore.BatchValueToWireItem(ebv)
			if err != nil {
				t.Fatalf("%s BatchValueToWireItem: %v", tc.Name, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s mismatch:\ngot:  %#v\nwant: %#v", tc.Name, got, want)
			}
			// Also verify zero-reflection BatchValueToItem path used by Wasm kernel.
			fbv, err := batchcodec.DecodeJSONValue(tc.Fields)
			if err != nil {
				t.Fatalf("%s DecodeJSONValue fields: %v", tc.Name, err)
			}
			gotBatch, err := ddbcore.BatchValueToItem(fbv, coretypes.SchemaModeBilingualNative)
			if err != nil {
				t.Fatalf("%s BatchValueToItem: %v", tc.Name, err)
			}
			if !reflect.DeepEqual(gotBatch, want) {
				t.Errorf("%s BatchValueToItem mismatch:\ngot:  %#v\nwant: %#v", tc.Name, gotBatch, want)
			}
		}
	})

	t.Run("setDedupCases", func(t *testing.T) {
		for _, tc := range g.SetDedupCases {
			ibv, err := batchcodec.DecodeJSONValue(tc.InputItem)
			if err != nil {
				t.Fatalf("%s decode inputItem: %v", tc.Name, err)
			}
			inItem, err := ddbcore.BatchValueToWireItem(ibv)
			if err != nil {
				t.Fatalf("%s inputItem: %v", tc.Name, err)
			}
			ebv, err := batchcodec.DecodeJSONValue(tc.ExpectedItem)
			if err != nil {
				t.Fatalf("%s decode expectedItem: %v", tc.Name, err)
			}
			want, err := ddbcore.BatchValueToWireItem(ebv)
			if err != nil {
				t.Fatalf("%s expectedItem: %v", tc.Name, err)
			}
			fields, err := ItemToDocumentFields(inItem, codec.SchemaModeBilingualNative)
			if err != nil {
				t.Fatalf("%s ItemToDocumentFields: %v", tc.Name, err)
			}
			got, err := DocumentFieldsToItem(fields, codec.SchemaModeBilingualNative)
			if err != nil {
				t.Fatalf("%s DocumentFieldsToItem: %v", tc.Name, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s mismatch:\ngot:  %#v\nwant: %#v", tc.Name, got, want)
			}
		}
	})

	t.Run("floatFormattingCases", func(t *testing.T) {
		for _, tc := range g.FloatFormattingCases {
			if got := ddbcore.FormatFloatGoG(tc.Value); got != tc.Expected {
				t.Errorf("%s FormatFloatGoG(%v) = %q, want %q", tc.Name, tc.Value, got, tc.Expected)
			}
			gotItem, err := DocumentFieldsToItem(map[string]any{"v": tc.Value}, codec.SchemaModeBilingualNative)
			if err != nil {
				t.Fatalf("%s DocumentFieldsToItem: %v", tc.Name, err)
			}
			if gotItem["v"].N == nil || *gotItem["v"].N != tc.Expected {
				t.Errorf("%s DocumentFieldsToItem float %v = %#v, want %q", tc.Name, tc.Value, gotItem["v"], tc.Expected)
			}
		}
		if len(g.FloatRoundTripItem) > 0 {
			bv, err := batchcodec.DecodeJSONValue(g.FloatRoundTripItem)
			if err != nil {
				t.Fatalf("DecodeJSONValue floatRoundTripItem: %v", err)
			}
			item, err := ddbcore.BatchValueToWireItem(bv)
			if err != nil {
				t.Fatalf("BatchValueToWireItem floatRoundTripItem: %v", err)
			}
			fields, err := ItemToDocumentFields(item, codec.SchemaModeBilingualNative)
			if err != nil {
				t.Fatalf("ItemToDocumentFields floatRoundTripItem: %v", err)
			}
			got, err := DocumentFieldsToItem(fields, codec.SchemaModeBilingualNative)
			if err != nil {
				t.Fatalf("DocumentFieldsToItem floatRoundTripItem: %v", err)
			}
			if !reflect.DeepEqual(got, item) {
				t.Errorf("floatRoundTripItem mismatch:\ngot:  %#v\nwant: %#v", got, item)
			}
		}
	})

	t.Run("metaPathEscapingCases", func(t *testing.T) {
		for _, tc := range g.MetaPathEscapingCases {
			bv, err := batchcodec.DecodeJSONValue(tc.Item)
			if err != nil {
				t.Fatalf("%s DecodeJSONValue item: %v", tc.Name, err)
			}
			item, err := ddbcore.BatchValueToWireItem(bv)
			if err != nil {
				t.Fatalf("%s BatchValueToWireItem: %v", tc.Name, err)
			}
			fields, err := ItemToDocumentFields(item, codec.SchemaModeBilingualNative)
			if err != nil {
				t.Fatalf("%s ItemToDocumentFields: %v", tc.Name, err)
			}
			var wantMeta map[string]any
			if err := json.Unmarshal(tc.ExpectedMeta, &wantMeta); err != nil {
				t.Fatalf("%s unmarshal expectedMeta: %v", tc.Name, err)
			}
			if !reflect.DeepEqual(fields[metaFieldName], wantMeta) {
				t.Errorf("%s _ddb_meta mismatch:\ngot:  %#v\nwant: %#v", tc.Name, fields[metaFieldName], wantMeta)
			}
			got, err := DocumentFieldsToItem(fields, codec.SchemaModeBilingualNative)
			if err != nil {
				t.Fatalf("%s DocumentFieldsToItem: %v", tc.Name, err)
			}
			if !reflect.DeepEqual(got, item) {
				t.Errorf("%s roundTrip mismatch:\ngot:  %#v\nwant: %#v", tc.Name, got, item)
			}
			if len(tc.Stage1Fields) > 0 {
				dec := json.NewDecoder(strings.NewReader(string(tc.Stage1Fields)))
				dec.UseNumber()
				var rawFields map[string]any
				if err := dec.Decode(&rawFields); err != nil {
					t.Fatalf("%s decode stage1Fields: %v", tc.Name, err)
				}
				gotStage1, err := DocumentFieldsToItem(normalizeGoldenFields(rawFields), codec.SchemaModeBilingualNative)
				if err != nil {
					t.Fatalf("%s DocumentFieldsToItem(stage1Fields): %v", tc.Name, err)
				}
				if !reflect.DeepEqual(gotStage1, item) {
					t.Errorf("%s stage1Fields decode mismatch:\ngot:  %#v\nwant: %#v", tc.Name, gotStage1, item)
				}
				fbv, err := batchcodec.DecodeJSONValue(tc.Stage1Fields)
				if err != nil {
					t.Fatalf("%s DecodeJSONValue stage1Fields: %v", tc.Name, err)
				}
				gotBatch, err := ddbcore.BatchValueToItem(fbv, coretypes.SchemaModeBilingualNative)
				if err != nil {
					t.Fatalf("%s BatchValueToItem(stage1Fields): %v", tc.Name, err)
				}
				if !reflect.DeepEqual(gotBatch, item) {
					t.Errorf("%s BatchValueToItem(stage1Fields) mismatch:\ngot:  %#v\nwant: %#v", tc.Name, gotBatch, item)
				}
			}
		}
	})
}

func normalizeGoldenFields(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = normalizeGoldenVal(v)
	}
	return out
}

func normalizeGoldenVal(v any) any {
	switch tv := v.(type) {
	case json.Number:
		s := tv.String()
		if !strings.ContainsAny(s, ".eE") {
			if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
				return iv
			}
		}
		if fv, err := tv.Float64(); err == nil {
			return fv
		}
		return s
	case map[string]any:
		return normalizeGoldenFields(tv)
	case []any:
		arr := make([]any, len(tv))
		for i, el := range tv {
			arr[i] = normalizeGoldenVal(el)
		}
		return arr
	default:
		return v
	}
}
