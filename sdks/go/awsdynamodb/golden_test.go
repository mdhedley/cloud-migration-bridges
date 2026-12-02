package awsdynamodb_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/batchcodec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/awsdynamodb"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

type ddbGolden struct {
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
}

func loadDdbGolden(t *testing.T) ddbGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "aws-dynamodb.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g ddbGolden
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
	return ddbGolden{}
}

func TestGoldenVectors(t *testing.T) {
	g := loadDdbGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "aws-dynamodb" {
		t.Fatalf("unexpected header: %+v", g)
	}

	for _, tc := range g.DocKeyEncoding {
		if got := coretypes.IsPlainSafeKey(tc.Input); got != tc.IsPlainSafe {
			t.Errorf("%s IsPlainSafeKey: got %v, want %v", tc.Name, got, tc.IsPlainSafe)
		}
		if got := awsdynamodb.EncodeDocKeyComponent(tc.Input); got != tc.ExpectedDocKey {
			t.Errorf("%s EncodeDocKeyComponent: got %q, want %q", tc.Name, got, tc.ExpectedDocKey)
		}
		if got := awsdynamodb.EncodeOrderedStringKey(tc.Input); got != tc.ExpectedOrderedKey {
			t.Errorf("%s EncodeOrderedStringKey: got %q, want %q", tc.Name, got, tc.ExpectedOrderedKey)
		}
	}

	for _, tc := range g.EncodeElen {
		got, err := awsdynamodb.EncodeELEN(tc.Input)
		if tc.ExpectError {
			if err == nil {
				t.Errorf("elen/%s: expected error for %q, got %q", tc.Name, tc.Input, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("elen/%s: unexpected error: %v", tc.Name, err)
			continue
		}
		if got != tc.Expected {
			t.Errorf("elen/%s: got %q, want %q", tc.Name, got, tc.Expected)
		}
	}

	bv, err := batchcodec.DecodeJSONValue(g.ItemBilingualRoundTrip.Item)
	if err != nil {
		t.Fatalf("DecodeJSONValue: %v", err)
	}
	item, err := ddbcore.BatchValueToWireItem(bv)
	if err != nil {
		t.Fatalf("BatchValueToWireItem: %v", err)
	}
	for _, m := range g.ItemBilingualRoundTrip.Modes {
		mode := core.SchemaMode(m)
		fields, err := awsdynamodb.ItemToDocumentFields(item, mode, true)
		if err != nil {
			t.Fatalf("mode %s ItemToDocumentFields: %v", m, err)
		}
		roundTripped, err := awsdynamodb.DocumentFieldsToItem(fields)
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
			_, err = awsdynamodb.ValidateItem(badItem, true)
		}
		if (err != nil) != inv.ExpectError {
			t.Errorf("%s: err=%v, expectError=%v", inv.Name, err, inv.ExpectError)
		}
	}
}
