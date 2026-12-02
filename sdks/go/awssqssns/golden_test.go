package awssqssns

import (
	"encoding/base64"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/snscore"
)

type sqssnsAttrInput struct {
	DataType          string `json:"DataType"`
	StringValue       string `json:"StringValue"`
	BinaryValueBase64 string `json:"BinaryValueBase64"`
}

type sqssnsGolden struct {
	SchemaVersion string `json:"schemaVersion"`
	BridgeID      string `json:"bridgeId"`
	BodyMD5       []struct {
		Name     string `json:"name"`
		Body     string `json:"body"`
		Expected string `json:"expected"`
	} `json:"bodyMd5"`
	MessageAttributesMD5 []struct {
		Name       string                     `json:"name"`
		Attributes map[string]sqssnsAttrInput `json:"attributes"`
		Expected   string                     `json:"expected"`
	} `json:"messageAttributesMd5"`
	BilingualPubSubAttributes struct {
		InputMessageAttributes         map[string]sqssnsAttrInput `json:"inputMessageAttributes"`
		ExpectedStage1PubSubAttributes map[string]string          `json:"expectedStage1PubSubAttributes"`
		InboundPubSubAttributes        map[string]string          `json:"inboundPubSubAttributes"`
	} `json:"bilingualPubSubAttributes"`
	ReceiptCodec struct {
		Secret  string `json:"secret"`
		Payload struct {
			SubShortID     string `json:"subShortId"`
			LeaseUUID      string `json:"leaseUuid"`
			ExpiresEpochMs int64  `json:"expiresEpochMs"`
			AckID          string `json:"ackId"`
		} `json:"payload"`
		Stage2VerifiedHandles []string `json:"stage2VerifiedHandles"`
		InvalidHandles        []struct {
			Name        string `json:"name"`
			Handle      string `json:"handle"`
			ExpectedSub string `json:"expectedSub"`
		} `json:"invalidHandles"`
	} `json:"receiptCodec"`
}

func loadSqssnsGolden(t *testing.T) sqssnsGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "aws-sqs-sns.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g sqssnsGolden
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
	t.Fatal("aws-sqs-sns.golden.json not found")
	return sqssnsGolden{}
}

func toMsgAttrs(t *testing.T, in map[string]sqssnsAttrInput) map[string]MessageAttributeValue {
	t.Helper()
	out := make(map[string]MessageAttributeValue, len(in))
	for k, v := range in {
		var bin []byte
		if v.BinaryValueBase64 != "" {
			var err error
			bin, err = base64.StdEncoding.DecodeString(v.BinaryValueBase64)
			if err != nil {
				t.Fatalf("decode attr %s: %v", k, err)
			}
		}
		out[k] = MessageAttributeValue{
			DataType:    v.DataType,
			StringValue: v.StringValue,
			BinaryValue: bin,
		}
	}
	return out
}

func TestGoldenVectors(t *testing.T) {
	g := loadSqssnsGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "aws-sqs-sns" {
		t.Fatalf("unexpected header: %+v", g)
	}

	for _, tc := range g.BodyMD5 {
		if got := MD5OfMessageBody(tc.Body); got != tc.Expected {
			t.Errorf("bodyMd5/%s: got %q, want %q", tc.Name, got, tc.Expected)
		}
	}

	for _, tc := range g.MessageAttributesMD5 {
		attrs := toMsgAttrs(t, tc.Attributes)
		if got := MD5OfMessageAttributes(attrs); got != tc.Expected {
			t.Errorf("messageAttributesMd5/%s: got %q, want %q", tc.Name, got, tc.Expected)
		}
	}

	in := toMsgAttrs(t, g.BilingualPubSubAttributes.InputMessageAttributes)
	if gotEnc := encodeAttributes(in); !maps.Equal(gotEnc, g.BilingualPubSubAttributes.ExpectedStage1PubSubAttributes) {
		t.Errorf("encodeAttributes: got %v, want %v", gotEnc, g.BilingualPubSubAttributes.ExpectedStage1PubSubAttributes)
	}
	if gotDec := decodeAttributes(g.BilingualPubSubAttributes.InboundPubSubAttributes, nil); !reflect.DeepEqual(gotDec, snscore.FilterUserAttributes(in)) {
		t.Errorf("decodeAttributes: got %#v", gotDec)
	}

	codec, err := NewReceiptCodec([]byte(g.ReceiptCodec.Secret))
	if err != nil {
		t.Fatal(err)
	}
	wantPayload := ReceiptPayload{
		SubShortID:     g.ReceiptCodec.Payload.SubShortID,
		LeaseUUID:      g.ReceiptCodec.Payload.LeaseUUID,
		ExpiresEpochMs: g.ReceiptCodec.Payload.ExpiresEpochMs,
		AckID:          g.ReceiptCodec.Payload.AckID,
	}
	for _, handle := range g.ReceiptCodec.Stage2VerifiedHandles {
		decoded, err := codec.Decode(handle, wantPayload.SubShortID)
		if err != nil || decoded != wantPayload {
			t.Errorf("Decode(%q) = (%+v, %v), want %+v", handle, decoded, err, wantPayload)
		}
	}
	encoded := codec.Encode(wantPayload)
	if decoded, err := codec.Decode(encoded, wantPayload.SubShortID); err != nil || decoded != wantPayload {
		t.Errorf("roundTrip Decode = (%+v, %v)", decoded, err)
	}
	for _, inv := range g.ReceiptCodec.InvalidHandles {
		if _, err := codec.Decode(inv.Handle, inv.ExpectedSub); err == nil {
			t.Errorf("invalid/%s: expected error for %q", inv.Name, inv.Handle)
		}
	}
}
