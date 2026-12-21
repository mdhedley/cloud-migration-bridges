package sqssns

import (
	"encoding/base64"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"testing"
)

type sqssnsAttrInput struct {
	DataType          string `json:"DataType"`
	StringValue       string `json:"StringValue"`
	BinaryValueBase64 string `json:"BinaryValueBase64"`
}

type sqssnsTierAGolden struct {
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
		Stage1PipeHandle string `json:"stage1PipeHandle"`
		InvalidHandles   []struct {
			Name        string `json:"name"`
			Handle      string `json:"handle"`
			ExpectedSub string `json:"expectedSub"`
		} `json:"invalidHandles"`
	} `json:"receiptCodec"`
}

func loadSqssnsTierAGolden(t *testing.T) sqssnsTierAGolden {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	dir := filepath.Dir(file)
	for range 10 {
		cand := filepath.Join(dir, "conformance", "vectors", "tier-a", "aws-sqs-sns.golden.json")
		if raw, err := os.ReadFile(cand); err == nil {
			var g sqssnsTierAGolden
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
	return sqssnsTierAGolden{}
}

func toMsgAttrs(t *testing.T, in map[string]sqssnsAttrInput) map[string]MessageAttribute {
	t.Helper()
	out := make(map[string]MessageAttribute, len(in))
	for k, v := range in {
		var bin []byte
		if v.BinaryValueBase64 != "" {
			var err error
			bin, err = base64.StdEncoding.DecodeString(v.BinaryValueBase64)
			if err != nil {
				t.Fatalf("decode attr %s base64: %v", k, err)
			}
		}
		out[k] = MessageAttribute{
			DataType:    v.DataType,
			StringValue: v.StringValue,
			BinaryValue: bin,
		}
	}
	return out
}

func TestTierAGoldenVectors(t *testing.T) {
	g := loadSqssnsTierAGolden(t)
	if g.SchemaVersion != "tier-a.vectors.v1" || g.BridgeID != "aws-sqs-sns" {
		t.Fatalf("unexpected header: %+v", g)
	}

	t.Run("bodyMd5", func(t *testing.T) {
		for _, tc := range g.BodyMD5 {
			if got := ComputeBodyMD5(tc.Body); got != tc.Expected {
				t.Errorf("%s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("messageAttributesMd5", func(t *testing.T) {
		for _, tc := range g.MessageAttributesMD5 {
			attrs := toMsgAttrs(t, tc.Attributes)
			if got := ComputeMessageAttributesMD5(attrs); got != tc.Expected {
				t.Errorf("%s: got %q, want %q", tc.Name, got, tc.Expected)
			}
		}
	})

	t.Run("bilingualPubSubAttributes", func(t *testing.T) {
		in := toMsgAttrs(t, g.BilingualPubSubAttributes.InputMessageAttributes)
		gotEnc := EncodePubSubAttributes(in)
		if !maps.Equal(gotEnc, g.BilingualPubSubAttributes.ExpectedStage1PubSubAttributes) {
			t.Errorf("EncodePubSubAttributes got %v, want %v", gotEnc, g.BilingualPubSubAttributes.ExpectedStage1PubSubAttributes)
		}
		gotDec := DecodePubSubAttributes(g.BilingualPubSubAttributes.InboundPubSubAttributes)
		wantUser := FilterUserAttributes(in)
		if !reflect.DeepEqual(gotDec, wantUser) {
			t.Errorf("DecodePubSubAttributes got %#v, want %#v", gotDec, wantUser)
		}
	})

	t.Run("receiptCodec", func(t *testing.T) {
		codec := NewReceiptCodec([]byte(g.ReceiptCodec.Secret))
		wantPayload := ReceiptPayload{
			SubShortID:     g.ReceiptCodec.Payload.SubShortID,
			LeaseUUID:      g.ReceiptCodec.Payload.LeaseUUID,
			ExpiresEpochMs: g.ReceiptCodec.Payload.ExpiresEpochMs,
			AckID:          g.ReceiptCodec.Payload.AckID,
		}
		encoded := codec.Encode(wantPayload)
		if encoded != g.ReceiptCodec.Stage1PipeHandle {
			t.Errorf("Stage1 PipeReceiptCodec.Encode = %q, want %q", encoded, g.ReceiptCodec.Stage1PipeHandle)
		}
		decoded, err := codec.Decode(g.ReceiptCodec.Stage1PipeHandle, wantPayload.SubShortID)
		if err != nil || decoded != wantPayload {
			t.Errorf("Decode(%q) = (%+v, %v), want %+v", g.ReceiptCodec.Stage1PipeHandle, decoded, err, wantPayload)
		}
		for _, inv := range g.ReceiptCodec.InvalidHandles {
			if _, err := codec.Decode(inv.Handle, inv.ExpectedSub); err == nil {
				t.Errorf("invalid %s: expected error for %q", inv.Name, inv.Handle)
			}
		}
	})
}
