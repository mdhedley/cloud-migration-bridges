package kinesis

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/auth"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

func TestOversizedRequestBodyReturns413AndPeekDoesNotTruncate(t *testing.T) {
	p, _ := newTestPipeline(t, true, codec.SchemaModeBilingualNative, auth.AuthModeWorkloadPassthrough)
	oversized := bytes.Repeat([]byte("a"), maxRequestBodyBytes+1)

	// 1. Direct peekBodyForClassifier must NOT silently truncate r.Body to maxRequestBodyBytes.
	peekReq := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/", bytes.NewReader(oversized))
	if peeked := peekBodyForClassifier(peekReq); peeked != nil {
		t.Fatalf("peekBodyForClassifier returned %d bytes on oversized body, want nil", len(peeked))
	}
	var dst CreateStreamRequest
	err := decodeRequest(peekReq, protocol.Classification{Protocol: protocol.ProtocolAWSJSON11}, &dst)
	if err == nil {
		t.Fatal("decodeRequest after peekBodyForClassifier succeeded on oversized body, want 413 error")
	}
	de := errmap.FromError(err)
	if de.HTTPStatus != http.StatusRequestEntityTooLarge {
		t.Fatalf("decodeRequest HTTPStatus = %d, want 413", de.HTTPStatus)
	}

	// 2. End-to-end pipeline request for PutRecord and CreateStream with oversized body returns 413.
	for _, target := range []string{"Kinesis_20131202.PutRecord", "Kinesis_20131202.CreateStream"} {
		t.Run(target, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:8086/", bytes.NewReader(oversized))
			req.Header.Set("Content-Type", protocol.ContentTypeAWSJSON11)
			req.Header.Set("X-Amz-Target", target)
			rr := httptest.NewRecorder()
			p.ServeHTTP(rr, req)
			if rr.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("status = %d, want 413 (body=%s)", rr.Code, rr.Body.String())
			}
			if rr.Header().Get(errmap.HeaderBridgeErrorOrigin) == "" {
				t.Fatalf("missing %s header on 413 response", errmap.HeaderBridgeErrorOrigin)
			}
		})
	}
}
