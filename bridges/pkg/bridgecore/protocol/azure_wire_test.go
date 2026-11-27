package protocol

import (
	"encoding/xml"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestAzureVersionValidationAndDynamicEcho(t *testing.T) {
	validVersions := []string{"2019-02-02", "2020-10-02", "2024-11-04", "2026-10-06", "2028-01-15"}
	for _, v := range validVersions {
		if err := ValidateAzureVersion(v); err != nil {
			t.Errorf("ValidateAzureVersion(%q) unexpected error: %v", v, err)
		}
		req := httptest.NewRequest(http.MethodGet, "/c/b", nil)
		req.Header.Set("x-ms-version", v)
		req.Header.Set("x-ms-client-request-id", "cid-42")
		rec := httptest.NewRecorder()
		err := WriteAzureJSONResponse(rec, req, http.StatusOK, ContentTypeAzureODataMinimal, map[string]any{"PartitionKey": "pk1"}, AzureHeaderOptions{
			ETag: FormatAzureETag(0x08DCE123456789AB),
		})
		if err != nil {
			t.Fatalf("WriteAzureJSONResponse(%s) err: %v", v, err)
		}
		if got := rec.Header().Get("X-Ms-Version"); got != v {
			t.Errorf("echoed x-ms-version = %q, want %q", got, v)
		}
		if got := rec.Header().Get("X-Ms-Client-Request-Id"); got != "cid-42" {
			t.Errorf("echoed x-ms-client-request-id = %q, want cid-42", got)
		}
		if rec.Header().Get("X-Ms-Request-Id") == "" {
			t.Errorf("missing x-ms-request-id")
		}
		if ct := rec.Header().Get("Content-Type"); ct != ContentTypeAzureODataMinimal {
			t.Errorf("Content-Type = %q, want %q", ct, ContentTypeAzureODataMinimal)
		}
	}

	invalidVersions := []string{
		"2026-13-01",
		"2026-02-30",
		"2026/10/06",
		"latest",
		"2026-1-1",
		"2026-10-06\r\n",
		"2026-10-06\n",
		"\r\n2026-10-06",
		"2026-10-06\r\nX-Injected: 1",
	}
	for _, v := range invalidVersions {
		if err := ValidateAzureVersion(v); !errors.Is(err, ErrInvalidAzureVersion) {
			t.Errorf("ValidateAzureVersion(%q) = %v, want ErrInvalidAzureVersion", v, err)
		}
		req := httptest.NewRequest(http.MethodGet, "/c/b", nil)
		req.Header["X-Ms-Version"] = []string{v}
		if _, err := ResolveAzureVersion(req); !errors.Is(err, ErrInvalidAzureVersion) {
			t.Errorf("ResolveAzureVersion(%q) = %v, want ErrInvalidAzureVersion", v, err)
		}
		if _, _, err := SetAzureCommonHeaders(make(http.Header), nil, AzureHeaderOptions{Version: v}); !errors.Is(err, ErrInvalidAzureVersion) {
			t.Errorf("SetAzureCommonHeaders(opts.Version=%q) = %v, want ErrInvalidAzureVersion", v, err)
		}
	}
	if _, _, err := SetAzureCommonHeaders(make(http.Header), nil, AzureHeaderOptions{Version: "\r\n"}); !errors.Is(err, ErrInvalidAzureVersion) {
		t.Errorf("SetAzureCommonHeaders(opts.Version=CRLF) = %v, want ErrInvalidAzureVersion", err)
	}
}

func TestAzureETagAndXMLError(t *testing.T) {
	etag := FormatAzureETag(1234567890)
	gen, err := ParseAzureETag(etag)
	if err != nil || gen != 1234567890 {
		t.Fatalf("ParseAzureETag(%q) = (%d, %v), want (1234567890, nil)", etag, gen, err)
	}
	if _, err := ParseAzureETag("not-hex-etag"); err == nil {
		t.Fatalf("expected error for invalid Azure ETag")
	}

	// GET XML Error
	req := httptest.NewRequest(http.MethodGet, "/c/b", nil)
	req.Header.Set("x-ms-version", "2026-10-06")
	rec := httptest.NewRecorder()
	if err := WriteAzureXMLError(rec, req, http.StatusNotFound, "BlobNotFound", "The specified blob does not exist.", AzureHeaderOptions{}); err != nil {
		t.Fatalf("WriteAzureXMLError err: %v", err)
	}
	if rec.Code != http.StatusNotFound || rec.Header().Get("X-Ms-Error-Code") != "BlobNotFound" {
		t.Fatalf("unexpected status/header: %d %q", rec.Code, rec.Header().Get("X-Ms-Error-Code"))
	}
	var env AzureXMLErrorEnvelope
	if err := xml.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("unmarshal azure xml error: %v", err)
	}
	if env.Code != "BlobNotFound" {
		t.Errorf("XML Code = %q, want BlobNotFound", env.Code)
	}

	// HEAD XML Error -> 0-byte body, preserves x-ms-error-code
	headReq := httptest.NewRequest(http.MethodHead, "/c/b", nil)
	headReq.Header.Set("x-ms-version", "2026-10-06")
	headRec := httptest.NewRecorder()
	if err := WriteAzureXMLError(headRec, headReq, http.StatusNotFound, "BlobNotFound", "missing", AzureHeaderOptions{}); err != nil {
		t.Fatalf("WriteAzureXMLError HEAD err: %v", err)
	}
	if headRec.Body.Len() != 0 || headRec.Header().Get("X-Ms-Error-Code") != "BlobNotFound" {
		t.Errorf("HEAD body len=%d error-code=%q", headRec.Body.Len(), headRec.Header().Get("X-Ms-Error-Code"))
	}
}
