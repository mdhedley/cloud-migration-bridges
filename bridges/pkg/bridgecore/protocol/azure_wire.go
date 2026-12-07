package protocol

import (
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	// DefaultAzureStorageVersion is echoed when an inbound request omits x-ms-version.
	DefaultAzureStorageVersion = "2026-10-06"
	// ContentTypeAzureODataMinimal is the OData JSON content-type observed on live Azure Table Storage probes.
	ContentTypeAzureODataMinimal = "application/json;odata=minimalmetadata;streaming=true;charset=utf-8"
	// ContentTypeAzureXML is the XML content-type used by Azure Storage Blob/Queue responses.
	ContentTypeAzureXML = "application/xml"
)

// ErrInvalidAzureVersion is returned when an x-ms-version header is not a valid YYYY-MM-DD date.
var ErrInvalidAzureVersion = errors.New("protocol: invalid Azure x-ms-version (expected YYYY-MM-DD)")

// ValidateAzureVersion validates that version is strictly formatted as YYYY-MM-DD
// representing a real calendar date (supporting 2019-02-02 through 2026-10-06 and beyond).
func ValidateAzureVersion(version string) error {
	if strings.ContainsAny(version, "\r\n") {
		return fmt.Errorf("%w: %q", ErrInvalidAzureVersion, version)
	}
	v := strings.TrimSpace(version)
	if len(v) != 10 || v[4] != '-' || v[7] != '-' {
		return fmt.Errorf("%w: %q", ErrInvalidAzureVersion, version)
	}
	if _, err := time.Parse("2006-01-02", v); err != nil {
		return fmt.Errorf("%w: %q", ErrInvalidAzureVersion, version)
	}
	return nil
}

// ResolveAzureVersion validates and returns the caller's requested x-ms-version
// (dynamic echo), or DefaultAzureStorageVersion if the request omitted x-ms-version.
func ResolveAzureVersion(r *http.Request) (string, error) {
	if r == nil {
		return DefaultAzureStorageVersion, nil
	}
	raw := r.Header.Get("x-ms-version")
	if strings.ContainsAny(raw, "\r\n") {
		return "", fmt.Errorf("%w: %q", ErrInvalidAzureVersion, raw)
	}
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return DefaultAzureStorageVersion, nil
	}
	if err := ValidateAzureVersion(trimmed); err != nil {
		return "", err
	}
	return trimmed, nil
}

// AzureHeaderOptions configures standard Azure REST response headers.
type AzureHeaderOptions struct {
	Version         string
	RequestID       string
	ClientRequestID string
	ErrorCode       string
	ETag            string
}

// SetAzureCommonHeaders stamps standard Azure versioned REST headers
// (x-ms-version, x-ms-request-id, optional x-ms-client-request-id, optional
// x-ms-error-code, optional ETag). Returns the resolved request ID and version.
func SetAzureCommonHeaders(h http.Header, r *http.Request, opts AzureHeaderOptions) (requestID, version string, err error) {
	if opts.Version == "" {
		version, err = ResolveAzureVersion(r)
		if err != nil {
			return "", "", err
		}
	} else {
		if err := ValidateAzureVersion(opts.Version); err != nil {
			return "", "", err
		}
		version = strings.TrimSpace(opts.Version)
	}

	requestID = strings.TrimSpace(opts.RequestID)
	if requestID == "" {
		requestID = uuid.NewString()
	}

	clientReqID := strings.TrimSpace(opts.ClientRequestID)
	if clientReqID == "" && r != nil {
		clientReqID = strings.TrimSpace(r.Header.Get("x-ms-client-request-id"))
	}

	h.Set("X-Ms-Version", version)
	h.Set("X-Ms-Request-Id", requestID)
	if clientReqID != "" {
		h.Set("X-Ms-Client-Request-Id", clientReqID)
	}
	if opts.ErrorCode != "" {
		h.Set("X-Ms-Error-Code", opts.ErrorCode)
	}
	if opts.ETag != "" {
		h.Set("ETag", opts.ETag)
	}
	return requestID, version, nil
}

// FormatAzureETag formats a monotonic generation/version integer into Azure's
// quoted 0x-prefixed hexadecimal ETag format (e.g. `"0x8DCE..."`).
func FormatAzureETag(gen int64) string {
	return fmt.Sprintf(`"0x%016X"`, uint64(gen))
}

// ParseAzureETag parses an Azure quoted or unquoted 0x-hex ETag back into its int64 generation.
func ParseAzureETag(etag string) (int64, error) {
	trimmed := strings.Trim(strings.TrimSpace(etag), `"`)
	trimmed = strings.TrimPrefix(trimmed, "W/")
	trimmed = strings.Trim(trimmed, `"`)
	if !strings.HasPrefix(trimmed, "0x") && !strings.HasPrefix(trimmed, "0X") {
		return 0, fmt.Errorf("protocol: invalid Azure ETag %q", etag)
	}
	u, err := strconv.ParseUint(trimmed[2:], 16, 64)
	if err != nil {
		return 0, fmt.Errorf("protocol: invalid Azure ETag %q: %w", etag, err)
	}
	if u > math.MaxInt64 {
		return 0, fmt.Errorf("protocol: Azure ETag %q exceeds int64 range", etag)
	}
	return int64(u), nil
}

// WriteAzureJSONResponse writes a JSON response with Azure REST common headers.
// If contentType is empty, defaults to "application/json; charset=utf-8".
func WriteAzureJSONResponse(w http.ResponseWriter, r *http.Request, status int, contentType string, v any, opts AzureHeaderOptions) error {
	if _, _, err := SetAzureCommonHeaders(w.Header(), r, opts); err != nil {
		return err
	}
	if contentType == "" {
		contentType = "application/json; charset=utf-8"
	}
	if status == http.StatusNoContent || v == nil {
		w.WriteHeader(status)
		return nil
	}
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	if r != nil && r.Method == http.MethodHead {
		return nil
	}
	_, err = w.Write(body)
	return err
}

// AzureXMLErrorEnvelope is the canonical Azure Storage REST XML <Error> envelope.
type AzureXMLErrorEnvelope struct {
	XMLName xml.Name `xml:"Error"`
	Code    string   `xml:"Code"`
	Message string   `xml:"Message"`
}

// WriteAzureXMLError writes an Azure Storage XML error response with x-ms-error-code,
// x-ms-request-id, and dynamically echoed x-ms-version headers. Emits an empty body on HEAD.
func WriteAzureXMLError(w http.ResponseWriter, r *http.Request, status int, code, message string, opts AzureHeaderOptions) error {
	opts.ErrorCode = code
	reqID, _, err := SetAzureCommonHeaders(w.Header(), r, opts)
	if err != nil {
		return err
	}
	env := AzureXMLErrorEnvelope{
		Code:    code,
		Message: fmt.Sprintf("%s\nRequestId:%s\nTime:%s", message, reqID, time.Now().UTC().Format(time.RFC3339Nano)),
	}
	body, err := xml.Marshal(env)
	if err != nil {
		return err
	}
	full := append([]byte(xml.Header), body...)
	w.Header().Set("Content-Type", ContentTypeAzureXML)
	headOnly := r != nil && r.Method == http.MethodHead
	if !headOnly {
		w.Header().Set("Content-Length", strconv.Itoa(len(full)))
	}
	w.WriteHeader(status)
	if headOnly {
		return nil
	}
	_, err = w.Write(full)
	return err
}
