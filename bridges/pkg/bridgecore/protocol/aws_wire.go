package protocol

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"
)

const (
	ContentTypeAWSJSON10 = "application/x-amz-json-1.0"
	ContentTypeAWSJSON11 = "application/x-amz-json-1.1"
	ContentTypeAWSXML    = "text/xml"
	ContentTypeS3XML     = "application/xml"
)

// AWSJSONResponseOptions configures optional AWS JSON wire headers.
type AWSJSONResponseOptions struct {
	// Version must be "1.0" or "1.1" (defaults to "1.0").
	Version string
	// IncludeCRC32 emits x-amz-crc32 (decimal IEEE CRC-32 of wire bytes).
	// Mandatory for DynamoDB; omitted for SQS/EventBridge/KMS/SecretsManager/SSM.
	IncludeCRC32 bool
	// RequestID overrides the generated x-amzn-RequestId header.
	RequestID string
	// QueryError emits x-amzn-query-error when non-empty (e.g., SQS @awsQueryCompatible).
	QueryError string
	// SecurityCacheControl emits KMS-style or SSM-style cache-control headers when set.
	CacheControl string
	Pragma       string
	Expires      string
}

// WriteAWSJSONResponse marshals v as JSON and writes an AWS JSON 1.0/1.1 response
// with exact headers (Content-Type, x-amzn-RequestId, optional x-amz-crc32, Content-Length).
func WriteAWSJSONResponse(w http.ResponseWriter, status int, v any, opts AWSJSONResponseOptions) error {
	var body []byte
	var err error
	if v == nil {
		body = []byte("{}")
	} else {
		body, err = json.Marshal(v)
		if err != nil {
			return err
		}
	}
	return WriteAWSJSONRaw(w, status, body, opts)
}

// WriteAWSJSONRaw writes pre-marshaled JSON bytes with AWS JSON wire headers.
func WriteAWSJSONRaw(w http.ResponseWriter, status int, body []byte, opts AWSJSONResponseOptions) error {
	ct := ContentTypeAWSJSON10
	if opts.Version == "1.1" {
		ct = ContentTypeAWSJSON11
	}
	reqID := opts.RequestID
	if reqID == "" {
		reqID = uuid.NewString()
	}

	h := w.Header()
	h.Set("Content-Type", ct)
	h.Set("X-Amzn-RequestId", reqID)
	if opts.IncludeCRC32 {
		h.Set("X-Amz-Crc32", FormatAWSCrc32Header(CRC32IEEE(body)))
	}
	if opts.QueryError != "" {
		h.Set("X-Amzn-Query-Error", opts.QueryError)
	}
	if opts.CacheControl != "" {
		h.Set("Cache-Control", opts.CacheControl)
	}
	if opts.Pragma != "" {
		h.Set("Pragma", opts.Pragma)
	}
	if opts.Expires != "" {
		h.Set("Expires", opts.Expires)
	}
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, err := w.Write(body)
	return err
}

// WriteAWSJSONError writes an AWS JSON 1.0/1.1 error body {"__type":..., "message":...}.
func WriteAWSJSONError(w http.ResponseWriter, status int, errType, message string, opts AWSJSONResponseOptions) error {
	payload := struct {
		Type    string `json:"__type"`
		Message string `json:"message"`
	}{
		Type:    errType,
		Message: message,
	}
	return WriteAWSJSONResponse(w, status, payload, opts)
}

// IsAWSQueryMode reports whether the client sent x-amzn-query-mode: true
// (used by AWS SDKs negotiating @awsQueryCompatible error headers on SQS JSON 1.0).
func IsAWSQueryMode(r *http.Request) bool {
	if r == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(r.Header.Get("x-amzn-query-mode")), "true")
}

// WithAWSCRC32 wraps an http.Handler so that every response body written by next
// is buffered, checksummed with IEEE CRC-32, and stamped with x-amz-crc32 before
// flushing headers and bytes to the client.
func WithAWSCRC32(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bw := &crc32ResponseBuffer{
			header: make(http.Header),
			status: http.StatusOK,
		}
		next.ServeHTTP(bw, r)

		dst := w.Header()
		for k, vals := range bw.header {
			cp := make([]string, len(vals))
			copy(cp, vals)
			dst[k] = cp
		}
		body := bw.buf.Bytes()
		if dst.Get("Content-Type") == "" {
			dst.Set("Content-Type", "application/octet-stream")
		}
		dst.Set("X-Content-Type-Options", "nosniff")
		dst.Set("X-Amz-Crc32", FormatAWSCrc32Header(CRC32IEEE(body)))
		dst.Set("Content-Length", strconv.Itoa(len(body)))
		w.WriteHeader(bw.status)
		if r.Method != http.MethodHead && len(body) > 0 {
			_, _ = w.Write(body)
		}
	})
}

type crc32ResponseBuffer struct {
	header      http.Header
	buf         bytes.Buffer
	status      int
	wroteHeader bool
}

func (b *crc32ResponseBuffer) Header() http.Header { return b.header }

func (b *crc32ResponseBuffer) WriteHeader(code int) {
	if !b.wroteHeader {
		b.status = code
		b.wroteHeader = true
	}
}

func (b *crc32ResponseBuffer) Write(p []byte) (int, error) {
	if !b.wroteHeader {
		b.WriteHeader(http.StatusOK)
	}
	return b.buf.Write(p)
}

// AWSResponseMetadata represents the standard <ResponseMetadata><RequestId>...</RequestId></ResponseMetadata>
// element in AWS Query/XML responses (STS, SNS, legacy SQS).
type AWSResponseMetadata struct {
	RequestID string `xml:"RequestId"`
}

// AWSQueryXMLOptions configures AWS Query/XML response headers.
type AWSQueryXMLOptions struct {
	RequestID         string
	ExtendedRequestID string // STS x-amz-sts-extended-request-id
}

// WriteAWSQueryXMLResponse marshals v as UTF-8 XML and writes it with text/xml
// and x-amzn-RequestId headers.
func WriteAWSQueryXMLResponse(w http.ResponseWriter, status int, v any, opts AWSQueryXMLOptions) error {
	body, err := xml.Marshal(v)
	if err != nil {
		return err
	}
	reqID := opts.RequestID
	if reqID == "" {
		reqID = uuid.NewString()
	}
	full := append([]byte(xml.Header), body...)
	h := w.Header()
	h.Set("Content-Type", ContentTypeAWSXML)
	h.Set("X-Amzn-RequestId", reqID)
	if opts.ExtendedRequestID != "" {
		h.Set("X-Amz-Sts-Extended-Request-Id", opts.ExtendedRequestID)
	}
	h.Set("Content-Length", strconv.Itoa(len(full)))
	w.WriteHeader(status)
	_, err = w.Write(full)
	return err
}

// AWSQueryErrorEnvelope is the canonical <ErrorResponse> XML body for SNS, STS, and legacy SQS.
type AWSQueryErrorEnvelope struct {
	XMLName   xml.Name           `xml:"ErrorResponse"`
	Xmlns     string             `xml:"xmlns,attr,omitempty"`
	Error     AWSQueryErrorEntry `xml:"Error"`
	RequestID string             `xml:"RequestId"`
}

// AWSQueryErrorEntry is the nested <Error> element inside AWSQueryErrorEnvelope.
type AWSQueryErrorEntry struct {
	Type    string `xml:"Type"`
	Code    string `xml:"Code"`
	Message string `xml:"Message"`
}

// WriteAWSQueryXMLError writes an AWS Query <ErrorResponse> XML document.
func WriteAWSQueryXMLError(w http.ResponseWriter, status int, xmlns, code, message, reqID string) error {
	if reqID == "" {
		reqID = uuid.NewString()
	}
	errType := "Sender"
	if status >= 500 {
		errType = "Receiver"
	}
	env := AWSQueryErrorEnvelope{
		Xmlns: xmlns,
		Error: AWSQueryErrorEntry{
			Type:    errType,
			Code:    code,
			Message: message,
		},
		RequestID: reqID,
	}
	return WriteAWSQueryXMLResponse(w, status, env, AWSQueryXMLOptions{RequestID: reqID})
}

// S3ErrorEnvelope is the canonical S3 REST-XML <Error> body.
type S3ErrorEnvelope struct {
	XMLName    xml.Name `xml:"Error"`
	Code       string   `xml:"Code"`
	Message    string   `xml:"Message"`
	BucketName string   `xml:"BucketName,omitempty"`
	Key        string   `xml:"Key,omitempty"`
	Resource   string   `xml:"Resource,omitempty"`
	RequestID  string   `xml:"RequestId"`
	HostID     string   `xml:"HostId"`
}

// NewS3RequestID generates a 16-character uppercase hexadecimal S3 x-amz-request-id.
func NewS3RequestID() string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	return strings.ToUpper(hex.EncodeToString(b[:]))
}

// NewS3HostID generates a Base64-encoded S3 x-amz-id-2 extended host identifier.
func NewS3HostID() string {
	var b [48]byte
	_, _ = rand.Read(b[:])
	return base64.StdEncoding.EncodeToString(b[:])
}

// SetS3CommonHeaders stamps x-amz-request-id and x-amz-id-2 on an S3 HTTP response.
func SetS3CommonHeaders(h http.Header, requestID, hostID string) (string, string) {
	if requestID == "" {
		requestID = NewS3RequestID()
	}
	if hostID == "" {
		hostID = NewS3HostID()
	}
	h.Set("X-Amz-Request-Id", requestID)
	h.Set("X-Amz-Id-2", hostID)
	return requestID, hostID
}

// FormatS3ETag returns a double-quoted ETag value matching S3 wire format (e.g. `"d41d8cd9..."`).
func FormatS3ETag(raw string) string {
	trimmed := strings.Trim(strings.TrimSpace(raw), `"`)
	return `"` + trimmed + `"`
}

// WriteS3ErrorXML writes an S3 REST-XML <Error> response with x-amz-request-id
// and x-amz-id-2 headers. When headOnly is true, writes status and headers with an empty body.
func WriteS3ErrorXML(w http.ResponseWriter, status int, env S3ErrorEnvelope, headOnly bool) error {
	reqID, hostID := SetS3CommonHeaders(w.Header(), env.RequestID, env.HostID)
	env.RequestID = reqID
	env.HostID = hostID

	body, err := xml.Marshal(env)
	if err != nil {
		return err
	}
	full := append([]byte(xml.Header), body...)
	w.Header().Set("Content-Type", ContentTypeS3XML)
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

// SetKMSSecurityHeaders sets the cache-prevention headers observed on live AWS KMS responses.
func SetKMSSecurityHeaders(h http.Header) {
	h.Set("Cache-Control", "no-cache, no-store, must-revalidate, private")
	h.Set("Pragma", "no-cache")
	h.Set("Expires", "0")
}

// SetSSMSecurityHeaders sets the cache-prevention header observed on live AWS SSM responses.
func SetSSMSecurityHeaders(h http.Header) {
	h.Set("Cache-Control", "no-store")
}
