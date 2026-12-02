package protocol

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"sync"
)

// Protocol identifies the canonical inbound wire protocol classified for a request.
type Protocol string

const (
	ProtocolAMQPWebSocket   Protocol = "amqp_websocket"
	ProtocolAWSEventStream  Protocol = "aws_eventstream"
	ProtocolSmithyRPCv2CBOR Protocol = "smithy_rpc_v2_cbor"
	ProtocolAWSCBOR11       Protocol = "aws_cbor_1_1"
	ProtocolAWSJSON10       Protocol = "aws_json_1_0"
	ProtocolAWSJSON11       Protocol = "aws_json_1_1"
	ProtocolAWSJSONGeneric  Protocol = "aws_json_generic"
	ProtocolAWSQuery        Protocol = "aws_query"
	ProtocolAzureREST       Protocol = "azure_rest"
	ProtocolAWSS3RESTXML    Protocol = "aws_s3_rest_xml"
	ProtocolUnknown         Protocol = "unknown"
)

// MaxQueryFormBytes bounds the amount of application/x-www-form-urlencoded body
// inspected by Classify when detecting AWS Query Action= parameters.
const MaxQueryFormBytes = 1 << 20 // 1 MiB

// ErrQueryFormTooLarge is returned when an AWS Query form body exceeds MaxQueryFormBytes.
var ErrQueryFormTooLarge = errors.New("protocol: aws query form body exceeds maximum inspectable size")

// ErrConflictingQueryParams is returned when an AWS Query request specifies
// conflicting Action or Version values across URL query parameters and/or an
// application/x-www-form-urlencoded POST form body.
var ErrConflictingQueryParams = errors.New("protocol: conflicting Action or Version between URL query and form body")

// Classification holds the deterministic protocol classification and routing
// metadata extracted from an HTTP request.
type Classification struct {
	Protocol           Protocol
	Service            string
	TargetPrefix       string
	Operation          string
	APIVersion         string
	AzureSurface       string
	Bucket             string
	Key                string
	Subresource        string
	Subprotocol        string
	ExpectsEventStream bool
	IsAWSChunked       bool
	ContentType        string
}

type classificationContextKey struct{}

// WithClassification attaches a Classification to a context.
func WithClassification(ctx context.Context, c Classification) context.Context {
	return context.WithValue(ctx, classificationContextKey{}, c)
}

// ClassificationFromContext extracts a Classification from ctx, if present.
func ClassificationFromContext(ctx context.Context) (Classification, bool) {
	if ctx == nil {
		return Classification{}, false
	}
	c, ok := ctx.Value(classificationContextKey{}).(Classification)
	return c, ok
}

// s3Subresources lists S3 query subresources in deterministic precedence order.
// "partNumber" precedes "uploadId" so UploadPart / UploadPartCopy requests
// (?partNumber=N&uploadId=...) deterministically classify as "partNumber".
var s3Subresources = []string{
	"partNumber",
	"uploads",
	"uploadId",
	"delete",
	"tagging",
	"list-type",
	"versions",
	"versioning",
	"location",
	"lifecycle",
	"acl",
	"retention",
	"legal-hold",
	"object-lock",
	"notification",
}

type readCloser struct {
	io.Reader
	io.Closer
}

// Classify deterministically classifies an HTTP request across the 11-tier
// protocol precedence hierarchy.
//
// If Classify inspects an application/x-www-form-urlencoded body to detect an
// AWS Query Action= parameter, it buffers at most MaxQueryFormBytes and restores
// r.Body and r.GetBody with the exact original bytes so downstream handlers and
// SigV4 verifiers observe the untouched body stream.
func Classify(r *http.Request) (Classification, error) {
	if r == nil || r.URL == nil {
		return Classification{Protocol: ProtocolUnknown}, nil
	}

	mediaType := parseMediaType(r.Header.Get("Content-Type"))
	accept := strings.ToLower(r.Header.Get("Accept"))
	expectsEventStream := strings.Contains(accept, ContentTypeEventStream)

	// Priority 1: AMQP 1.0 over WebSockets (AMQPWSB10)
	if IsAMQPWebSocketUpgrade(r) {
		return Classification{
			Protocol:    ProtocolAMQPWebSocket,
			Service:     "servicebus",
			Subprotocol: AMQPWebSocketSubprotocol,
			ContentType: mediaType,
		}, nil
	}

	// Priority 2: AWS Binary EventStream inbound framing
	if mediaType == ContentTypeEventStream {
		prefix, op := parseAmzTarget(r.Header.Get("X-Amz-Target"))
		return Classification{
			Protocol:           ProtocolAWSEventStream,
			Service:            serviceFromTargetPrefix(prefix),
			TargetPrefix:       prefix,
			Operation:          op,
			ExpectsEventStream: true,
			ContentType:        mediaType,
		}, nil
	}

	// Priority 3: Smithy rpc-v2-cbor
	if strings.EqualFold(strings.TrimSpace(r.Header.Get("Smithy-Protocol")), SmithyProtocolRPCv2CBOR) ||
		(r.Method == http.MethodPost && mediaType == ContentTypeCBOR && isSmithyRPCPath(r.URL.Path)) {
		svc, op := parseSmithyRPCPath(r.URL.Path)
		return Classification{
			Protocol:           ProtocolSmithyRPCv2CBOR,
			Service:            serviceFromTargetPrefix(svc),
			TargetPrefix:       svc,
			Operation:          op,
			ExpectsEventStream: expectsEventStream || isEventStreamOp(op),
			ContentType:        mediaType,
		}, nil
	}

	// Priority 4: Legacy AWS CBOR 1.1 (application/x-amz-cbor-1.1)
	if mediaType == ContentTypeAWSCBOR11 {
		prefix, op := parseAmzTarget(r.Header.Get("X-Amz-Target"))
		return Classification{
			Protocol:           ProtocolAWSCBOR11,
			Service:            serviceFromTargetPrefix(prefix),
			TargetPrefix:       prefix,
			Operation:          op,
			ExpectsEventStream: expectsEventStream || isEventStreamOp(op),
			ContentType:        mediaType,
		}, nil
	}

	// Priority 5: AWS JSON 1.0
	if mediaType == ContentTypeAWSJSON10 {
		prefix, op := parseAmzTarget(r.Header.Get("X-Amz-Target"))
		return Classification{
			Protocol:           ProtocolAWSJSON10,
			Service:            serviceFromTargetPrefix(prefix),
			TargetPrefix:       prefix,
			Operation:          op,
			ExpectsEventStream: expectsEventStream || isEventStreamOp(op),
			ContentType:        mediaType,
		}, nil
	}

	// Priority 6: AWS JSON 1.1
	if mediaType == ContentTypeAWSJSON11 {
		prefix, op := parseAmzTarget(r.Header.Get("X-Amz-Target"))
		return Classification{
			Protocol:           ProtocolAWSJSON11,
			Service:            serviceFromTargetPrefix(prefix),
			TargetPrefix:       prefix,
			Operation:          op,
			ExpectsEventStream: expectsEventStream || isEventStreamOp(op),
			ContentType:        mediaType,
		}, nil
	}

	// Priority 7: AWS JSON Generic (X-Amz-Target with dot even on application/json)
	if target := strings.TrimSpace(r.Header.Get("X-Amz-Target")); strings.Contains(target, ".") {
		prefix, op := parseAmzTarget(target)
		return Classification{
			Protocol:           ProtocolAWSJSONGeneric,
			Service:            serviceFromTargetPrefix(prefix),
			TargetPrefix:       prefix,
			Operation:          op,
			ExpectsEventStream: expectsEventStream || isEventStreamOp(op),
			ContentType:        mediaType,
		}, nil
	}

	// Priority 8: AWS Query / XML (POST form or GET ?Action=...)
	if c, matched, err := classifyAWSQuery(r, mediaType); err != nil {
		return Classification{}, err
	} else if matched {
		return c, nil
	}

	// Priority 9: Azure Versioned REST
	if c, matched := classifyAzureREST(r, mediaType); matched {
		return c, nil
	}

	// Priority 9.5: AWS Bedrock Runtime REST JSON & EventStream
	if c, matched := classifyAWSBedrock(r, mediaType, expectsEventStream); matched {
		return c, nil
	}

	// Priority 10: AWS S3 REST-XML
	if c, matched := classifyAWSS3(r, mediaType); matched {
		return c, nil
	}

	// If Accept explicitly asks for EventStream and nothing else matched.
	if expectsEventStream {
		return Classification{
			Protocol:           ProtocolAWSEventStream,
			ExpectsEventStream: true,
			ContentType:        mediaType,
		}, nil
	}

	// Priority 11: Unknown
	return Classification{
		Protocol:    ProtocolUnknown,
		ContentType: mediaType,
	}, nil
}

func classifyAWSQuery(r *http.Request, mediaType string) (Classification, bool, error) {
	if r.Method != http.MethodGet && r.Method != http.MethodPost {
		return Classification{}, false, nil
	}

	q := r.URL.Query()
	qAction, err := singleNonEmptyQueryValue(q, "Action")
	if err != nil {
		return Classification{}, false, err
	}
	qVersion, err := singleNonEmptyQueryValue(q, "Version")
	if err != nil {
		return Classification{}, false, err
	}

	var formAction, formVersion string
	if r.Method == http.MethodPost && r.Body != nil && (mediaType == "application/x-www-form-urlencoded" || mediaType == "") {
		limited := io.LimitReader(r.Body, MaxQueryFormBytes+1)
		raw, err := io.ReadAll(limited)
		if err != nil {
			return Classification{}, false, fmt.Errorf("protocol: reading aws query form body: %w", err)
		}
		// Always restore r.Body so downstream readers see untouched bytes.
		origBody := r.Body
		if int64(len(raw)) > MaxQueryFormBytes {
			r.Body = readCloser{
				Reader: io.MultiReader(bytes.NewReader(raw), origBody),
				Closer: origBody,
			}
			if mediaType == "application/x-www-form-urlencoded" || qAction != "" {
				return Classification{}, false, ErrQueryFormTooLarge
			}
			return Classification{}, false, nil
		}
		_ = origBody.Close()
		r.Body = io.NopCloser(bytes.NewReader(raw))
		r.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(raw)), nil
		}

		if len(raw) > 0 {
			vals, parseErr := url.ParseQuery(string(raw))
			formAction, err = singleNonEmptyQueryValue(vals, "Action")
			if err != nil {
				return Classification{}, false, err
			}
			formVersion, err = singleNonEmptyQueryValue(vals, "Version")
			if err != nil {
				return Classification{}, false, err
			}
			if parseErr != nil && formAction == "" && qAction == "" {
				return Classification{}, false, nil
			}
		}
	}

	if qAction != "" && formAction != "" && qAction != formAction {
		return Classification{}, false, ErrConflictingQueryParams
	}
	if qVersion != "" && formVersion != "" && qVersion != formVersion {
		return Classification{}, false, ErrConflictingQueryParams
	}

	action := qAction
	if action == "" {
		action = formAction
	}
	if action == "" {
		return Classification{}, false, nil
	}

	version := qVersion
	if version == "" {
		version = formVersion
	}

	return Classification{
		Protocol:    ProtocolAWSQuery,
		Service:     inferAWSQueryService(version, action),
		Operation:   action,
		APIVersion:  version,
		ContentType: mediaType,
	}, true, nil
}

func singleNonEmptyQueryValue(vals url.Values, key string) (string, error) {
	var found string
	for _, v := range vals[key] {
		if v == "" {
			continue
		}
		if found != "" && found != v {
			return "", ErrConflictingQueryParams
		}
		found = v
	}
	return found, nil
}

func inferAWSQueryService(version, action string) string {
	switch version {
	case "2011-06-15":
		return "sts"
	case "2010-03-31":
		return "sns"
	case "2012-11-05":
		return "sqs"
	case "2010-08-01":
		return "cloudwatch"
	}
	switch {
	case strings.HasPrefix(action, "AssumeRole") || action == "GetCallerIdentity" || action == "GetSessionToken":
		return "sts"
	case strings.Contains(action, "Topic") || action == "Publish" || action == "PublishBatch" || strings.Contains(action, "Subscription") || action == "Subscribe" || action == "Unsubscribe":
		return "sns"
	case strings.Contains(action, "Queue") || strings.Contains(action, "Message"):
		return "sqs"
	case action == "PutMetricData":
		return "cloudwatch"
	default:
		return "aws-query"
	}
}

func classifyAzureREST(r *http.Request, mediaType string) (Classification, bool) {
	q := r.URL.Query()
	xmsVer := strings.TrimSpace(r.Header.Get("x-ms-version"))
	apiVer := strings.TrimSpace(q.Get("api-version"))
	lowerPath := strings.ToLower(r.URL.Path)

	hasAzureAuth := false
	for _, rawAuth := range r.Header.Values("Authorization") {
		a := strings.TrimSpace(rawAuth)
		if strings.HasPrefix(a, "SharedKey ") ||
			strings.HasPrefix(a, "SharedKeyLite ") ||
			strings.HasPrefix(a, "SharedAccessSignature ") ||
			isCosmosAuthHeader(a) {
			hasAzureAuth = true
			break
		}
	}

	isAzure := xmsVer != "" ||
		apiVer != "" ||
		r.Header.Get("x-ms-date") != "" ||
		r.Header.Get("aeg-sas-key") != "" ||
		r.Header.Get("aeg-sas-token") != "" ||
		r.Header.Get("aeg-event-type") != "" ||
		r.Header.Get("api-key") != "" ||
		(strings.HasPrefix(lowerPath, "/openai/") && extractSigV4Service(r) == "") ||
		(isOpenAIV1Path(lowerPath) && isEntraSafe(r)) ||
		(isAzureWorkflowsPath(lowerPath) && extractSigV4Service(r) == "") ||
		(isEntraGraphPath(lowerPath) && isEntraSafe(r)) ||
		isEventGridPath(r, lowerPath) ||
		hasHeaderPrefix(r.Header, "X-Ms-Documentdb-") ||
		hasHeaderPrefix(r.Header, "X-Ms-Cosmos-") ||
		hasHeaderPrefix(r.Header, "X-Ms-Blob-") ||
		hasAzureAuth

	if !isAzure {
		return Classification{}, false
	}

	version := xmsVer
	if version == "" {
		version = apiVer
	}
	surface := detectAzureSurface(r, mediaType)
	return Classification{
		Protocol:     ProtocolAzureREST,
		Service:      "azure-" + surface,
		APIVersion:   version,
		AzureSurface: surface,
		ContentType:  mediaType,
	}, true
}

func hasAnyCosmosAuthHeader(h http.Header) bool {
	for _, rawAuth := range h.Values("Authorization") {
		if isCosmosAuthHeader(rawAuth) {
			return true
		}
	}
	return false
}

func hasAnyAuthPrefix(h http.Header, prefix string) bool {
	for _, rawAuth := range h.Values("Authorization") {
		if strings.HasPrefix(strings.TrimSpace(rawAuth), prefix) {
			return true
		}
	}
	return false
}

func isBearerAuthHeader(authHdr string) bool {
	trimmed := strings.TrimSpace(authHdr)
	if trimmed == "" {
		return false
	}
	if strings.EqualFold(trimmed, "Bearer") {
		return true
	}
	return len(trimmed) > 6 && strings.EqualFold(trimmed[:6], "Bearer") && (trimmed[6] == ' ' || trimmed[6] == '\t')
}

func isCosmosAuthHeader(auth string) bool {
	trimmed := strings.TrimSpace(auth)
	if trimmed == "" {
		return false
	}
	lower := strings.ToLower(trimmed)
	if !strings.Contains(lower, "=") && !strings.Contains(lower, "%3d") {
		return false
	}
	if isBearerAuthHeader(trimmed) ||
		strings.HasPrefix(lower, "aws4-") ||
		strings.HasPrefix(lower, "sharedkey ") ||
		strings.HasPrefix(lower, "sharedkeylite ") ||
		strings.HasPrefix(lower, "sharedaccesssignature ") {
		return false
	}
	for _, part := range strings.Split(strings.ReplaceAll(trimmed, "%26", "&"), "&") {
		k, v, ok := splitCosmosAuthKV(part)
		if !ok {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(k), "type") {
			tv := strings.ToLower(strings.TrimSpace(v))
			if tv == "master" || tv == "aad" {
				return true
			}
		}
	}
	return false
}

func splitCosmosAuthKV(part string) (string, string, bool) {
	eqIdx := strings.IndexByte(part, '=')
	pctIdx := indexFoldASCII(part, "%3d")
	var rawK, rawV string
	switch {
	case eqIdx >= 0 && (pctIdx < 0 || eqIdx < pctIdx):
		rawK, rawV = part[:eqIdx], part[eqIdx+1:]
	case pctIdx >= 0:
		rawK, rawV = part[:pctIdx], part[pctIdx+3:]
	default:
		return "", "", false
	}
	if uk, err := url.PathUnescape(rawK); err == nil {
		rawK = uk
	}
	if uv, err := url.PathUnescape(rawV); err == nil {
		rawV = uv
	}
	return rawK, rawV, true
}

func indexFoldASCII(s, sub string) int {
	if len(sub) == 0 {
		return 0
	}
	if len(s) < len(sub) {
		return -1
	}
	for i := 0; i <= len(s)-len(sub); i++ {
		if strings.EqualFold(s[i:i+len(sub)], sub) {
			return i
		}
	}
	return -1
}

func detectAzureSurface(r *http.Request, mediaType string) string {
	path := strings.ToLower(r.URL.Path)
	q := r.URL.Query()

	switch {
	case hasHeaderPrefix(r.Header, "X-Ms-Documentdb-") ||
		hasHeaderPrefix(r.Header, "X-Ms-Cosmos-") ||
		hasAnyCosmosAuthHeader(r.Header) ||
		strings.HasPrefix(path, "/dbs") ||
		path == "/addresses" ||
		(path == "/" && q.Get("comp") == "" && q.Get("restype") == "" && !hasHeaderPrefix(r.Header, "X-Ms-Blob-")):
		return "cosmos"
	case r.Header.Get("aeg-sas-key") != "" ||
		r.Header.Get("aeg-sas-token") != "" ||
		r.Header.Get("aeg-event-type") != "" ||
		r.Header.Get("ce-specversion") != "" ||
		mediaType == "application/cloudevents+json" ||
		mediaType == "application/cloudevents-batch+json" ||
		isEventGridPath(r, path):
		return "eventgrid"
	case strings.Contains(r.Header.Get("Accept"), "odata=") ||
		strings.Contains(r.Header.Get("Content-Type"), "odata=") ||
		r.Header.Get("DataServiceVersion") != "" ||
		path == "/tables" || strings.HasPrefix(path, "/tables(") ||
		strings.HasSuffix(path, "/tables") || strings.Contains(path, "/tables(") ||
		strings.HasSuffix(path, "/$batch") ||
		strings.Contains(mediaType, "multipart/mixed") ||
		strings.HasSuffix(path, "()") ||
		isTableEntityPath(path) ||
		(strings.HasPrefix(path, "/bridge/") && !hasHeaderPrefix(r.Header, "X-Ms-Blob-")):
		return "table"
	case strings.HasPrefix(path, "/secrets") || strings.HasPrefix(path, "/keys") || strings.HasPrefix(path, "/certificates") || strings.HasPrefix(path, "/deletedsecrets"):
		return "keyvault"
	case strings.HasPrefix(path, "/kv") || strings.HasPrefix(path, "/locks") || strings.HasPrefix(path, "/snapshots") || strings.HasPrefix(path, "/labels") || strings.HasPrefix(path, "/revisions"):
		return "appconfig"
	case strings.HasPrefix(path, "/openai/") || isOpenAIV1Path(path):
		return "openai"
	case isAzureWorkflowsPath(path):
		return "logicapps"
	case isEntraOIDCOrGraphPath(path) && isEntraSafe(r):
		return "entra"
	case hasHeaderPrefix(r.Header, "X-Ms-Blob-") || q.Get("restype") == "container" || q.Get("comp") == "block" || q.Get("comp") == "blocklist":
		return "blob"
	case strings.Contains(path, "/messages") && (q.Get("popreceipt") != "" || q.Get("numofmessages") != "" || mediaType == "application/xml" || r.Method == http.MethodPost || r.Method == http.MethodDelete):
		return "queue"
	case hasAnyAuthPrefix(r.Header, "SharedAccessSignature "):
		return "servicebus-rest"
	case r.Header.Get("api-key") != "":
		return "openai"
	default:
		return "blob"
	}
}

func isOpenAIV1Path(lowerPath string) bool {
	trimmed := strings.TrimSuffix(lowerPath, "/")
	switch trimmed {
	case "/v1/responses", "/v1/chat/completions", "/v1/embeddings":
		return true
	default:
		return false
	}
}

func isAzureWorkflowsPath(lowerPath string) bool {
	return (strings.HasPrefix(lowerPath, "/workflows/") && strings.Contains(lowerPath, "/triggers/")) ||
		strings.HasPrefix(lowerPath, "/runtime/webhooks/durabletask")
}

func isEntraSafe(r *http.Request) bool {
	if r == nil {
		return false
	}
	if extractSigV4Service(r) != "" {
		return false
	}
	if IsAWSChunkedRequest(r) ||
		r.Header.Get("x-amz-content-sha256") != "" ||
		r.Header.Get("x-amz-copy-source") != "" ||
		r.Header.Get("x-amz-tagging") != "" ||
		r.Header.Get("x-amz-acl") != "" ||
		hasHeaderPrefix(r.Header, "X-Amz-Checksum-") ||
		hasHeaderPrefix(r.Header, "X-Amz-Meta-") ||
		hasHeaderPrefix(r.Header, "X-Ms-Blob-") {
		return false
	}
	if r.URL != nil {
		q := r.URL.Query()
		for _, k := range s3Subresources {
			if q.Has(k) {
				return false
			}
		}
		if q.Get("restype") != "" || q.Get("comp") != "" {
			return false
		}
	}
	return true
}

func isEntraGraphPath(lowerPath string) bool {
	return strings.HasPrefix(lowerPath, "/v1.0/") ||
		lowerPath == "/v1.0" ||
		strings.HasPrefix(lowerPath, "/beta/") ||
		lowerPath == "/beta"
}

func isEntraOIDCOrGraphPath(lowerPath string) bool {
	if isEntraGraphPath(lowerPath) {
		return true
	}
	return lowerPath == "/.well-known/openid-configuration" ||
		strings.HasSuffix(lowerPath, "/.well-known/openid-configuration") ||
		lowerPath == "/.well-known/jwks.json" ||
		strings.HasSuffix(lowerPath, "/.well-known/jwks.json") ||
		lowerPath == "/jwks.json" ||
		strings.HasSuffix(lowerPath, "/discovery/v2.0/keys") ||
		strings.HasPrefix(lowerPath, "/oauth2/") ||
		strings.Contains(lowerPath, "/oauth2/v2.0/") ||
		strings.HasPrefix(lowerPath, "/_blocking/")
}

func isTableEntityPath(path string) bool {
	return strings.Contains(path, "(") &&
		strings.HasSuffix(path, ")") &&
		(strings.Contains(path, "partitionkey=") || strings.Contains(path, "rowkey="))
}

func isEventGridPath(r *http.Request, path string) bool {
	if path == "/_shim/webhook" {
		return true
	}
	if r == nil || r.URL == nil {
		return false
	}
	q := r.URL.Query()
	if hasHeaderPrefix(r.Header, "X-Ms-Blob-") || q.Get("restype") != "" || q.Get("comp") != "" || strings.TrimSpace(r.Header.Get("x-ms-version")) != "" {
		return false
	}
	if path == "/api/events" || strings.HasSuffix(path, "/api/events") {
		return true
	}
	if strings.Contains(path, "/topics/") || strings.Contains(path, "/domains/") {
		for _, suffix := range []string{":publish", ":receive", ":acknowledge", ":release", ":reject", ":renewlock"} {
			if strings.HasSuffix(path, suffix) {
				return true
			}
		}
	}
	return strings.HasPrefix(path, "/topics/") || strings.HasPrefix(path, "/domains/") || strings.Contains(path, "/eventsubscriptions")
}

func classifyAWSBedrock(r *http.Request, mediaType string, expectsEventStream bool) (Classification, bool) {
	sigv4Svc := extractSigV4Service(r)
	lowerPath := strings.ToLower(r.URL.Path)
	op, expectsStream, isBedrockRoute := bedrockOperationFromPath(lowerPath)

	isBedrockSigV4 := sigv4Svc == "bedrock" || sigv4Svc == "bedrock-runtime"
	isBedrockREST := r.Method == http.MethodPost && isBedrockRoute && sigv4Svc != "s3"

	if !isBedrockSigV4 && !isBedrockREST {
		return Classification{}, false
	}

	return Classification{
		Protocol:           ProtocolAWSJSONGeneric,
		Service:            "bedrock",
		Operation:          op,
		ExpectsEventStream: expectsEventStream || expectsStream,
		ContentType:        mediaType,
	}, true
}

func bedrockOperationFromPath(lowerPath string) (op string, expectsStream bool, isPath bool) {
	switch {
	case strings.HasPrefix(lowerPath, "/model/") && strings.HasSuffix(lowerPath, "/converse"):
		return "Converse", false, true
	case strings.HasPrefix(lowerPath, "/model/") && strings.HasSuffix(lowerPath, "/converse-stream"):
		return "ConverseStream", true, true
	case strings.HasPrefix(lowerPath, "/model/") && strings.HasSuffix(lowerPath, "/invoke"):
		return "InvokeModel", false, true
	case strings.HasPrefix(lowerPath, "/model/") && strings.HasSuffix(lowerPath, "/invoke-with-response-stream"):
		return "InvokeModelWithResponseStream", true, true
	case strings.HasPrefix(lowerPath, "/guardrail/") && strings.HasSuffix(lowerPath, "/apply"):
		return "ApplyGuardrail", false, true
	default:
		return "", false, false
	}
}

func extractSigV4Service(r *http.Request) string {
	if r == nil {
		return ""
	}
	for _, rawAuth := range r.Header.Values("Authorization") {
		authHdr := strings.TrimSpace(rawAuth)
		if strings.HasPrefix(authHdr, "AWS4-HMAC-SHA256 ") {
			rest := strings.TrimSpace(authHdr[len("AWS4-HMAC-SHA256"):])
			for _, field := range strings.Split(rest, ",") {
				k, v, ok := strings.Cut(strings.TrimSpace(field), "=")
				if ok && strings.TrimSpace(k) == "Credential" {
					if svc := sigV4ServiceFromCredential(strings.TrimSpace(v)); svc != "" {
						return svc
					}
				}
			}
		}
	}
	if r.URL != nil {
		if cred := strings.TrimSpace(r.URL.Query().Get("X-Amz-Credential")); cred != "" {
			return sigV4ServiceFromCredential(cred)
		}
	}
	return ""
}

func sigV4ServiceFromCredential(cred string) string {
	parts := strings.Split(cred, "/")
	if len(parts) == 5 && parts[4] == "aws4_request" {
		return strings.ToLower(strings.TrimSpace(parts[3]))
	}
	return ""
}

func classifyAWSS3(r *http.Request, mediaType string) (Classification, bool) {
	sigv4Svc := extractSigV4Service(r)
	if sigv4Svc != "" && sigv4Svc != "s3" {
		return Classification{}, false
	}
	if r.Method == http.MethodPost && sigv4Svc != "s3" {
		if _, _, isBedrock := bedrockOperationFromPath(strings.ToLower(r.URL.Path)); isBedrock {
			return Classification{}, false
		}
	}

	q := r.URL.Query()
	hasS3Auth := false
	hasSigV4Auth := false
	for _, rawAuth := range r.Header.Values("Authorization") {
		trimmedAuth := strings.TrimSpace(rawAuth)
		if strings.Contains(trimmedAuth, "/s3/aws4_request") {
			hasS3Auth = true
		}
		if strings.HasPrefix(trimmedAuth, "AWS4-HMAC-SHA256 ") {
			hasSigV4Auth = true
		}
	}
	isChunked := IsAWSChunkedRequest(r)

	matched := hasS3Auth ||
		strings.Contains(q.Get("X-Amz-Credential"), "/s3/aws4_request") ||
		isChunked ||
		r.Header.Get("x-amz-content-sha256") != "" ||
		r.Header.Get("x-amz-decoded-content-length") != "" ||
		r.Header.Get("x-amz-copy-source") != "" ||
		r.Header.Get("x-amz-tagging") != "" ||
		r.Header.Get("x-amz-acl") != "" ||
		hasHeaderPrefix(r.Header, "X-Amz-Checksum-") ||
		hasHeaderPrefix(r.Header, "X-Amz-Meta-")

	subresource := ""
	for _, k := range s3Subresources {
		if q.Has(k) {
			subresource = k
			matched = true
			break
		}
	}

	if !matched && hasSigV4Auth {
		matched = true
	}

	if !matched {
		return Classification{}, false
	}

	bucket, key := SplitBucketKey(r.URL.Path)
	return Classification{
		Protocol:     ProtocolAWSS3RESTXML,
		Service:      "s3",
		Bucket:       bucket,
		Key:          key,
		Subresource:  subresource,
		IsAWSChunked: isChunked,
		ContentType:  mediaType,
	}, true
}

// SplitBucketKey splits a path-style URL path into bucket and object key.
func SplitBucketKey(path string) (bucket, key string) {
	trimmed := strings.TrimPrefix(path, "/")
	if trimmed == "" {
		return "", ""
	}
	idx := strings.IndexByte(trimmed, '/')
	if idx < 0 {
		return trimmed, ""
	}
	return trimmed[:idx], trimmed[idx+1:]
}

func parseMediaType(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	mt, _, err := mime.ParseMediaType(raw)
	if err == nil {
		return strings.ToLower(strings.TrimSpace(mt))
	}
	if semi := strings.IndexByte(raw, ';'); semi >= 0 {
		raw = raw[:semi]
	}
	return strings.ToLower(strings.TrimSpace(raw))
}

func parseAmzTarget(target string) (prefix, op string) {
	target = strings.TrimSpace(target)
	if target == "" {
		return "", ""
	}
	idx := strings.LastIndexByte(target, '.')
	if idx < 0 {
		return target, ""
	}
	return target[:idx], target[idx+1:]
}

func isSmithyRPCPath(path string) bool {
	svc, op := parseSmithyRPCPath(path)
	return svc != "" && op != ""
}

func parseSmithyRPCPath(path string) (service, operation string) {
	// Expected form: /service/<Service>/operation/<Operation>
	parts := strings.Split(strings.Trim(path, "/"), "/")
	if len(parts) == 4 && parts[0] == "service" && parts[2] == "operation" && parts[1] != "" && parts[3] != "" {
		return parts[1], parts[3]
	}
	return "", ""
}

func isEventStreamOp(op string) bool {
	switch op {
	case "SubscribeToShard", "ConverseStream", "InvokeModelWithResponseStream", "SelectObjectContent":
		return true
	default:
		return false
	}
}

func serviceFromTargetPrefix(prefix string) string {
	p := strings.ToLower(prefix)
	switch {
	case strings.HasPrefix(p, "dynamodbstreams"):
		return "dynamodbstreams"
	case strings.HasPrefix(p, "dynamodb"):
		return "dynamodb"
	case strings.HasPrefix(p, "amazonsqs"):
		return "sqs"
	case p == "awsevents" || p == "cloudwatchevents":
		return "events"
	case strings.HasPrefix(p, "kinesis"):
		return "kinesis"
	case p == "secretsmanager":
		return "secretsmanager"
	case p == "amazonssm":
		return "ssm"
	case p == "trentservice":
		return "kms"
	case strings.HasPrefix(p, "graniteservice"):
		return "cloudwatch"
	case p == "awsstepfunctions" || p == "amazonstatesservice":
		return "states"
	case p == "awscognitoidentityproviderservice":
		return "cognito-idp"
	case p == "awscognitoidentityservice":
		return "cognito-identity"
	default:
		return p
	}
}

func hasHeaderPrefix(h http.Header, canonicalPrefix string) bool {
	lowerPrefix := strings.ToLower(canonicalPrefix)
	for k := range h {
		if strings.HasPrefix(strings.ToLower(k), lowerPrefix) {
			return true
		}
	}
	return false
}

// Demuxer classifies inbound HTTP requests, injects the Classification into
// r.Context(), and dispatches to the handler registered for that Protocol.
type Demuxer struct {
	mu       sync.RWMutex
	handlers map[Protocol]http.Handler
	fallback http.Handler
	onError  func(http.ResponseWriter, *http.Request, error)
}

// NewDemuxer creates a new empty protocol Demuxer.
func NewDemuxer() *Demuxer {
	return &Demuxer{
		handlers: make(map[Protocol]http.Handler),
	}
}

// Handle registers an http.Handler for the specified Protocol.
func (d *Demuxer) Handle(p Protocol, h http.Handler) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if h == nil {
		delete(d.handlers, p)
		return
	}
	d.handlers[p] = h
}

// Default sets the fallback handler invoked when no protocol-specific handler
// is registered (including ProtocolUnknown).
func (d *Demuxer) Default(h http.Handler) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.fallback = h
}

// OnError sets an optional error handler invoked if Classify returns an error
// (for example ErrQueryFormTooLarge).
func (d *Demuxer) OnError(fn func(http.ResponseWriter, *http.Request, error)) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.onError = fn
}

// ServeHTTP classifies r, attaches the Classification to r.Context(), and
// routes to the matching handler.
func (d *Demuxer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c, err := Classify(r)
	if err != nil {
		d.mu.RLock()
		onErr := d.onError
		d.mu.RUnlock()
		if onErr != nil {
			onErr(w, r, err)
			return
		}
		status := http.StatusBadRequest
		if errors.Is(err, ErrQueryFormTooLarge) {
			status = http.StatusRequestEntityTooLarge
		}
		w.Header().Set("X-Bridge-Error-Origin", "bridge-validation")
		http.Error(w, err.Error(), status)
		return
	}

	req := r.WithContext(WithClassification(r.Context(), c))

	d.mu.RLock()
	h, ok := d.handlers[c.Protocol]
	fb := d.fallback
	d.mu.RUnlock()

	if ok && h != nil {
		h.ServeHTTP(w, req)
		return
	}
	if fb != nil {
		fb.ServeHTTP(w, req)
		return
	}
	w.Header().Set("X-Bridge-Error-Origin", "bridge-unsupported")
	http.Error(w, fmt.Sprintf("unsupported protocol: %s", c.Protocol), http.StatusNotImplemented)
}
