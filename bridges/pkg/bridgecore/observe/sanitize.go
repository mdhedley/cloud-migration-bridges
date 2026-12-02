package observe

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	CaptureSchemaV1 = "bridge.capture.v1"
	SummarySchemaV1 = "bridge.observe.summary.v1"
)

// RawPair is the unsanitized HTTP request/response input passed to SanitizeCapture.
type RawPair struct {
	Timestamp       time.Time
	BridgeID        string
	SourceOp        string
	Method          string
	Path            string
	Query           string
	RequestHeaders  http.Header
	RequestBody     []byte
	StatusCode      int
	ResponseHeaders http.Header
	ResponseBody    []byte
	LatencyMS       float64
	SemanticGuard   string
	UnmappedFeature string
}

// CaptureRecord represents one pre-sanitized bridge.capture.v1 NDJSON record.
type CaptureRecord struct {
	Schema          string              `json:"schema"`
	Timestamp       string              `json:"timestamp"`
	BridgeID        string              `json:"bridgeId"`
	SourceOp        string              `json:"sourceOp"`
	Method          string              `json:"method"`
	Path            string              `json:"path"`
	Query           string              `json:"query,omitempty"`
	RequestHeaders  map[string][]string `json:"requestHeaders"`
	RequestBody     string              `json:"requestBody,omitempty"`
	RequestBodyB64  string              `json:"requestBodyBase64,omitempty"`
	StatusCode      int                 `json:"statusCode"`
	ResponseHeaders map[string][]string `json:"responseHeaders"`
	ResponseBody    string              `json:"responseBody,omitempty"`
	ResponseBodyB64 string              `json:"responseBodyBase64,omitempty"`
	LatencyMS       float64             `json:"latencyMs"`
	SemanticGuard   string              `json:"semanticGuard,omitempty"`
	UnmappedFeature string              `json:"unmappedFeature,omitempty"`
}

var safeWireHeaders = map[string]bool{
	"accept":                 true,
	"content-length":         true,
	"content-type":           true,
	"etag":                   true,
	"retry-after":            true,
	"smithy-protocol":        true,
	"transfer-encoding":      true,
	"x-amz-acl":              true,
	"x-amz-crc32":            true,
	"x-amz-id-2":             true,
	"x-amz-request-id":       true,
	"x-amz-target":           true,
	"x-amzn-query-error":     true,
	"x-amzn-query-mode":      true,
	"x-amzn-requestid":       true,
	"x-bridge-error-origin":  true,
	"x-ms-activity-id":       true,
	"x-ms-consistency-level": true,
	"x-ms-error-code":        true,
	"x-ms-request-id":        true,
	"x-ms-retry-after-ms":    true,
	"x-ms-substatus":         true,
	"x-ms-version":           true,
}

var sensitiveQueryParams = map[string]bool{
	"sig":                  true,
	"signature":            true,
	"sksig":                true,
	"x-amz-signature":      true,
	"x-amz-security-token": true,
	"x-amz-credential":     true,
	"token":                true,
	"access_token":         true,
	"id_token":             true,
	"webidentitytoken":     true,
	"code":                 true,
	"secret":               true,
	"password":             true,
	"sas":                  true,
	"awsaccesskeyid":       true,
	"securitytoken":        true,
	"key":                  true,
}

// Explicit strict allowlist of known safe AWS/Azure query & form protocol keys.
// Credential/token/signature keys (sig, sksig, sas, token, secret, password, key,
// x-amz-signature, x-amz-security-token, etc.) MUST NEVER be allowlisted here.
var safeQueryParamKeys = map[string]bool{
	// AWS Query / SQS / SNS / STS / Workflows
	"action":              true,
	"version":             true,
	"queueurl":            true,
	"queuename":           true,
	"topicarn":            true,
	"subscriptionarn":     true,
	"maxnumberofmessages": true,
	"visibilitytimeout":   true,
	"waittimeseconds":     true,
	"receipthandle":       true,
	"delayseconds":        true,
	"nexttoken":           true,
	"maxresults":          true,
	"reason":              true,

	// AWS S3 protocol query parameters
	"list-type":                    true,
	"prefix":                       true,
	"delimiter":                    true,
	"max-keys":                     true,
	"continuation-token":           true,
	"marker":                       true,
	"start-after":                  true,
	"encoding-type":                true,
	"fetch-owner":                  true,
	"uploads":                      true,
	"uploadid":                     true,
	"partnumber":                   true,
	"max-parts":                    true,
	"part-number-marker":           true,
	"key-marker":                   true,
	"upload-id-marker":             true,
	"versionid":                    true,
	"versions":                     true,
	"version-id-marker":            true,
	"delete":                       true,
	"acl":                          true,
	"lifecycle":                    true,
	"versioning":                   true,
	"tagging":                      true,
	"policy":                       true,
	"policy-status":                true,
	"cors":                         true,
	"encryption":                   true,
	"logging":                      true,
	"notification":                 true,
	"object-lock":                  true,
	"legal-hold":                   true,
	"retention":                    true,
	"location":                     true,
	"accelerate":                   true,
	"requestpayment":               true,
	"replication":                  true,
	"ownershipcontrols":            true,
	"publicaccessblock":            true,
	"intelligent-tiering":          true,
	"analytics":                    true,
	"metrics":                      true,
	"inventory":                    true,
	"attributes":                   true,
	"select":                       true,
	"select-type":                  true,
	"restore":                      true,
	"torrent":                      true,
	"response-content-type":        true,
	"response-content-language":    true,
	"response-expires":             true,
	"response-cache-control":       true,
	"response-content-disposition": true,
	"response-content-encoding":    true,

	// Safe AWS SigV4 presigned metadata keys (x-amz-credential value is redacted via sensitiveQueryParams)
	"x-amz-algorithm":     true,
	"x-amz-credential":    true,
	"x-amz-date":          true,
	"x-amz-expires":       true,
	"x-amz-signedheaders": true,
	"x-amz-checksum-mode": true,
	"x-amz-user-agent":    true,

	// Azure Storage / Blob / Cosmos / Service Bus / Table OData query parameters
	"api-version":   true,
	"comp":          true,
	"restype":       true,
	"timeout":       true,
	"include":       true,
	"showonly":      true,
	"nextmarker":    true,
	"blockid":       true,
	"blocklisttype": true,
	"snapshot":      true,
	"prevsnapshot":  true,
	"sharesnapshot": true,
	"sv":            true,
	"ss":            true,
	"srt":           true,
	"sp":            true,
	"se":            true,
	"st":            true,
	"spr":           true,
	"sr":            true,
	"si":            true,
	"sip":           true,
	"skoid":         true,
	"sktid":         true,
	"skt":           true,
	"ske":           true,
	"sks":           true,
	"skv":           true,
	"rsct":          true,
	"rscd":          true,
	"rsce":          true,
	"rscl":          true,
	"rscc":          true,
	"$filter":       true,
	"$select":       true,
	"$top":          true,
	"$skip":         true,
	"$orderby":      true,
}

var safePathKeywords = map[string]bool{
	"dbs": true, "colls": true, "docs": true, "sprocs": true, "udfs": true,
	"triggers": true, "pkranges": true, "offers": true, "queues": true,
	"messages": true, "topics": true, "subscriptions": true, "openai": true,
	"deployments": true, "chat": true, "completions": true, "embeddings": true,
	"responses": true, "v1": true, "v1.0": true, ".well-known": true,
	"openid-configuration": true, "keys": true, "secrets": true, "kv": true,
	"batches": true, "events": true, "api": true, "users": true,
}

// Known AWS/Azure structural JSON keys preserved while all scalar values and
// non-structural user keys (like Item attribute names) are sanitized.
var structuralJSONKeys = map[string]bool{
	"TableName": true, "IndexName": true, "Key": true, "Keys": true, "Item": true, "Items": true,
	"Attributes": true, "AttributeUpdates": true, "Responses": true,
	"UnprocessedItems": true, "UnprocessedKeys": true, "RequestItems": true,
	"TransactItems": true, "Put": true, "Get": true, "Update": true, "Delete": true,
	"ConditionCheck": true, "ConditionExpression": true, "FilterExpression": true,
	"KeyConditionExpression": true, "UpdateExpression": true, "ProjectionExpression": true,
	"ExpressionAttributeNames": true, "ExpressionAttributeValues": true,
	"ConsistentRead": true, "ScanIndexForward": true, "Limit": true,
	"ExclusiveStartKey": true, "LastEvaluatedKey": true, "Count": true,
	"ScannedCount": true, "ConsumedCapacity": true, "ReturnValues": true,
	"ReturnConsumedCapacity": true, "ReturnValuesOnConditionCheckFailure": true,
	"ReturnItemCollectionMetrics": true, "Select": true, "Statement": true, "Statements": true,
	"S": true, "N": true, "B": true, "BOOL": true, "NULL": true,
	"M": true, "L": true, "SS": true, "NS": true, "BS": true,
	"Plaintext": true, "CiphertextBlob": true, "KeyId": true, "KeySpec": true,
	"EncryptionContext": true, "SecretId": true, "SecretString": true, "SecretBinary": true,
	"VersionId": true, "VersionStage": true, "ARN": true, "Name": true, "Value": true,
	"Parameter": true, "Parameters": true, "Path": true, "Recursive": true,
	"QueueUrl": true, "QueueName": true, "MessageBody": true, "MessageAttributes": true,
	"MessageGroupId": true, "MessageDeduplicationId": true, "ReceiptHandle": true,
	"VisibilityTimeout": true, "MaxNumberOfMessages": true, "WaitTimeSeconds": true,
	"Entries": true, "Id": true, "Successful": true, "Failed": true,
	"TopicArn": true, "Subject": true, "Message": true, "Messages": true, "DataType": true,
	"StringValue": true, "BinaryValue": true, "StringListValues": true, "BinaryListValues": true,
	"PutRequest": true, "DeleteRequest": true, "Action": true,
	"Type": true, "Version": true, "LastModifiedDate": true,
	"Tags": true, "tags": true,
	"query": true, "parameters": true, "name": true, "value": true,
	"id": true, "_rid": true, "_self": true, "_etag": true, "_ts": true,
	"Documents": true, "_count": true, "Continuation": true,
	"code": true, "message": true, "__type": true, "error": true, "Error": true,
	"CancellationReasons": true, "Code": true,
	"PartitionKey": true, "RowKey": true, "odata.metadata": true, "odata.etag": true,
	"NextToken": true, "MaxResults": true, "StreamName": true, "ShardId": true,
	"Records": true, "Data": true, "Detail": true, "DetailType": true, "Source": true,
	"EventBusName": true, "stateMachineArn": true, "input": true, "executionArn": true,
	"status": true, "modelId": true, "messages": true, "role": true, "content": true,
	"text": true,
}

var ddbAttrValueTags = map[string]bool{
	"S": true, "N": true, "B": true, "BOOL": true, "NULL": true,
	"M": true, "L": true, "SS": true, "NS": true, "BS": true,
}

var sqsMsgAttrValueTags = map[string]bool{
	"DataType": true, "StringValue": true, "BinaryValue": true,
	"StringListValues": true, "BinaryListValues": true,
}

var (
	accountIDRe       = regexp.MustCompile(`\b\d{12}\b`)
	safeAPIVersionRe  = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}(-preview)?$`)
	safeOpTokenRe     = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)
	safeErrTypeRe     = regexp.MustCompile(`^[A-Za-z0-9._#-]{1,128}$`)
	awsSecretPrefixRe = regexp.MustCompile(`(?i)(akia|asia|bearer\s|sig=|x-amz-signature)`)
)

// SanitizeCapture deterministically scrubs all scalars, credentials, tokens,
// SAS signatures, KMS/Secrets Manager payloads, and 12-digit AWS account IDs
// before any capture record enters a buffer or disk writer.
func SanitizeCapture(in RawPair) (*CaptureRecord, error) {
	ts := in.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	} else {
		ts = ts.UTC()
	}

	method := strings.ToUpper(strings.TrimSpace(in.Method))
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions:
	case "":
		method = http.MethodPost
	default:
		method = sanitizeString(method)
	}

	reqHeaders := sanitizeHeaders(in.RequestHeaders)
	respHeaders := sanitizeHeaders(in.ResponseHeaders)

	reqBody, reqB64 := sanitizeBody(in.RequestHeaders.Get("Content-Type"), in.RequestBody, false)
	respBody, respB64 := sanitizeBody(in.ResponseHeaders.Get("Content-Type"), in.ResponseBody, in.StatusCode >= 400)

	return &CaptureRecord{
		Schema:          CaptureSchemaV1,
		Timestamp:       ts.Format(time.RFC3339Nano),
		BridgeID:        sanitizeSafeTag(in.BridgeID, "bridge"),
		SourceOp:        sanitizeSafeTag(in.SourceOp, "unknown"),
		Method:          method,
		Path:            sanitizePath(in.Path),
		Query:           sanitizeQuery(in.Query),
		RequestHeaders:  reqHeaders,
		RequestBody:     reqBody,
		RequestBodyB64:  reqB64,
		StatusCode:      in.StatusCode,
		ResponseHeaders: respHeaders,
		ResponseBody:    respBody,
		ResponseBodyB64: respB64,
		LatencyMS:       in.LatencyMS,
		SemanticGuard:   sanitizeSafeTag(in.SemanticGuard, ""),
		UnmappedFeature: sanitizeSafeTag(in.UnmappedFeature, ""),
	}, nil
}

func sanitizeSafeTag(v, fallback string) string {
	trimmed := strings.TrimSpace(v)
	if trimmed == "" {
		return fallback
	}
	if safeOpTokenRe.MatchString(trimmed) && !awsSecretPrefixRe.MatchString(trimmed) && !accountIDRe.MatchString(trimmed) {
		return trimmed
	}
	return sanitizeString(trimmed)
}

func sanitizeHeaders(h http.Header) map[string][]string {
	out := make(map[string][]string, len(h))
	if len(h) == 0 {
		return out
	}
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		lower := strings.ToLower(strings.TrimSpace(k))
		vals := h[k]
		if len(vals) == 0 {
			continue
		}
		switch lower {
		case "authorization":
			redacted := make([]string, len(vals))
			for i, v := range vals {
				lv := strings.ToLower(strings.TrimSpace(v))
				switch {
				case strings.HasPrefix(lv, "bearer"):
					redacted[i] = "<REDACTED_BEARER>"
				case strings.HasPrefix(lv, "sharedkey"), strings.HasPrefix(lv, "sharedaccesssignature"):
					redacted[i] = "<REDACTED_AZURE_AUTH>"
				default:
					redacted[i] = "<REDACTED_SIGV4>"
				}
			}
			out[lower] = redacted
		case "x-amz-security-token":
			out[lower] = []string{"<REDACTED_STS_TOKEN>"}
		case "proxy-authorization", "x-bridge-actor-token", "x-api-key", "api-key",
			"ocp-apim-subscription-key", "aeg-sas-key", "aeg-sas-token",
			"x-ms-copy-source-authorization", "cookie", "set-cookie", "x-vault-token":
			out[lower] = []string{"<REDACTED_TOKEN>"}
		case "x-ms-copy-source":
			sanitized := make([]string, len(vals))
			for i, v := range vals {
				sanitized[i] = sanitizeCopySourceURL(v)
			}
			out[lower] = sanitized
		default:
			if safeWireHeaders[lower] {
				cleaned := make([]string, len(vals))
				for i, v := range vals {
					if lower == "content-type" || lower == "x-amz-acl" || lower == "x-ms-version" ||
						lower == "x-bridge-error-origin" || lower == "smithy-protocol" || lower == "x-ms-consistency-level" ||
						lower == "x-amz-crc32" || lower == "x-ms-substatus" || lower == "content-length" {
						if safeWireValue(v) {
							cleaned[i] = v
						} else {
							cleaned[i] = sanitizeString(v)
						}
					} else {
						if safeWireValue(v) && len(v) <= 128 {
							cleaned[i] = scrubAccountIDs(v)
						} else {
							cleaned[i] = sanitizeString(v)
						}
					}
				}
				out[lower] = cleaned
			} else {
				// Non-allowlisted headers: sanitize key if non-standard and always sanitize values.
				sanitizedVals := make([]string, len(vals))
				for i, v := range vals {
					sanitizedVals[i] = sanitizeString(v)
				}
				safeKey := lower
				if !safeOpTokenRe.MatchString(lower) || awsSecretPrefixRe.MatchString(lower) {
					safeKey = sanitizeKey(lower)
				}
				out[safeKey] = sanitizedVals
			}
		}
	}
	return out
}

func safeWireValue(v string) bool {
	if awsSecretPrefixRe.MatchString(v) || accountIDRe.MatchString(v) {
		return false
	}
	return !strings.ContainsAny(v, "\r\n")
}

func sanitizeCopySourceURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return sanitizeString(raw)
	}
	u.User = nil
	if u.Host != "" {
		u.Host = "redacted.host.invalid"
	}
	u.Path = sanitizePath(u.Path)
	u.RawQuery = sanitizeQuery(u.RawQuery)
	return u.String()
}

func sanitizePath(p string) string {
	if p == "" || p == "/" {
		return "/"
	}
	parts := strings.Split(p, "/")
	for i, seg := range parts {
		if seg == "" {
			continue
		}
		if safePathKeywords[strings.ToLower(seg)] && !awsSecretPrefixRe.MatchString(seg) {
			continue
		}
		parts[i] = fmt.Sprintf("seg_len%d_%s", len(seg), shortHash4("path:"+seg))
	}
	return strings.Join(parts, "/")
}

func sanitizeQuery(rawQuery string) string {
	if strings.TrimSpace(rawQuery) == "" {
		return ""
	}
	vals, err := url.ParseQuery(rawQuery)
	if err != nil {
		return "q=" + sanitizeString(rawQuery)
	}
	keys := make([]string, 0, len(vals))
	for k := range vals {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	out := url.Values{}
	for _, k := range keys {
		lower := strings.ToLower(k)
		safeKey := k
		if !safeQueryParamKeys[lower] {
			safeKey = sanitizeKey(k)
		}
		vs := vals[k]
		sanitized := make([]string, len(vs))
		for i, v := range vs {
			switch {
			case sensitiveQueryParams[lower]:
				if lower == "sig" || lower == "signature" || lower == "sksig" || lower == "x-amz-signature" || lower == "sas" {
					sanitized[i] = "<REDACTED_SAS>"
				} else {
					sanitized[i] = "<REDACTED_TOKEN>"
				}
			case lower == "api-version" && safeAPIVersionRe.MatchString(v):
				sanitized[i] = v
			case lower == "version" && safeAPIVersionRe.MatchString(v):
				sanitized[i] = v
			case (lower == "action" || lower == "restype" || lower == "comp") &&
				safeOpTokenRe.MatchString(v) && len(v) <= 40 && !awsSecretPrefixRe.MatchString(v) && !accountIDRe.MatchString(v):
				sanitized[i] = v
			default:
				sanitized[i] = sanitizeString(v)
			}
		}
		out[safeKey] = sanitized
	}
	return out.Encode()
}

func sanitizeBody(contentType string, raw []byte, allowErrCode bool) (textBody, b64Body string) {
	if len(raw) == 0 {
		return "", ""
	}
	ct := strings.ToLower(strings.TrimSpace(contentType))
	trimmed := bytes.TrimSpace(raw)

	if strings.Contains(ct, "json") || (len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[')) {
		if sanitized, ok := sanitizeJSON(trimmed, allowErrCode); ok {
			return string(sanitized), ""
		}
	}
	if strings.Contains(ct, "xml") || (len(trimmed) > 0 && trimmed[0] == '<') {
		if sanitized, ok := sanitizeXML(trimmed); ok {
			return string(sanitized), ""
		}
	}
	if strings.Contains(ct, "x-www-form-urlencoded") {
		return sanitizeQuery(string(trimmed)), ""
	}
	if utf8.Valid(raw) {
		return fmt.Sprintf("body_len%d_%s", len(raw), shortHash4(string(raw))), ""
	}
	synth := syntheticBytes(len(raw))
	return "", base64.StdEncoding.EncodeToString(synth)
}

func sanitizeJSON(raw []byte, allowErrCode bool) ([]byte, bool) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	// Ensure no trailing garbage after the JSON root value.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, false
	}
	sanitized := sanitizeJSONValue("", v, modeNormal, allowErrCode)
	out, err := json.Marshal(sanitized)
	if err != nil {
		return nil, false
	}
	return out, true
}

type jsonMapMode int

const (
	modeNormal jsonMapMode = iota
	modeUserMap
	modeUserAttrMap
	modeAttrValue
	modeMsgAttrMap
	modeMsgAttrValue
	modeTableMap
	modeResponsesTableMap
	modeAttrUpdatesMap
	modeAttrUpdateEntry
	modeCosmosParam
	modeCosmosParamMap
)

func isDDBAttrValueMap(m map[string]any) bool {
	if len(m) == 0 {
		return false
	}
	for k := range m {
		if !ddbAttrValueTags[k] {
			return false
		}
	}
	return true
}

func sanitizeJSONValue(parentKey string, v any, mode jsonMapMode, allowErrCode bool) any {
	switch val := v.(type) {
	case map[string]any:
		out := make(map[string]any, len(val))
		for k, child := range val {
			var outKey string
			var childMode jsonMapMode

			switch mode {
			case modeNormal:
				if structuralJSONKeys[k] {
					outKey = k
					switch k {
					case "Item", "Items", "Key", "Keys", "Attributes",
						"ExclusiveStartKey", "LastEvaluatedKey", "ExpressionAttributeValues":
						childMode = modeUserAttrMap
					case "ExpressionAttributeNames", "EncryptionContext", "Data", "Tags", "tags":
						childMode = modeUserMap
					case "MessageAttributes":
						childMode = modeMsgAttrMap
					case "AttributeUpdates":
						childMode = modeAttrUpdatesMap
					case "RequestItems", "UnprocessedItems", "UnprocessedKeys":
						childMode = modeTableMap
					case "Responses":
						if _, isMap := child.(map[string]any); isMap {
							childMode = modeResponsesTableMap
						} else {
							childMode = modeNormal
						}
					case "parameters":
						if _, isMap := child.(map[string]any); isMap {
							childMode = modeCosmosParamMap
						} else {
							childMode = modeCosmosParam
						}
					default:
						childMode = modeNormal
					}
				} else {
					outKey = sanitizeKey(k)
					childMode = modeUserMap
				}

			case modeUserAttrMap:
				if parentKey == "ExpressionAttributeValues" && strings.HasPrefix(k, ":") {
					outKey = ":v_" + shortHash4("exprval:"+k)
				} else {
					outKey = sanitizeKey(k)
				}
				childMode = modeAttrValue

			case modeAttrValue:
				if ddbAttrValueTags[k] {
					outKey = k
					switch k {
					case "M":
						childMode = modeUserAttrMap
					case "L":
						childMode = modeAttrValue
					default:
						childMode = modeUserMap
					}
				} else {
					outKey = sanitizeKey(k)
					childMode = modeUserMap
				}

			case modeMsgAttrMap:
				outKey = sanitizeKey(k)
				childMode = modeMsgAttrValue

			case modeMsgAttrValue:
				if sqsMsgAttrValueTags[k] {
					outKey = k
				} else {
					outKey = sanitizeKey(k)
				}
				childMode = modeUserMap

			case modeTableMap:
				outKey = sanitizeKey(k)
				childMode = modeNormal

			case modeResponsesTableMap:
				outKey = sanitizeKey(k)
				childMode = modeUserAttrMap

			case modeAttrUpdatesMap:
				outKey = sanitizeKey(k)
				childMode = modeAttrUpdateEntry

			case modeAttrUpdateEntry:
				if k == "Action" || k == "Value" {
					outKey = k
					if k == "Value" {
						childMode = modeAttrValue
					} else {
						childMode = modeUserMap
					}
				} else {
					outKey = sanitizeKey(k)
					childMode = modeUserMap
				}

			case modeCosmosParam:
				switch k {
				case "name":
					outKey = "name"
					childMode = modeCosmosParam
				case "value":
					outKey = "value"
					childMode = modeUserMap
				default:
					outKey = sanitizeKey(k)
					childMode = modeUserMap
				}

			case modeCosmosParamMap:
				if strings.HasPrefix(k, "@") {
					outKey = "@p_" + shortHash4("param:"+k)
				} else {
					outKey = sanitizeKey(k)
				}
				childMode = modeUserMap

			default: // modeUserMap
				if parentKey == "ExpressionAttributeNames" && strings.HasPrefix(k, "#") {
					outKey = "#n_" + shortHash4("exprname:"+k)
				} else {
					outKey = sanitizeKey(k)
				}
				childMode = modeUserMap
			}

			out[outKey] = sanitizeJSONValue(k, child, childMode, allowErrCode)
		}
		return out

	case []any:
		out := make([]any, len(val))
		for i, elem := range val {
			elemMode := mode
			if mode == modeNormal && parentKey == "Parameters" {
				if m, ok := elem.(map[string]any); ok && isDDBAttrValueMap(m) {
					elemMode = modeAttrValue
				}
			}
			out[i] = sanitizeJSONValue(parentKey, elem, elemMode, allowErrCode)
		}
		return out

	case string:
		lowerKey := strings.ToLower(parentKey)
		switch {
		case lowerKey == "plaintext" || lowerKey == "ciphertextblob" || lowerKey == "secretbinary" ||
			lowerKey == "binaryvalue" || lowerKey == "binarylistvalues" ||
			parentKey == "B" || parentKey == "BS":
			return sanitizeBase64String(val)
		case lowerKey == "secretstring":
			return sanitizeSecretString(val)
		case parentKey == "N" || parentKey == "NS":
			return syntheticNumberString(val)
		case mode == modeCosmosParam && parentKey == "name":
			trimmed := strings.TrimSpace(val)
			paramName := strings.TrimPrefix(trimmed, "@")
			return "@p_" + shortHash4("param:@"+paramName)
		case mode == modeNormal && (parentKey == "FilterExpression" || parentKey == "KeyConditionExpression" ||
			parentKey == "UpdateExpression" || parentKey == "ConditionExpression" ||
			parentKey == "ProjectionExpression"):
			return sanitizeDynamoDBExpression(val)
		case mode == modeNormal && (parentKey == "query" || parentKey == "Statement"):
			return sanitizeCosmosSQLString(val)
		case parentKey == "__type" || parentKey == "code" || parentKey == "Code":
			if allowErrCode && mode == modeNormal {
				trimmed := strings.TrimSpace(val)
				if trimmed != "" && safeErrTypeRe.MatchString(trimmed) && !awsSecretPrefixRe.MatchString(trimmed) && !accountIDRe.MatchString(trimmed) {
					return trimmed
				}
				return sanitizeSafeTag(val, "Error")
			}
			return sanitizeString(val)
		default:
			return sanitizeString(val)
		}

	case json.Number:
		return json.Number(syntheticNumberString(val.String()))

	case bool, nil:
		return val

	default:
		return sanitizeString(fmt.Sprintf("%v", val))
	}
}

func sanitizeXML(raw []byte) ([]byte, bool) {
	dec := xml.NewDecoder(bytes.NewReader(raw))
	var buf bytes.Buffer
	enc := xml.NewEncoder(&buf)
	depth := 0
	hasRoot := false
	for {
		tok, err := dec.Token()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, false
		}
		switch t := tok.(type) {
		case xml.StartElement:
			hasRoot = true
			depth++
			attrs := make([]xml.Attr, len(t.Attr))
			for i, a := range t.Attr {
				attrs[i] = a
				if !strings.EqualFold(a.Name.Local, "xmlns") && !strings.EqualFold(a.Name.Space, "xmlns") {
					attrs[i].Value = sanitizeString(a.Value)
				}
			}
			t.Attr = attrs
			if err := enc.EncodeToken(t); err != nil {
				return nil, false
			}
		case xml.EndElement:
			depth--
			if err := enc.EncodeToken(t); err != nil {
				return nil, false
			}
		case xml.CharData:
			trimmed := strings.TrimSpace(string(t))
			if trimmed == "" {
				if err := enc.EncodeToken(t); err != nil {
					return nil, false
				}
			} else {
				if err := enc.EncodeToken(xml.CharData(sanitizeString(trimmed))); err != nil {
					return nil, false
				}
			}
		case xml.Comment:
			if err := enc.EncodeToken(xml.Comment("redacted")); err != nil {
				return nil, false
			}
		case xml.ProcInst:
			if strings.EqualFold(t.Target, "xml") {
				if err := enc.EncodeToken(t); err != nil {
					return nil, false
				}
			}
		case xml.Directive:
			// Strip XML directives for safety.
		}
	}
	if !hasRoot || depth != 0 {
		return nil, false
	}
	if err := enc.Flush(); err != nil {
		return nil, false
	}
	return buf.Bytes(), true
}

func sanitizeString(s string) string {
	return fmt.Sprintf("str_len%d_%s", len(s), shortHash4("str:"+s))
}

func sanitizeSecretString(s string) string {
	return fmt.Sprintf("sec_len%d_%s", len(s), shortHash4("sec:"+s))
}

func sanitizeKey(k string) string {
	return fmt.Sprintf("key_len%d_%s", len(k), shortHash4("key:"+k))
}

func sanitizeBase64String(s string) string {
	decodedLen := len(s)
	if dec, err := base64.StdEncoding.DecodeString(s); err == nil {
		decodedLen = len(dec)
	} else if dec, err := base64.RawStdEncoding.DecodeString(s); err == nil {
		decodedLen = len(dec)
	}
	return base64.StdEncoding.EncodeToString(syntheticBytes(decodedLen))
}

func syntheticBytes(n int) []byte {
	if n <= 0 {
		return nil
	}
	if n > DefaultMaxBodyBytes {
		n = DefaultMaxBodyBytes
	}
	out := make([]byte, n)
	const pattern = "SYNTHETIC_BYTES_"
	for i := range out {
		out[i] = pattern[i%len(pattern)]
	}
	return out
}

func syntheticNumberString(raw string) string {
	if raw == "" {
		return "0"
	}
	var b strings.Builder
	b.Grow(len(raw))
	digitIdx := 0
	const digits = "42"
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		switch {
		case c >= '0' && c <= '9':
			if digitIdx == 0 && len(raw) > 1 && c == '0' && (i+1 >= len(raw) || raw[i+1] == '.') {
				b.WriteByte('0')
			} else {
				b.WriteByte(digits[digitIdx%len(digits)])
			}
			digitIdx++
		case c == '-' && i == 0:
			b.WriteByte('-')
		case c == '.':
			b.WriteByte('.')
		case c == 'e' || c == 'E':
			b.WriteByte('e')
		case c == '+' && i > 0:
			b.WriteByte('+')
		}
	}
	res := b.String()
	if res == "" || res == "-" || res == "." {
		return "42"
	}
	return res
}

func scrubAccountIDs(s string) string {
	return accountIDRe.ReplaceAllString(s, "000000000000")
}

func shortHash4(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:2])
}

// sanitizeDynamoDBExpression sanitizes a DynamoDB expression string while
// preserving deterministic token correlation with ExpressionAttributeNames
// (#n_<hash4>), ExpressionAttributeValues (:v_<hash4>), and field paths (f_<hash4>).
func sanitizeDynamoDBExpression(expr string) string {
	var out strings.Builder
	n := len(expr)
	i := 0
	needSpace := false
	emit := func(tok string, spaceBefore, spaceAfter bool) {
		if spaceBefore && needSpace && out.Len() > 0 {
			out.WriteByte(' ')
		}
		out.WriteString(tok)
		needSpace = spaceAfter
	}

	for i < n {
		ch := expr[i]
		if unicode.IsSpace(rune(ch)) {
			i++
			continue
		}
		// Quoted literal
		if ch == '\'' || ch == '"' {
			q := ch
			i++
			for i < n {
				if expr[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if expr[i] == q {
					i++
					break
				}
				i++
			}
			emit("'?'", true, true)
			continue
		}
		// Expression attribute name placeholder (#name)
		if ch == '#' {
			i++
			start := i
			for i < n && isIdentChar(expr[i]) {
				i++
			}
			emit("#n_"+shortHash4("exprname:#"+expr[start:i]), true, true)
			continue
		}
		// Expression attribute value placeholder (:val)
		if ch == ':' {
			i++
			start := i
			for i < n && isIdentChar(expr[i]) {
				i++
			}
			emit(":v_"+shortHash4("exprval::"+expr[start:i]), true, true)
			continue
		}
		// Parameter placeholder (@param) if present
		if ch == '@' {
			i++
			start := i
			for i < n && isIdentChar(expr[i]) {
				i++
			}
			emit("@p_"+shortHash4("param:@"+expr[start:i]), true, true)
			continue
		}
		// Multi-char operators
		if i+1 < n {
			two := expr[i : i+2]
			if two == "<>" || two == "<=" || two == ">=" {
				emit(two, true, true)
				i += 2
				continue
			}
		}
		switch ch {
		case '(':
			emit("(", true, false)
			i++
			continue
		case ')':
			emit(")", false, true)
			i++
			continue
		case ',':
			emit(",", false, true)
			i++
			continue
		case '[':
			i++
			for i < n && expr[i] != ']' {
				i++
			}
			if i < n && expr[i] == ']' {
				i++
			}
			emit("[0]", false, true)
			continue
		case '.':
			emit(".", false, false)
			i++
			continue
		case '=', '<', '>', '+', '-':
			emit(string(ch), true, true)
			i++
			continue
		}
		// Numeric literal
		if ch >= '0' && ch <= '9' {
			for i < n && ((expr[i] >= '0' && expr[i] <= '9') || expr[i] == '.') {
				i++
			}
			emit("0", true, true)
			continue
		}
		// Identifier / keyword / built-in function
		if isIdentStart(ch) {
			start := i
			for i < n && isIdentChar(expr[i]) {
				i++
			}
			word := expr[start:i]
			upper := strings.ToUpper(word)
			lower := strings.ToLower(word)
			j := i
			for j < n && unicode.IsSpace(rune(expr[j])) {
				j++
			}
			isCall := j < n && expr[j] == '('
			switch {
			case isCall && ddbExprBuiltins[lower]:
				emit(lower, true, false)
			case isCall:
				emit("#fn", true, false)
			case ddbExprKeywords[upper]:
				emit(upper, true, true)
			default:
				emit("f_"+shortHash4("field:"+word), true, true)
			}
			continue
		}
		i++
	}
	return strings.TrimSpace(out.String())
}

// sanitizeCosmosSQLString sanitizes a Cosmos SQL or PartiQL query string while
// preserving deterministic token correlation for @parameters (@p_<hash4>),
// #names (:v_<hash4> / #n_<hash4>), and field/alias identifiers (f_<hash4>).
func sanitizeCosmosSQLString(sql string) string {
	var out strings.Builder
	n := len(sql)
	i := 0
	needSpace := false
	emit := func(tok string, spaceBefore, spaceAfter bool) {
		if spaceBefore && needSpace && out.Len() > 0 {
			out.WriteByte(' ')
		}
		out.WriteString(tok)
		needSpace = spaceAfter
	}

	for i < n {
		ch := sql[i]
		if unicode.IsSpace(rune(ch)) {
			i++
			continue
		}
		// String literal
		if ch == '\'' || ch == '"' {
			q := ch
			i++
			for i < n {
				if sql[i] == '\\' && i+1 < n {
					i += 2
					continue
				}
				if sql[i] == q {
					if i+1 < n && sql[i+1] == q {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			emit("'?'", true, true)
			continue
		}
		// Parameter @param
		if ch == '@' {
			i++
			start := i
			for i < n && isIdentChar(sql[i]) {
				i++
			}
			emit("@p_"+shortHash4("param:@"+sql[start:i]), true, true)
			continue
		}
		// Expression attribute name (#name) if present
		if ch == '#' {
			i++
			start := i
			for i < n && isIdentChar(sql[i]) {
				i++
			}
			emit("#n_"+shortHash4("exprname:#"+sql[start:i]), true, true)
			continue
		}
		// Expression attribute value (:val) if present
		if ch == ':' {
			i++
			start := i
			for i < n && isIdentChar(sql[i]) {
				i++
			}
			emit(":v_"+shortHash4("exprval::"+sql[start:i]), true, true)
			continue
		}
		// Two-char operators
		if i+1 < n {
			two := sql[i : i+2]
			if two == "<>" || two == "!=" || two == "<=" || two == ">=" || two == "??" || two == "||" {
				emit(two, true, true)
				i += 2
				continue
			}
		}
		switch ch {
		case '(':
			emit("(", true, false)
			i++
			continue
		case ')':
			emit(")", false, true)
			i++
			continue
		case ',':
			emit(",", false, true)
			i++
			continue
		case '[':
			i++
			for i < n && sql[i] != ']' {
				i++
			}
			if i < n && sql[i] == ']' {
				i++
			}
			emit("[0]", false, true)
			continue
		case '=', '<', '>', '+', '-', '*', '/', '%', '?':
			emit(string(ch), true, true)
			i++
			continue
		}
		// Numeric literal
		if ch >= '0' && ch <= '9' {
			for i < n && ((sql[i] >= '0' && sql[i] <= '9') || sql[i] == '.' || sql[i] == 'e' || sql[i] == 'E') {
				i++
			}
			emit("0", true, true)
			continue
		}
		// Identifier / dotted path / function call / keyword
		if isIdentStart(ch) {
			start := i
			for i < n && isIdentChar(sql[i]) {
				i++
			}
			parts := []string{sql[start:i]}
			for i < n && sql[i] == '.' {
				i++
				if i < n && isIdentStart(sql[i]) {
					ps := i
					for i < n && isIdentChar(sql[i]) {
						i++
					}
					parts = append(parts, sql[ps:i])
				}
			}
			j := i
			for j < n && unicode.IsSpace(rune(sql[j])) {
				j++
			}
			isCall := j < n && sql[j] == '('

			if len(parts) == 1 {
				word := parts[0]
				upper := strings.ToUpper(word)
				if isCall {
					switch {
					case cosmosSQLBuiltins[upper]:
						emit(upper, true, false)
					case cosmosSQLKeywords[upper]:
						emit(upper, true, true)
					default:
						emit("#fn", true, false)
					}
					continue
				}
				if cosmosSQLKeywords[upper] {
					emit(upper, true, true)
					continue
				}
				emit("f_"+shortHash4("field:"+word), true, true)
				continue
			}

			if strings.EqualFold(parts[0], "udf") && isCall {
				emit("udf.#fn", true, false)
			} else if isCall {
				emit("#fn", true, false)
			} else {
				hashed := make([]string, len(parts))
				for idx, p := range parts {
					hashed[idx] = "f_" + shortHash4("field:"+p)
				}
				emit(strings.Join(hashed, "."), true, true)
			}
			continue
		}
		i++
	}
	return strings.TrimSpace(out.String())
}
