package errmap

import (
	"encoding/json"
	"encoding/xml"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// AzureFlavor selects the Azure REST wire error format.
type AzureFlavor string

const (
	AzureFlavorCosmos     AzureFlavor = "cosmos"
	AzureFlavorTable      AzureFlavor = "table"
	AzureFlavorStorageXML AzureFlavor = "storage_xml"
	AzureFlavorJSON       AzureFlavor = "json"
)

// AzureRESTOptions controls Azure REST wire error formatting.
type AzureRESTOptions struct {
	Flavor          AzureFlavor
	Version         string // echoed into x-ms-version when non-empty
	ClientRequestID string // echoed into x-ms-client-request-id when non-empty
	HeadOnly        bool
}

type azureCosmosMapping struct {
	status     int
	errorCode  string // x-ms-error-code
	bodyCode   string // JSON "code"
	subStatus  int
	retryAfter time.Duration
}

// FormatAzureREST formats err into a wire-accurate Azure REST WireResponse
// (Cosmos DB JSON + x-ms-substatus, Storage XML + x-ms-error-code, or Azure JSON).
func FormatAzureREST(err error, opts AzureRESTOptions) WireResponse {
	de := normalizeDomainError(err)

	flavor := opts.Flavor
	if flavor == "" {
		flavor = AzureFlavorJSON
	}

	reqID := de.RequestID
	if reqID == "" {
		reqID = uuid.NewString()
	}

	h := make(http.Header)
	h.Set("X-Ms-Request-Id", reqID)
	if opts.Version != "" {
		if protocol.ValidateAzureVersion(opts.Version) == nil {
			h.Set("X-Ms-Version", strings.TrimSpace(opts.Version))
		} else {
			h.Set("X-Ms-Version", protocol.DefaultAzureStorageVersion)
		}
	}
	if opts.ClientRequestID != "" {
		h.Set("X-Ms-Client-Request-Id", opts.ClientRequestID)
	}

	var wr WireResponse
	switch flavor {
	case AzureFlavorCosmos:
		mapped := mapAzureCosmosError(de.Kind)
		statusCode := mapped.status
		if de.HTTPStatus != 0 {
			statusCode = de.HTTPStatus
		}
		errCode := mapped.errorCode
		bodyCode := mapped.bodyCode
		if de.Code != "" {
			errCode = de.Code
			bodyCode = de.Code
		}
		subStatus := mapped.subStatus
		if de.HasSubStatus || de.SubStatus != 0 {
			subStatus = de.SubStatus
		}
		retryAfter := de.RetryAfter
		if retryAfter == 0 {
			retryAfter = mapped.retryAfter
		}
		msg := de.Message
		if msg == "" {
			msg = bodyCode
		}

		h.Set("Content-Type", "application/json")
		h.Set("X-Ms-Activity-Id", reqID)
		h.Set("X-Ms-Error-Code", errCode)
		h.Set("X-Ms-Substatus", strconv.Itoa(subStatus))
		if retryAfter > 0 {
			h.Set("X-Ms-Retry-After-Ms", strconv.FormatInt(retryAfter.Milliseconds(), 10))
		}
		applyExtraHeaders(h, de.ExtraHeaders)

		body, _ := json.Marshal(struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		}{
			Code:    bodyCode,
			Message: msg,
		})
		h.Set("Content-Length", strconv.Itoa(len(body)))
		wr = WireResponse{
			StatusCode: statusCode,
			Headers:    h,
			Body:       body,
		}

	case AzureFlavorTable:
		statusCode, code, defRetry := mapAzureTableError(de.Kind)
		if de.HTTPStatus != 0 {
			statusCode = de.HTTPStatus
		}
		if de.Code != "" {
			code = de.Code
		}
		retryAfter := de.RetryAfter
		if retryAfter == 0 {
			retryAfter = defRetry
		}
		msg := de.Message
		if msg == "" {
			msg = code
		}

		h.Set("Content-Type", protocol.ContentTypeAzureODataMinimal)
		h.Set("X-Ms-Error-Code", code)
		if de.HasSubStatus || de.SubStatus != 0 {
			h.Set("X-Ms-Substatus", strconv.Itoa(de.SubStatus))
		}
		if retryAfter > 0 {
			h.Set("X-Ms-Retry-After-Ms", strconv.FormatInt(retryAfter.Milliseconds(), 10))
			h.Set("Retry-After", strconv.Itoa(ceilSeconds(retryAfter)))
		}
		applyExtraHeaders(h, de.ExtraHeaders)

		body, _ := json.Marshal(map[string]any{
			"odata.error": map[string]any{
				"code": code,
				"message": map[string]string{
					"lang":  "en-US",
					"value": fmt.Sprintf("%s\nRequestId:%s\nTime:%s", msg, reqID, time.Now().UTC().Format(time.RFC3339Nano)),
				},
			},
		})
		h.Set("Content-Length", strconv.Itoa(len(body)))
		wr = WireResponse{
			StatusCode: statusCode,
			Headers:    h,
			Body:       body,
		}

	case AzureFlavorStorageXML:
		statusCode, code, defRetry := mapAzureStorageError(de.Kind)
		if de.HTTPStatus != 0 {
			statusCode = de.HTTPStatus
		}
		if de.Code != "" {
			code = de.Code
		}
		retryAfter := de.RetryAfter
		if retryAfter == 0 {
			retryAfter = defRetry
		}
		msg := de.Message
		if msg == "" {
			msg = code
		}

		h.Set("Content-Type", protocol.ContentTypeAzureXML)
		h.Set("X-Ms-Error-Code", code)
		if de.HasSubStatus || de.SubStatus != 0 {
			h.Set("X-Ms-Substatus", strconv.Itoa(de.SubStatus))
		}
		if retryAfter > 0 {
			h.Set("X-Ms-Retry-After-Ms", strconv.FormatInt(retryAfter.Milliseconds(), 10))
			h.Set("Retry-After", strconv.Itoa(ceilSeconds(retryAfter)))
		}
		applyExtraHeaders(h, de.ExtraHeaders)

		env := protocol.AzureXMLErrorEnvelope{
			Code:    code,
			Message: fmt.Sprintf("%s\nRequestId:%s\nTime:%s", msg, reqID, time.Now().UTC().Format(time.RFC3339Nano)),
		}
		rawXML, _ := xml.Marshal(env)
		body := append([]byte(xml.Header), rawXML...)
		h.Set("Content-Length", strconv.Itoa(len(body)))
		wr = WireResponse{
			StatusCode: statusCode,
			Headers:    h,
			Body:       body,
		}

	default: // AzureFlavorJSON (Event Grid, Key Vault, App Config)
		statusCode, code, defRetry := mapAzureJSONError(de.Kind)
		if de.HTTPStatus != 0 {
			statusCode = de.HTTPStatus
		}
		if de.Code != "" {
			code = de.Code
		}
		retryAfter := de.RetryAfter
		if retryAfter == 0 {
			retryAfter = defRetry
		}
		msg := de.Message
		if msg == "" {
			msg = code
		}

		h.Set("Content-Type", "application/json; charset=utf-8")
		h.Set("X-Ms-Error-Code", code)
		if de.HasSubStatus || de.SubStatus != 0 {
			h.Set("X-Ms-Substatus", strconv.Itoa(de.SubStatus))
		}
		if retryAfter > 0 {
			h.Set("X-Ms-Retry-After-Ms", strconv.FormatInt(retryAfter.Milliseconds(), 10))
			h.Set("Retry-After", strconv.Itoa(ceilSeconds(retryAfter)))
		}
		applyExtraHeaders(h, de.ExtraHeaders)

		body, _ := json.Marshal(map[string]any{
			"error": map[string]string{
				"code":    code,
				"message": msg,
			},
		})
		h.Set("Content-Length", strconv.Itoa(len(body)))
		wr = WireResponse{
			StatusCode: statusCode,
			Headers:    h,
			Body:       body,
		}
	}

	if opts.HeadOnly {
		wr.Headers.Del("Content-Length")
		wr.Body = nil
	}
	if wr.StatusCode >= http.StatusBadRequest && wr.Headers.Get(HeaderBridgeErrorOrigin) == "" {
		SetOriginHeader(wr.Headers, OriginFromError(de, wr.StatusCode))
	}
	return wr
}

// WriteAzureREST formats and writes an Azure REST error response to w.
// Automatically inherits x-ms-version and x-ms-client-request-id from r when
// omitted from opts, and emits an empty body for HEAD requests while preserving
// all x-ms-* headers.
func WriteAzureREST(w http.ResponseWriter, r *http.Request, err error, opts AzureRESTOptions) error {
	if r != nil {
		if opts.Version == "" {
			if rawV := r.Header.Get("x-ms-version"); rawV != "" {
				if protocol.ValidateAzureVersion(rawV) == nil {
					opts.Version = strings.TrimSpace(rawV)
				} else {
					opts.Version = protocol.DefaultAzureStorageVersion
				}
			}
		} else if protocol.ValidateAzureVersion(opts.Version) != nil {
			opts.Version = protocol.DefaultAzureStorageVersion
		}
		if opts.ClientRequestID == "" {
			opts.ClientRequestID = r.Header.Get("x-ms-client-request-id")
		}
		if r.Method == http.MethodHead {
			opts.HeadOnly = true
		}
	} else if opts.Version != "" && protocol.ValidateAzureVersion(opts.Version) != nil {
		opts.Version = protocol.DefaultAzureStorageVersion
	}
	wr := FormatAzureREST(err, opts)
	return wr.WriteTo(w, opts.HeadOnly)
}

func mapAzureCosmosError(kind ErrorKind) azureCosmosMapping {
	switch kind {
	case KindNotFound:
		return azureCosmosMapping{http.StatusNotFound, "NotFound", "NotFound", 0, 0}
	case KindContainerNotFound:
		// CRITICAL: x-ms-substatus 1003 distinguishes missing container/database from missing document (0).
		return azureCosmosMapping{http.StatusNotFound, "NotFound", "NotFound", 1003, 0}
	case KindAlreadyExists:
		return azureCosmosMapping{http.StatusConflict, "Conflict", "Conflict", 0, 0}
	case KindConditionalCheckFailed:
		return azureCosmosMapping{http.StatusPreconditionFailed, "PreconditionFailed", "PreconditionFailed", 0, 0}
	case KindPayloadTooLarge:
		return azureCosmosMapping{http.StatusRequestEntityTooLarge, "RequestEntityTooLarge", "RequestEntityTooLarge", 0, 0}
	case KindThrottled:
		return azureCosmosMapping{http.StatusTooManyRequests, "RequestRateTooLarge", "TooManyRequests", 3200, 250 * time.Millisecond}
	case KindAborted, KindTransactionConflict:
		// Cosmos DB HTTP 449 RetryWith signals transient write conflict.
		return azureCosmosMapping{449, "RetryWith", "RetryWith", 0, 0}
	case KindInvalidArgument, KindChecksumMismatch, KindInvalidRange:
		return azureCosmosMapping{http.StatusBadRequest, "BadRequest", "BadRequest", 0, 0}
	case KindUnauthenticated, KindExpiredToken:
		return azureCosmosMapping{http.StatusUnauthorized, "Unauthorized", "Unauthorized", 0, 0}
	case KindPermissionDenied:
		return azureCosmosMapping{http.StatusForbidden, "Forbidden", "Forbidden", 0, 0}
	case KindUnavailable, KindDeadlineExceeded:
		return azureCosmosMapping{http.StatusServiceUnavailable, "ServiceUnavailable", "ServiceUnavailable", 0, 500 * time.Millisecond}
	default:
		return azureCosmosMapping{http.StatusInternalServerError, "InternalServerError", "InternalServerError", 0, 0}
	}
}

func mapAzureStorageError(kind ErrorKind) (int, string, time.Duration) {
	switch kind {
	case KindNotFound:
		return http.StatusNotFound, "BlobNotFound", 0
	case KindContainerNotFound:
		return http.StatusNotFound, "ContainerNotFound", 0
	case KindAlreadyExists:
		return http.StatusConflict, "BlobAlreadyExists", 0
	case KindConditionalCheckFailed:
		return http.StatusPreconditionFailed, "ConditionNotMet", 0
	case KindChecksumMismatch:
		return http.StatusBadRequest, "Md5Mismatch", 0
	case KindInvalidRange:
		return http.StatusRequestedRangeNotSatisfiable, "InvalidRange", 0
	case KindPayloadTooLarge:
		return http.StatusRequestEntityTooLarge, "RequestBodyTooLarge", 0
	case KindInvalidArgument:
		return http.StatusBadRequest, "InvalidInput", 0
	case KindUnauthenticated, KindExpiredToken:
		return http.StatusForbidden, "AuthenticationFailed", 0
	case KindPermissionDenied:
		return http.StatusForbidden, "AuthorizationPermissionMismatch", 0
	case KindLockLost:
		return http.StatusNotFound, "PopReceiptMismatch", 0
	case KindThrottled, KindUnavailable, KindDeadlineExceeded:
		return http.StatusServiceUnavailable, "ServerBusy", 1 * time.Second
	default:
		return http.StatusInternalServerError, "InternalError", 0
	}
}

func mapAzureTableError(kind ErrorKind) (int, string, time.Duration) {
	switch kind {
	case KindNotFound:
		return http.StatusNotFound, "ResourceNotFound", 0
	case KindContainerNotFound:
		return http.StatusNotFound, "TableNotFound", 0
	case KindAlreadyExists:
		return http.StatusConflict, "EntityAlreadyExists", 0
	case KindConditionalCheckFailed:
		return http.StatusPreconditionFailed, "UpdateConditionNotSatisfied", 0
	case KindPayloadTooLarge:
		return http.StatusRequestEntityTooLarge, "RequestBodyTooLarge", 0
	case KindInvalidArgument, KindChecksumMismatch, KindInvalidRange:
		return http.StatusBadRequest, "InvalidInput", 0
	case KindUnauthenticated, KindExpiredToken:
		return http.StatusUnauthorized, "AuthenticationFailed", 0
	case KindPermissionDenied:
		return http.StatusForbidden, "InsufficientAccountPermissions", 0
	case KindThrottled:
		return http.StatusServiceUnavailable, "ServerBusy", 250 * time.Millisecond
	case KindUnavailable, KindDeadlineExceeded:
		return http.StatusServiceUnavailable, "ServerBusy", 500 * time.Millisecond
	default:
		return http.StatusInternalServerError, "InternalError", 0
	}
}

func mapAzureJSONError(kind ErrorKind) (int, string, time.Duration) {
	switch kind {
	case KindNotFound, KindContainerNotFound:
		return http.StatusNotFound, "NotFound", 0
	case KindAlreadyExists:
		return http.StatusConflict, "Conflict", 0
	case KindConditionalCheckFailed:
		return http.StatusPreconditionFailed, "PreconditionFailed", 0
	case KindPayloadTooLarge:
		return http.StatusRequestEntityTooLarge, "PayloadTooLarge", 0
	case KindInvalidArgument, KindChecksumMismatch, KindInvalidRange:
		return http.StatusBadRequest, "BadRequest", 0
	case KindUnauthenticated, KindExpiredToken:
		return http.StatusUnauthorized, "Unauthorized", 0
	case KindPermissionDenied:
		return http.StatusForbidden, "Forbidden", 0
	case KindThrottled:
		return http.StatusTooManyRequests, "TooManyRequests", 1 * time.Second
	case KindUnavailable, KindDeadlineExceeded:
		return http.StatusServiceUnavailable, "ServiceUnavailable", 1 * time.Second
	default:
		return http.StatusInternalServerError, "InternalError", 0
	}
}

func ceilSeconds(d time.Duration) int {
	if d <= 0 {
		return 0
	}
	secs := int(math.Ceil(d.Seconds()))
	if secs < 1 {
		return 1
	}
	return secs
}

// AMQP 1.0 condition symbols for Azure Service Bus and Azure Event Hubs.
const (
	AMQPConditionServerBusy            = "com.microsoft:server-busy"
	AMQPConditionLinkStolen            = "amqp:link:stolen"
	AMQPConditionNotFound              = "amqp:not-found"
	AMQPConditionMessageLockLost       = "com.microsoft:message-lock-lost"
	AMQPConditionSessionCannotBeLocked = "com.microsoft:session-cannot-be-locked"
	AMQPConditionMessageSizeExceeded   = "amqp:link:message-size-exceeded"
	AMQPConditionInvalidField          = "amqp:invalid-field"
	AMQPConditionUnauthorizedAccess    = "amqp:unauthorized-access"
	AMQPConditionResourceLimitExceeded = "amqp:resource-limit-exceeded"
	AMQPConditionInternalError         = "amqp:internal-error"
)

// AMQPError represents an AMQP 1.0 error condition symbol, description, and bridge origin.
type AMQPError struct {
	Condition   string
	Description string
	Origin      ErrorOrigin
	Info        map[string]any
}

// ToAMQPError maps any error into an Azure Service Bus / Event Hubs AMQP 1.0 error condition.
func ToAMQPError(err error) AMQPError {
	de := normalizeDomainError(err)
	cond := mapAMQPCondition(de.Kind)
	if de.Code != "" {
		cond = de.Code
	}
	desc := de.Message
	if desc == "" {
		desc = cond
	}
	origin := OriginFromError(de, http.StatusInternalServerError)
	return AMQPError{
		Condition:   cond,
		Description: desc,
		Origin:      origin,
		Info: map[string]any{
			"x-bridge-error-origin": string(origin),
		},
	}
}

func mapAMQPCondition(kind ErrorKind) string {
	switch kind {
	case KindThrottled:
		return AMQPConditionServerBusy
	case KindLinkStolen:
		return AMQPConditionLinkStolen
	case KindNotFound, KindContainerNotFound:
		return AMQPConditionNotFound
	case KindLockLost:
		return AMQPConditionMessageLockLost
	case KindSessionCannotBeLocked:
		return AMQPConditionSessionCannotBeLocked
	case KindPayloadTooLarge:
		return AMQPConditionMessageSizeExceeded
	case KindInvalidArgument, KindChecksumMismatch, KindInvalidRange:
		return AMQPConditionInvalidField
	case KindUnauthenticated, KindExpiredToken, KindPermissionDenied:
		return AMQPConditionUnauthorizedAccess
	default:
		return AMQPConditionInternalError
	}
}
