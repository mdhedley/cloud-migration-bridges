package errmap

import (
	"encoding/json"
	"encoding/xml"
	"net/http"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/protocol"
)

// AWSJSONService identifies the target AWS JSON protocol service for error mapping.
type AWSJSONService string

const (
	AWSJSONDynamoDB        AWSJSONService = "dynamodb"
	AWSJSONSQS             AWSJSONService = "sqs"
	AWSJSONEventBridge     AWSJSONService = "events"
	AWSJSONKinesis         AWSJSONService = "kinesis"
	AWSJSONSecretsManager  AWSJSONService = "secretsmanager"
	AWSJSONSSM             AWSJSONService = "ssm"
	AWSJSONKMS             AWSJSONService = "kms"
	AWSJSONStepFunctions   AWSJSONService = "states"
	AWSJSONCognitoIDP      AWSJSONService = "cognito-idp"
	AWSJSONCognitoIdentity AWSJSONService = "cognito-identity"
	AWSJSONGeneric         AWSJSONService = "generic"
)

// AWSJSONOptions controls AWS JSON 1.0/1.1 wire error formatting.
type AWSJSONOptions struct {
	Service      AWSJSONService
	Version      string // "1.0" or "1.1" (auto-defaulted from Service if empty)
	TypePrefix   string // e.g. "com.amazonaws.dynamodb.v20120810#" (auto-defaulted if empty)
	IncludeCRC32 *bool  // auto-defaulted: true for DynamoDB, false otherwise
	QueryMode    bool   // if true and query error code available, emits x-amzn-query-error
}

type awsJSONMapping struct {
	status         int
	code           string
	queryErrorCode string // e.g. "AWS.SimpleQueueService.NonExistentQueue;Sender"
}

// FormatAWSJSON converts err into a wire-accurate AWS JSON 1.0/1.1 WireResponse.
func FormatAWSJSON(err error, opts AWSJSONOptions) WireResponse {
	de := normalizeDomainError(err)

	version := opts.Version
	typePrefix := opts.TypePrefix
	includeCRC32 := false
	queryMode := opts.QueryMode

	switch opts.Service {
	case AWSJSONDynamoDB:
		if version == "" {
			version = "1.0"
		}
		if typePrefix == "" {
			typePrefix = "com.amazonaws.dynamodb.v20120810#"
		}
		includeCRC32 = true
	case AWSJSONSQS:
		if version == "" {
			version = "1.0"
		}
		if typePrefix == "" {
			typePrefix = "com.amazonaws.sqs#"
		}
		queryMode = true
	case AWSJSONEventBridge:
		if version == "" {
			version = "1.1"
		}
	case AWSJSONKinesis:
		if version == "" {
			version = "1.1"
		}
	case AWSJSONSecretsManager:
		if version == "" {
			version = "1.1"
		}
	case AWSJSONSSM:
		if version == "" {
			version = "1.1"
		}
	case AWSJSONKMS:
		if version == "" {
			version = "1.1"
		}
	case AWSJSONStepFunctions:
		if version == "" {
			version = "1.0"
		}
		if typePrefix == "" {
			typePrefix = "com.amazonaws.swf.service.v2.model#"
		}
	case AWSJSONCognitoIDP, AWSJSONCognitoIdentity:
		if version == "" {
			version = "1.1"
		}
	default:
		if version == "" {
			version = "1.1"
		}
	}
	if opts.IncludeCRC32 != nil {
		includeCRC32 = *opts.IncludeCRC32
	}

	mapped := mapAWSJSONServiceError(opts.Service, de.Kind)
	statusCode := mapped.status
	if de.HTTPStatus != 0 {
		statusCode = de.HTTPStatus
	}
	code := mapped.code
	if de.Code != "" {
		code = de.Code
	}
	queryErr := mapped.queryErrorCode
	if de.QueryErrorCode != "" {
		queryErr = de.QueryErrorCode
	}
	msg := de.Message
	if msg == "" {
		msg = code
	}

	typeField := code
	if typePrefix != "" && !strings.Contains(code, "#") {
		typeField = typePrefix + code
	}

	payload := struct {
		Type                string               `json:"__type"`
		Message             string               `json:"message"`
		CancellationReasons []CancellationReason `json:"CancellationReasons,omitempty"`
		Item                map[string]any       `json:"Item,omitempty"`
	}{
		Type:                typeField,
		Message:             msg,
		CancellationReasons: de.CancellationReasons,
		Item:                de.Item,
	}

	body, err := json.Marshal(payload)
	if err != nil {
		payload.Item = nil
		if len(payload.CancellationReasons) > 0 {
			cleaned := make([]CancellationReason, len(payload.CancellationReasons))
			for i, cr := range payload.CancellationReasons {
				cleaned[i] = CancellationReason{
					Code:    cr.Code,
					Message: cr.Message,
				}
			}
			payload.CancellationReasons = cleaned
		}
		body, _ = json.Marshal(payload)
	}

	ct := protocol.ContentTypeAWSJSON10
	if version == "1.1" {
		ct = protocol.ContentTypeAWSJSON11
	}

	reqID := de.RequestID
	if reqID == "" {
		reqID = uuid.NewString()
	}

	h := make(http.Header)
	h.Set("Content-Type", ct)
	h.Set("X-Amzn-RequestId", reqID)
	if includeCRC32 {
		h.Set("X-Amz-Crc32", protocol.FormatAWSCrc32Header(protocol.CRC32IEEE(body)))
	}
	if queryMode && queryErr != "" {
		h.Set("X-Amzn-Query-Error", queryErr)
	}
	if opts.Service == AWSJSONKMS {
		protocol.SetKMSSecurityHeaders(h)
	} else if opts.Service == AWSJSONSSM {
		protocol.SetSSMSecurityHeaders(h)
	}
	applyExtraHeaders(h, de.ExtraHeaders)
	if statusCode >= http.StatusBadRequest && h.Get(HeaderBridgeErrorOrigin) == "" {
		SetOriginHeader(h, OriginFromError(de, statusCode))
	}
	h.Set("Content-Length", strconv.Itoa(len(body)))

	return WireResponse{
		StatusCode: statusCode,
		Headers:    h,
		Body:       body,
	}
}

// WriteAWSJSON formats and writes an AWS JSON 1.0/1.1 error response to w.
func WriteAWSJSON(w http.ResponseWriter, err error, opts AWSJSONOptions) error {
	return FormatAWSJSON(err, opts).WriteTo(w, false)
}

// DynamoDBErrorCode returns the canonical DynamoDB wire exception name for kind.
func DynamoDBErrorCode(kind ErrorKind) string {
	return mapAWSJSONServiceError(AWSJSONDynamoDB, kind).code
}

// AWSJSONErrorMapping returns the canonical HTTP status and wire error code for (svc, kind).
func AWSJSONErrorMapping(svc AWSJSONService, kind ErrorKind) (int, string) {
	m := mapAWSJSONServiceError(svc, kind)
	return m.status, m.code
}

func mapAWSJSONServiceError(svc AWSJSONService, kind ErrorKind) awsJSONMapping {
	switch svc {
	case AWSJSONDynamoDB:
		switch kind {
		case KindThrottled:
			return awsJSONMapping{http.StatusBadRequest, "ProvisionedThroughputExceededException", ""}
		case KindAborted, KindTransactionConflict:
			return awsJSONMapping{http.StatusBadRequest, "TransactionConflictException", ""}
		case KindConditionalCheckFailed:
			return awsJSONMapping{http.StatusBadRequest, "ConditionalCheckFailedException", ""}
		case KindTransactionCanceled:
			return awsJSONMapping{http.StatusBadRequest, "TransactionCanceledException", ""}
		case KindNotFound, KindContainerNotFound:
			return awsJSONMapping{http.StatusBadRequest, "ResourceNotFoundException", ""}
		case KindAlreadyExists:
			return awsJSONMapping{http.StatusBadRequest, "ResourceInUseException", ""}
		case KindInvalidArgument, KindPayloadTooLarge, KindChecksumMismatch, KindInvalidRange:
			return awsJSONMapping{http.StatusBadRequest, "ValidationException", ""}
		case KindPermissionDenied:
			return awsJSONMapping{http.StatusBadRequest, "AccessDeniedException", ""}
		case KindUnauthenticated:
			return awsJSONMapping{http.StatusBadRequest, "InvalidSignatureException", ""}
		case KindExpiredToken:
			return awsJSONMapping{http.StatusBadRequest, "ExpiredTokenException", ""}
		default:
			return awsJSONMapping{http.StatusInternalServerError, "InternalServerError", ""}
		}

	case AWSJSONSQS:
		switch kind {
		case KindContainerNotFound, KindNotFound:
			return awsJSONMapping{http.StatusBadRequest, "QueueDoesNotExist", "AWS.SimpleQueueService.NonExistentQueue;Sender"}
		case KindLockLost:
			return awsJSONMapping{http.StatusBadRequest, "ReceiptHandleIsInvalid", "ReceiptHandleIsInvalid;Sender"}
		case KindThrottled:
			return awsJSONMapping{http.StatusTooManyRequests, "RequestThrottled", "RequestThrottled;Sender"}
		case KindAlreadyExists:
			return awsJSONMapping{http.StatusBadRequest, "QueueNameExists", "QueueAlreadyExists;Sender"}
		case KindInvalidArgument, KindPayloadTooLarge:
			return awsJSONMapping{http.StatusBadRequest, "InvalidParameterValue", "InvalidParameterValue;Sender"}
		case KindPermissionDenied:
			return awsJSONMapping{http.StatusForbidden, "AccessDeniedException", "AccessDenied;Sender"}
		case KindUnauthenticated:
			return awsJSONMapping{http.StatusForbidden, "SignatureDoesNotMatch", "SignatureDoesNotMatch;Sender"}
		case KindExpiredToken:
			return awsJSONMapping{http.StatusForbidden, "ExpiredToken", "ExpiredToken;Sender"}
		default:
			return awsJSONMapping{http.StatusInternalServerError, "InternalError", "InternalError;Receiver"}
		}

	case AWSJSONKinesis:
		switch kind {
		case KindThrottled:
			return awsJSONMapping{http.StatusBadRequest, "ProvisionedThroughputExceededException", ""}
		case KindNotFound, KindContainerNotFound:
			return awsJSONMapping{http.StatusBadRequest, "ResourceNotFoundException", ""}
		case KindAlreadyExists:
			return awsJSONMapping{http.StatusBadRequest, "ResourceInUseException", ""}
		case KindInvalidArgument, KindPayloadTooLarge:
			return awsJSONMapping{http.StatusBadRequest, "InvalidArgumentException", ""}
		case KindPermissionDenied:
			return awsJSONMapping{http.StatusBadRequest, "AccessDeniedException", ""}
		case KindUnauthenticated:
			return awsJSONMapping{http.StatusBadRequest, "InvalidSignatureException", ""}
		case KindExpiredToken:
			return awsJSONMapping{http.StatusBadRequest, "ExpiredTokenException", ""}
		default:
			return awsJSONMapping{http.StatusInternalServerError, "InternalFailure", ""}
		}

	case AWSJSONEventBridge:
		switch kind {
		case KindThrottled:
			return awsJSONMapping{http.StatusBadRequest, "ThrottlingException", ""}
		case KindNotFound, KindContainerNotFound:
			return awsJSONMapping{http.StatusBadRequest, "ResourceNotFoundException", ""}
		case KindAlreadyExists:
			return awsJSONMapping{http.StatusBadRequest, "ResourceAlreadyExistsException", ""}
		case KindInvalidArgument, KindPayloadTooLarge:
			return awsJSONMapping{http.StatusBadRequest, "IllegalStatusException", ""}
		case KindPermissionDenied:
			return awsJSONMapping{http.StatusBadRequest, "AccessDeniedException", ""}
		case KindUnauthenticated:
			return awsJSONMapping{http.StatusBadRequest, "InvalidSignatureException", ""}
		case KindExpiredToken:
			return awsJSONMapping{http.StatusBadRequest, "ExpiredTokenException", ""}
		default:
			return awsJSONMapping{http.StatusInternalServerError, "InternalException", ""}
		}

	case AWSJSONSecretsManager:
		switch kind {
		case KindNotFound, KindContainerNotFound:
			return awsJSONMapping{http.StatusBadRequest, "ResourceNotFoundException", ""}
		case KindAlreadyExists:
			return awsJSONMapping{http.StatusBadRequest, "ResourceExistsException", ""}
		case KindThrottled:
			return awsJSONMapping{http.StatusBadRequest, "LimitExceededException", ""}
		case KindInvalidArgument, KindPayloadTooLarge:
			return awsJSONMapping{http.StatusBadRequest, "InvalidRequestException", ""}
		case KindPermissionDenied:
			return awsJSONMapping{http.StatusBadRequest, "AccessDeniedException", ""}
		case KindUnauthenticated:
			return awsJSONMapping{http.StatusBadRequest, "InvalidSignatureException", ""}
		case KindExpiredToken:
			return awsJSONMapping{http.StatusBadRequest, "ExpiredTokenException", ""}
		default:
			return awsJSONMapping{http.StatusInternalServerError, "InternalServiceError", ""}
		}

	case AWSJSONSSM:
		switch kind {
		case KindNotFound, KindContainerNotFound:
			return awsJSONMapping{http.StatusBadRequest, "ParameterNotFound", ""}
		case KindAlreadyExists:
			return awsJSONMapping{http.StatusBadRequest, "ParameterAlreadyExists", ""}
		case KindThrottled:
			return awsJSONMapping{http.StatusBadRequest, "ThrottlingException", ""}
		case KindAborted:
			return awsJSONMapping{http.StatusBadRequest, "TooManyUpdates", ""}
		case KindInvalidArgument, KindPayloadTooLarge:
			return awsJSONMapping{http.StatusBadRequest, "ValidationException", ""}
		case KindPermissionDenied:
			return awsJSONMapping{http.StatusBadRequest, "AccessDeniedException", ""}
		case KindUnauthenticated:
			return awsJSONMapping{http.StatusBadRequest, "InvalidSignatureException", ""}
		case KindExpiredToken:
			return awsJSONMapping{http.StatusBadRequest, "ExpiredTokenException", ""}
		default:
			return awsJSONMapping{http.StatusInternalServerError, "InternalServerError", ""}
		}

	case AWSJSONKMS:
		switch kind {
		case KindNotFound, KindContainerNotFound:
			return awsJSONMapping{http.StatusBadRequest, "NotFoundException", ""}
		case KindAlreadyExists:
			return awsJSONMapping{http.StatusBadRequest, "AlreadyExistsException", ""}
		case KindInvalidArgument, KindPayloadTooLarge:
			return awsJSONMapping{http.StatusBadRequest, "InvalidCiphertextException", ""}
		case KindConditionalCheckFailed:
			return awsJSONMapping{http.StatusBadRequest, "KMSInvalidStateException", ""}
		case KindThrottled:
			return awsJSONMapping{http.StatusBadRequest, "KMSThrottlingException", ""}
		case KindPermissionDenied:
			return awsJSONMapping{http.StatusBadRequest, "AccessDeniedException", ""}
		case KindUnauthenticated:
			return awsJSONMapping{http.StatusBadRequest, "InvalidSignatureException", ""}
		case KindExpiredToken:
			return awsJSONMapping{http.StatusBadRequest, "ExpiredTokenException", ""}
		default:
			return awsJSONMapping{http.StatusInternalServerError, "KMSInternalException", ""}
		}

	case AWSJSONStepFunctions:
		switch kind {
		case KindNotFound:
			return awsJSONMapping{http.StatusBadRequest, "ExecutionDoesNotExist", ""}
		case KindContainerNotFound:
			return awsJSONMapping{http.StatusBadRequest, "StateMachineDoesNotExist", ""}
		case KindAlreadyExists:
			return awsJSONMapping{http.StatusBadRequest, "ExecutionAlreadyExists", ""}
		case KindInvalidArgument, KindPayloadTooLarge:
			return awsJSONMapping{http.StatusBadRequest, "InvalidExecutionInput", ""}
		case KindLockLost:
			return awsJSONMapping{http.StatusBadRequest, "TaskTimedOut", ""}
		case KindThrottled:
			return awsJSONMapping{http.StatusBadRequest, "ThrottlingException", ""}
		case KindPermissionDenied:
			return awsJSONMapping{http.StatusBadRequest, "AccessDeniedException", ""}
		case KindUnauthenticated:
			return awsJSONMapping{http.StatusBadRequest, "InvalidSignatureException", ""}
		case KindExpiredToken:
			return awsJSONMapping{http.StatusBadRequest, "ExpiredTokenException", ""}
		default:
			return awsJSONMapping{http.StatusInternalServerError, "InternalServerError", ""}
		}

	case AWSJSONCognitoIDP:
		switch kind {
		case KindNotFound, KindContainerNotFound:
			return awsJSONMapping{http.StatusBadRequest, "UserNotFoundException", ""}
		case KindAlreadyExists:
			return awsJSONMapping{http.StatusBadRequest, "UsernameExistsException", ""}
		case KindConditionalCheckFailed:
			return awsJSONMapping{http.StatusBadRequest, "UserNotConfirmedException", ""}
		case KindInvalidArgument, KindPayloadTooLarge, KindChecksumMismatch, KindInvalidRange:
			return awsJSONMapping{http.StatusBadRequest, "InvalidParameterException", ""}
		case KindThrottled:
			return awsJSONMapping{http.StatusBadRequest, "TooManyRequestsException", ""}
		case KindPermissionDenied:
			return awsJSONMapping{http.StatusBadRequest, "AccessDeniedException", ""}
		case KindUnauthenticated, KindExpiredToken:
			return awsJSONMapping{http.StatusBadRequest, "NotAuthorizedException", ""}
		default:
			return awsJSONMapping{http.StatusInternalServerError, "InternalErrorException", ""}
		}

	case AWSJSONCognitoIdentity:
		switch kind {
		case KindNotFound, KindContainerNotFound:
			return awsJSONMapping{http.StatusBadRequest, "ResourceNotFoundException", ""}
		case KindAlreadyExists:
			return awsJSONMapping{http.StatusBadRequest, "ResourceConflictException", ""}
		case KindInvalidArgument, KindPayloadTooLarge, KindChecksumMismatch, KindInvalidRange:
			return awsJSONMapping{http.StatusBadRequest, "InvalidParameterException", ""}
		case KindThrottled:
			return awsJSONMapping{http.StatusBadRequest, "TooManyRequestsException", ""}
		case KindPermissionDenied, KindUnauthenticated, KindExpiredToken:
			return awsJSONMapping{http.StatusBadRequest, "NotAuthorizedException", ""}
		default:
			return awsJSONMapping{http.StatusInternalServerError, "InternalErrorException", ""}
		}

	default:
		switch kind {
		case KindNotFound, KindContainerNotFound:
			return awsJSONMapping{http.StatusBadRequest, "ResourceNotFoundException", ""}
		case KindAlreadyExists:
			return awsJSONMapping{http.StatusBadRequest, "ResourceInUseException", ""}
		case KindThrottled:
			return awsJSONMapping{http.StatusBadRequest, "ThrottlingException", ""}
		case KindInvalidArgument, KindPayloadTooLarge:
			return awsJSONMapping{http.StatusBadRequest, "ValidationException", ""}
		case KindPermissionDenied:
			return awsJSONMapping{http.StatusForbidden, "AccessDeniedException", ""}
		case KindUnauthenticated:
			return awsJSONMapping{http.StatusForbidden, "InvalidSignatureException", ""}
		case KindExpiredToken:
			return awsJSONMapping{http.StatusForbidden, "ExpiredTokenException", ""}
		default:
			return awsJSONMapping{http.StatusInternalServerError, "InternalServerError", ""}
		}
	}
}

// AWSQueryXMLOptions configures AWS Query/XML error formatting (SNS, STS, legacy SQS).
type AWSQueryXMLOptions struct {
	Xmlns string // e.g. "http://sns.amazonaws.com/doc/2010-03-31/" or "https://sts.amazonaws.com/doc/2011-06-15/"
}

// FormatAWSQueryXML formats err into an AWS Query <ErrorResponse> XML WireResponse.
func FormatAWSQueryXML(err error, opts AWSQueryXMLOptions) WireResponse {
	de := normalizeDomainError(err)
	statusCode, code := mapAWSQueryError(de.Kind)
	if de.HTTPStatus != 0 {
		statusCode = de.HTTPStatus
	}
	if de.Code != "" {
		code = de.Code
	}
	msg := de.Message
	if msg == "" {
		msg = code
	}
	reqID := de.RequestID
	if reqID == "" {
		reqID = uuid.NewString()
	}

	errType := "Sender"
	if statusCode >= 500 {
		errType = "Receiver"
	}

	env := protocol.AWSQueryErrorEnvelope{
		Xmlns: opts.Xmlns,
		Error: protocol.AWSQueryErrorEntry{
			Type:    errType,
			Code:    code,
			Message: msg,
		},
		RequestID: reqID,
	}
	rawXML, _ := xml.Marshal(env)
	body := append([]byte(xml.Header), rawXML...)

	h := make(http.Header)
	h.Set("Content-Type", "text/xml; charset=utf-8")
	h.Set("X-Amzn-RequestId", reqID)
	applyExtraHeaders(h, de.ExtraHeaders)
	if statusCode >= http.StatusBadRequest && h.Get(HeaderBridgeErrorOrigin) == "" {
		SetOriginHeader(h, OriginFromError(de, statusCode))
	}
	h.Set("Content-Length", strconv.Itoa(len(body)))

	return WireResponse{
		StatusCode: statusCode,
		Headers:    h,
		Body:       body,
	}
}

// WriteAWSQueryXML writes an AWS Query/XML <ErrorResponse> to w.
func WriteAWSQueryXML(w http.ResponseWriter, err error, opts AWSQueryXMLOptions) error {
	return FormatAWSQueryXML(err, opts).WriteTo(w, false)
}

func mapAWSQueryError(kind ErrorKind) (int, string) {
	switch kind {
	case KindNotFound, KindContainerNotFound:
		return http.StatusNotFound, "NotFound"
	case KindAlreadyExists:
		return http.StatusBadRequest, "AlreadyExists"
	case KindThrottled:
		return http.StatusBadRequest, "Throttled"
	case KindInvalidArgument, KindPayloadTooLarge:
		return http.StatusBadRequest, "InvalidParameterValue"
	case KindPermissionDenied:
		return http.StatusForbidden, "AccessDenied"
	case KindUnauthenticated:
		return http.StatusForbidden, "SignatureDoesNotMatch"
	case KindExpiredToken:
		return http.StatusForbidden, "ExpiredToken"
	case KindLockLost:
		return http.StatusBadRequest, "ReceiptHandleIsInvalid"
	default:
		return http.StatusInternalServerError, "InternalError"
	}
}

// FormatAWSS3XML formats err into an AWS S3 REST-XML <Error> WireResponse
// carrying x-amz-request-id and x-amz-id-2 headers.
func FormatAWSS3XML(err error) WireResponse {
	de := normalizeDomainError(err)
	statusCode, code := mapAWSS3Error(de.Kind)
	if de.HTTPStatus != 0 {
		statusCode = de.HTTPStatus
	}
	if de.Code != "" {
		code = de.Code
	}
	msg := de.Message
	if msg == "" {
		msg = code
	}

	h := make(http.Header)
	reqID, hostID := protocol.SetS3CommonHeaders(h, de.RequestID, de.HostID)

	env := protocol.S3ErrorEnvelope{
		Code:       code,
		Message:    msg,
		BucketName: de.BucketName,
		Key:        de.Key,
		Resource:   de.Resource,
		RequestID:  reqID,
		HostID:     hostID,
	}
	rawXML, _ := xml.Marshal(env)
	body := append([]byte(xml.Header), rawXML...)

	h.Set("Content-Type", protocol.ContentTypeS3XML)
	applyExtraHeaders(h, de.ExtraHeaders)
	if statusCode >= http.StatusBadRequest && h.Get(HeaderBridgeErrorOrigin) == "" {
		SetOriginHeader(h, OriginFromError(de, statusCode))
	}
	h.Set("Content-Length", strconv.Itoa(len(body)))

	return WireResponse{
		StatusCode: statusCode,
		Headers:    h,
		Body:       body,
	}
}

// WriteAWSS3XML writes an AWS S3 REST-XML <Error> response to w.
// When r != nil and r.Method == http.MethodHead (or headOnly == true), status
// and headers are sent with a 0-byte body.
func WriteAWSS3XML(w http.ResponseWriter, r *http.Request, err error, headOnly bool) error {
	if r != nil && r.Method == http.MethodHead {
		headOnly = true
	}
	wr := FormatAWSS3XML(err)
	if headOnly {
		wr.Headers.Del("Content-Length")
	}
	return wr.WriteTo(w, headOnly)
}

func mapAWSS3Error(kind ErrorKind) (int, string) {
	switch kind {
	case KindContainerNotFound:
		return http.StatusNotFound, "NoSuchBucket"
	case KindNotFound:
		return http.StatusNotFound, "NoSuchKey"
	case KindUploadNotFound:
		return http.StatusNotFound, "NoSuchUpload"
	case KindThrottled:
		return http.StatusServiceUnavailable, "SlowDown"
	case KindConditionalCheckFailed:
		return http.StatusPreconditionFailed, "PreconditionFailed"
	case KindAlreadyExists:
		return http.StatusConflict, "BucketAlreadyOwnedByYou"
	case KindChecksumMismatch:
		return http.StatusBadRequest, "BadDigest"
	case KindInvalidRange:
		return http.StatusRequestedRangeNotSatisfiable, "InvalidRange"
	case KindPayloadTooLarge:
		return http.StatusBadRequest, "EntityTooLarge"
	case KindInvalidArgument:
		return http.StatusBadRequest, "InvalidArgument"
	case KindPermissionDenied:
		return http.StatusForbidden, "AccessDenied"
	case KindUnauthenticated:
		return http.StatusForbidden, "SignatureDoesNotMatch"
	case KindExpiredToken:
		return http.StatusForbidden, "ExpiredToken"
	case KindUnavailable, KindDeadlineExceeded:
		return http.StatusServiceUnavailable, "ServiceUnavailable"
	default:
		return http.StatusInternalServerError, "InternalError"
	}
}
