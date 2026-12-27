package awsdynamodb

import (
	"errors"
	"fmt"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
	"github.com/mdhedley/cloud-migration-bridges/sdks/go/core"
)

const (
	MaxDynamoDBItemBytes = ddbcore.MaxDynamoDBItemBytes
	StrictRawField       = ddbcore.StrictRawFieldName
	StrictVerField       = ddbcore.StrictVerFieldName
	DDBMetaField         = ddbcore.MetaFieldName
)

var (
	ErrValidation                  = errors.New("awsdynamodb: ValidationException")
	ErrConditionalCheckFailed      = errors.New("awsdynamodb: ConditionalCheckFailedException")
	ErrTransactionCanceled         = errors.New("awsdynamodb: TransactionCanceledException")
	ErrIdempotentParameterMismatch = errors.New("awsdynamodb: IdempotentParameterMismatchException")
	ErrDuplicateItem               = errors.New("awsdynamodb: DuplicateItemException")
)

type CancellationReason struct {
	Code    string
	Message string
	Item    Item
}

type BridgeError struct {
	Code                string
	Message             string
	HTTPStatus          int
	Sentinel            error
	ErrorOrigin         string
	Item                Item
	CancellationReasons []CancellationReason
}

func (e *BridgeError) Error() string { return e.Code + ": " + e.Message }
func (e *BridgeError) Unwrap() error { return e.Sentinel }

func validationErr(msg string) error {
	return &BridgeError{
		Code:        "ValidationException",
		Message:     msg,
		HTTPStatus:  400,
		Sentinel:    ErrValidation,
		ErrorOrigin: coretypes.OriginBridgeValidation,
	}
}

func residualScanLimitErr(op string, limit int) error {
	return &BridgeError{
		Code:        "ValidationException",
		Message:     fmt.Sprintf("%s residual scan exceeded BRIDGE_MAX_RESIDUAL_SCAN_DOCS=%d", op, limit),
		HTTPStatus:  400,
		Sentinel:    ErrValidation,
		ErrorOrigin: coretypes.OriginBridgeSemanticStrict,
	}
}

func toBridgeValidationErr(err error) error {
	if err == nil {
		return nil
	}
	var qe *coretypes.QueryError
	if errors.As(err, &qe) {
		code := qe.Code
		if code == "" {
			code = "ValidationException"
		}
		httpStatus := qe.HTTPStatus
		if httpStatus == 0 {
			httpStatus = 400
		}
		sentinel := ErrValidation
		if httpStatus == 412 || code == "ConditionalCheckFailedException" {
			sentinel = ErrConditionalCheckFailed
		}
		return &BridgeError{
			Code:        code,
			Message:     qe.Message,
			HTTPStatus:  httpStatus,
			Sentinel:    sentinel,
			ErrorOrigin: qe.Origin(),
		}
	}
	var be *BridgeError
	if errors.As(err, &be) {
		return be
	}
	return validationErr(err.Error())
}

// AttributeValue represents any of the 10 DynamoDB AttributeValue types.
type AttributeValue = ddbcore.AttributeValue

type Item = ddbcore.Item

func StringAV(s string) AttributeValue                 { return ddbcore.StringAV(s) }
func NumAV(n string) AttributeValue                    { return ddbcore.NumAV(n) }
func BoolAV(b bool) AttributeValue                     { return ddbcore.BoolAV(b) }
func NullAV(v bool) AttributeValue                     { return ddbcore.NullAVWithValue(v) }
func BytesAV(b []byte) AttributeValue                  { return ddbcore.BytesAV(b) }
func ListAV(l []AttributeValue) AttributeValue         { return ddbcore.ListAV(l) }
func MapAV(m map[string]AttributeValue) AttributeValue { return ddbcore.MapAV(m) }
func SSAV(ss []string) AttributeValue                  { return ddbcore.SSAV(ss) }
func NSAV(ns []string) AttributeValue                  { return ddbcore.NSAV(ns) }
func BSAV(bs [][]byte) AttributeValue                  { return ddbcore.BSAV(bs) }

// EncodeDocKeyComponent encodes PK / generic key string matching Stage 1 coretypes.EncodeDocKeyComponent.
func EncodeDocKeyComponent(input string) string {
	return coretypes.EncodeDocKeyComponent(input)
}

// EncodeOrderedStringKey encodes sort key string matching Stage 1 coretypes.EncodeOrderedStringKey.
func EncodeOrderedStringKey(input string) string {
	return coretypes.EncodeOrderedStringKey(input)
}

// EncodeELEN converts a DynamoDB number string (up to 38 significant digits) into
// an order-preserving ASCII key matching Stage 1 coretypes.EncodeELEN.
func EncodeELEN(raw string) (string, error) {
	enc, err := coretypes.EncodeELEN(raw)
	if err != nil {
		return "", validationErr(err.Error())
	}
	return enc, nil
}

// FormatFloatGoG formats a float64 using canonical Go 'g' shortest representation.
func FormatFloatGoG(f float64) string {
	return ddbcore.FormatFloatGoG(f)
}

// IsReservedAttributeName reports whether name is reserved for internal bridge storage metadata.
func IsReservedAttributeName(name string) bool {
	return ddbcore.IsReservedAttributeName(name)
}

// ValidateItem validates AttributeValues and checks the 400 KiB item limit.
func ValidateItem(item Item, strictLimit bool) (int, error) {
	n, err := ddbcore.ValidateItem(item, strictLimit)
	if err != nil {
		return 0, toBridgeValidationErr(err)
	}
	return n, nil
}

// ItemToDocumentFields converts Item into Firestore document fields matching Stage 1 bilingual/strict rules.
func ItemToDocumentFields(item Item, mode core.SchemaMode, strictLimit bool) (map[string]any, error) {
	if _, err := ValidateItem(item, strictLimit); err != nil {
		return nil, err
	}
	fields, err := ddbcore.ItemToDocumentFields(item, coretypes.SchemaMode(string(mode)))
	if err != nil {
		return nil, toBridgeValidationErr(err)
	}
	return fields, nil
}

// DocumentFieldsToItem reconstructs Item from stored document fields.
func DocumentFieldsToItem(fields map[string]any) (Item, error) {
	if fields == nil {
		return Item{}, nil
	}
	mode := coretypes.SchemaModeBilingualNative
	if _, ok := fields[StrictRawField].(string); ok {
		mode = coretypes.SchemaModeStrictEnvelope
	}
	return ddbcore.DocumentFieldsToItem(fields, mode)
}
