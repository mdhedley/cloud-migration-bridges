package ddb

import (
	"errors"
	"net/http"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

const (
	// MaxDynamoDBItemBytes is DynamoDB's strict 400 KiB item size limit.
	MaxDynamoDBItemBytes = ddbcore.MaxDynamoDBItemBytes
)

// AttributeValue represents any of the 10 DynamoDB AttributeValue types.
type AttributeValue = ddbcore.AttributeValue

// Item is a DynamoDB item or key attribute map.
type Item = ddbcore.Item

// Constructors for clean Go usage.
func StringAV(s string) AttributeValue                 { return ddbcore.StringAV(s) }
func NumAV(n string) AttributeValue                    { return ddbcore.NumAV(n) }
func BoolAV(b bool) AttributeValue                     { return ddbcore.BoolAV(b) }
func NullAV() AttributeValue                           { return ddbcore.NullAV() }
func BytesAV(b []byte) AttributeValue                  { return ddbcore.BytesAV(b) }
func ListAV(l []AttributeValue) AttributeValue         { return ddbcore.ListAV(l) }
func MapAV(m map[string]AttributeValue) AttributeValue { return ddbcore.MapAV(m) }
func SSAV(ss []string) AttributeValue                  { return ddbcore.SSAV(ss) }
func NSAV(ns []string) AttributeValue                  { return ddbcore.NSAV(ns) }
func BSAV(bs [][]byte) AttributeValue                  { return ddbcore.BSAV(bs) }

func validationErr(msg string) error {
	return &errmap.DomainError{
		Kind:       errmap.KindInvalidArgument,
		Code:       "ValidationException",
		HTTPStatus: http.StatusBadRequest,
		Message:    msg,
	}
}

func toDomainError(err error) error {
	if err == nil {
		return nil
	}
	var qe *coretypes.QueryError
	if errors.As(err, &qe) {
		de := &errmap.DomainError{
			Kind:       errmap.KindInvalidArgument,
			Code:       qe.Code,
			HTTPStatus: qe.HTTPStatus,
			Message:    qe.Message,
		}
		if de.Code == "" {
			de.Code = "ValidationException"
		}
		if de.HTTPStatus == 0 {
			de.HTTPStatus = http.StatusBadRequest
		}
		if qe.Code == "ConditionalCheckFailedException" || qe.HTTPStatus == http.StatusPreconditionFailed {
			de.Kind = errmap.KindConditionalCheckFailed
		}
		if qe.OriginStrict {
			de.Origin = errmap.OriginBridgeSemanticStrict
		}
		if qe.HasSubStatus {
			de.SubStatus = qe.SubStatus
		}
		return de
	}
	return err
}

// ValidateAndNormalize validates an AttributeValue against DynamoDB rules and
// deduplicates SS/NS/BS sets.
func ValidateAndNormalize(av AttributeValue) (AttributeValue, error) {
	out, err := ddbcore.ValidateAndNormalize(av)
	return out, toDomainError(err)
}

// ValidateAndNormalizeItem validates all attributes in item and returns a normalized copy.
func ValidateAndNormalizeItem(item Item) (Item, error) {
	out, err := ddbcore.ValidateAndNormalizeItem(item)
	return out, toDomainError(err)
}

// CalculateItemSizeBytes calculates the DynamoDB wire/storage item byte size.
func CalculateItemSizeBytes(item Item) int {
	return ddbcore.CalculateItemSizeBytes(item)
}

// ItemToWireMap converts an Item to map[string]any with JSON-compatible B/BS encoding.
func ItemToWireMap(item Item) map[string]any {
	return ddbcore.ItemToWireMap(item)
}

// CloneItem returns a deep copy of item.
func CloneItem(item Item) Item {
	return ddbcore.CloneItem(item)
}

// CloneAV returns a deep copy of av.
func CloneAV(av AttributeValue) AttributeValue {
	return ddbcore.CloneAV(av)
}

// AttributeValuesEqual tests semantic equality of two AttributeValues.
func AttributeValuesEqual(a, b AttributeValue) bool {
	return ddbcore.AttributeValuesEqual(a, b)
}
