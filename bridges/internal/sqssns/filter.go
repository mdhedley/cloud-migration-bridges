package sqssns

import (
	"errors"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/snscore"
)

const maxPubSubFilterBytes = snscore.MaxPubSubFilterBytes

// FilterPolicy represents a parsed SNS FilterPolicy JSON object.
type FilterPolicy = snscore.FilterPolicy

// ParseFilterPolicy parses an SNS FilterPolicy JSON string via snscore.
// Empty policyJSON returns a nil FilterPolicy (matches everything).
func ParseFilterPolicy(policyJSON, scope string) (*FilterPolicy, error) {
	fp, err := snscore.ParseFilterPolicy(policyJSON, scope)
	if err != nil {
		return nil, queryErrToDomainErr(err)
	}
	return fp, nil
}

// CompilePubSubFilter translates supported SNS FilterPolicy clauses into a
// GCP Pub/Sub subscription filter expression (<= 256 bytes) via snscore.
func CompilePubSubFilter(policyJSON, scope string) (string, bool) {
	return snscore.CompilePubSubFilterWithScope(policyJSON, scope)
}

func queryErrToDomainErr(err error) error {
	if err == nil {
		return nil
	}
	var qe *coretypes.QueryError
	if errors.As(err, &qe) {
		if qe.Code == "ReceiptHandleIsInvalid" {
			return invalidReceiptErr()
		}
		return invalidParamErr(qe.Message)
	}
	return invalidParamErr(err.Error())
}
