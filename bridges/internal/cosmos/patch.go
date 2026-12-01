package cosmos

import "github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/cosmoscore"

const MaxPatchOperations = cosmoscore.MaxPatchOperations

// PatchOperation models one Cosmos DB partial document update operation.
type PatchOperation = cosmoscore.PatchOperation

// PatchRequest models the Cosmos DB PATCH payload.
type PatchRequest = cosmoscore.PatchRequest

// ValidatePatchRequest verifies operation count (1..10) and basic field validity.
func ValidatePatchRequest(req PatchRequest) error {
	if qerr := cosmoscore.ValidatePatchRequest(req); qerr != nil {
		return queryErrorToDomainErr(qerr)
	}
	return nil
}

// ApplyPatch applies condition evaluation (if present) and all patch operations
// in order against a cloned copy of doc.
func ApplyPatch(doc map[string]any, req PatchRequest) (map[string]any, error) {
	res, qerr := cosmoscore.ApplyPatch(doc, req)
	if qerr != nil {
		return nil, queryErrorToDomainErr(qerr)
	}
	return res, nil
}

// EvaluatePatchCondition evaluates a Cosmos Patch condition predicate such as
// `from c where c.creditLimit >= 100` against doc.
func EvaluatePatchCondition(cond string, doc map[string]any) (bool, error) {
	ok, qerr := cosmoscore.EvaluatePatchCondition(cond, doc)
	if qerr != nil {
		return false, queryErrorToDomainErr(qerr)
	}
	return ok, nil
}
