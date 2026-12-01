package ddb

import (
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

func getPath(item Item, path DocPath) (AttributeValue, bool) {
	return ddbcore.GetPath(item, path)
}

func setPathValue(item Item, path DocPath, val AttributeValue) error {
	return toDomainError(ddbcore.SetPathValue(item, path, val))
}

func removePathValue(item Item, path DocPath) {
	ddbcore.RemovePathValue(item, path)
}

func compareScalarAV(a, b AttributeValue) (int, bool) {
	return ddbcore.CompareScalarAV(a, b)
}

// ApplyUpdate executes plan against a cloned Item and returns (newItem, updatedKeys, error).
func ApplyUpdate(orig Item, plan *UpdatePlan) (Item, map[string]struct{}, error) {
	out, touched, err := ddbcore.ApplyUpdate(orig, plan)
	return out, touched, toDomainError(err)
}

// ApplyProjection projects item onto the attributes specified in paths.
func ApplyProjection(item Item, paths []DocPath) Item {
	return ddbcore.ApplyProjection(item, paths)
}
