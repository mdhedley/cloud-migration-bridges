package ddb

import (
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

type PathSeg = ddbcore.PathSeg
type DocPath = ddbcore.DocPath
type CondNode = ddbcore.CondNode
type Operand = ddbcore.Operand
type ParsedKeyCondition = ddbcore.ParsedKeyCondition
type UpdatePlan = ddbcore.UpdatePlan
type SetAction = ddbcore.SetAction
type SetRHS = ddbcore.SetRHS
type AddDeleteAction = ddbcore.AddDeleteAction

func ResolveAttrName(raw string, names map[string]string) (string, error) {
	out, err := ddbcore.ResolveAttrName(raw, names)
	return out, toDomainError(err)
}

func ResolveAttrValue(raw string, values map[string]AttributeValue) (AttributeValue, error) {
	out, err := ddbcore.ResolveAttrValue(raw, values)
	return out, toDomainError(err)
}

func ParseConditionExpression(expr string, names map[string]string, values map[string]AttributeValue) (CondNode, error) {
	out, err := ddbcore.ParseConditionExpression(expr, names, values)
	return out, toDomainError(err)
}

func ParseKeyConditionExpression(expr, pkName, skName string, names map[string]string, values map[string]AttributeValue) (*ParsedKeyCondition, error) {
	out, err := ddbcore.ParseKeyConditionExpression(expr, pkName, skName, names, values)
	return out, toDomainError(err)
}

func ParseUpdateExpression(expr string, names map[string]string, values map[string]AttributeValue) (*UpdatePlan, error) {
	out, err := ddbcore.ParseUpdateExpression(expr, names, values)
	return out, toDomainError(err)
}

func ValidateExpressionAliases(names map[string]string, values map[string]AttributeValue, exprs ...string) error {
	return toDomainError(ddbcore.ValidateExpressionAliases(names, values, exprs...))
}

func CondNodeTopLevelAttrs(node CondNode) []string {
	return ddbcore.CondNodeTopLevelAttrs(node)
}

func ParseProjectionPaths(expr string, names map[string]string) ([]DocPath, error) {
	out, err := ddbcore.ParseProjectionPaths(expr, names)
	return out, toDomainError(err)
}
