package ddb

import (
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/ddbcore"
)

type pqlKind = ddbcore.PQLKind

const (
	pqlSelect = ddbcore.PQLSelect
	pqlInsert = ddbcore.PQLInsert
	pqlUpdate = ddbcore.PQLUpdate
	pqlDelete = ddbcore.PQLDelete
)

type parsedPartiQL = ddbcore.ParsedPartiQL
type pqlCond = ddbcore.PQLCond
type pqlOrderClause = ddbcore.PQLOrderClause
type partiqlKeyPlan = ddbcore.PartiQLKeyPlan
type partiqlRow = ddbcore.PartiQLRow

func parsePartiQLStatement(stmt string, params []AttributeValue) (*parsedPartiQL, error) {
	out, err := ddbcore.ParsePartiQLStatement(stmt, params)
	return out, toDomainError(err)
}

func evalPartiQLWhere(cond pqlCond, item Item) (bool, error) {
	out, err := ddbcore.EvalPartiQLWhere(cond, item)
	return out, toDomainError(err)
}

func extractPartiQLKeyPlan(ts TableSchema, indexName string, where pqlCond) (partiqlKeyPlan, error) {
	out, err := ddbcore.ExtractPartiQLKeyPlan(ts, indexName, where)
	return out, toDomainError(err)
}

func sortPartiQLResults(entries []partiqlRow, orderBy []pqlOrderClause) {
	ddbcore.SortPartiQLResults(entries, orderBy)
}
