package cosmos

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/errmap"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/cosmoscore"
)

type evalEnv struct {
	bindings map[string]any
	params   map[string]any
}

func isUndefined(v any) bool {
	return cosmoscore.IsUndefined(v)
}

func isTruthy(v any) bool {
	return cosmoscore.IsTruthy(v)
}

func evalSQLExpr(expr SQLExpr, env evalEnv) any {
	return cosmoscore.EvalSQLExpr(expr, env.bindings, env.params)
}

// SQLQueryRequest models the Cosmos SQL REST query payload.
type SQLQueryRequest = cosmoscore.SQLQueryRequest

// UnsupportedSQLBuiltinError identifies an unsupported Cosmos SQL AST function
// or window clause rejected by guard cosmos.unsupported_sql_builtin (F34).
type UnsupportedSQLBuiltinError = cosmoscore.UnsupportedSQLBuiltinError

// ValidateCosmosSQLAST walks q and rejects spatial (ST_*), UDF (udf.*),
// window clauses (OVER), subqueries, or unknown built-in function CallExpr nodes.
func ValidateCosmosSQLAST(q *SelectQuery) error {
	return cosmoscore.ValidateCosmosSQLAST(q)
}

func unsupportedSQLDomainErr(uerr *UnsupportedSQLBuiltinError) *errmap.DomainError {
	return &errmap.DomainError{
		Kind:         errmap.KindInvalidArgument,
		Origin:       errmap.OriginBridgeSemanticStrict,
		Code:         "BadRequest",
		HTTPStatus:   http.StatusBadRequest,
		SubStatus:    1001,
		HasSubStatus: true,
		Message:      uerr.Error(),
		ExtraHeaders: map[string]string{
			errmap.HeaderBridgeErrorOrigin: string(errmap.OriginBridgeSemanticStrict),
		},
		Cause: uerr,
	}
}

// BuildQueryPlanV2 constructs a PartitionedQueryExecutionInfo v2 response for SDK Gateway queries.
func BuildQueryPlanV2(rawQuery string) (map[string]any, error) {
	plan, qerr := cosmoscore.BuildQueryPlanV2(rawQuery)
	if qerr != nil {
		return nil, queryErrorToDomainErr(qerr)
	}
	return plan, nil
}

// ExecuteCosmosSQL evaluates a Cosmos SQL query over docs and applies pagination.
func ExecuteCosmosSQL(
	req SQLQueryRequest,
	docs []map[string]any,
	maxItemCount int,
	continuation string,
) (results []any, nextContinuation string, err error) {
	res, nextCont, qerr := cosmoscore.ExecuteCosmosSQL(req, docs, maxItemCount, continuation)
	if qerr != nil {
		return nil, "", queryErrorToDomainErr(qerr)
	}
	return res, nextCont, nil
}

// ParseMaxItemCount parses x-ms-max-item-count header (-1 or empty means default).
func ParseMaxItemCount(raw string) int {
	return cosmoscore.ParseMaxItemCount(raw)
}

// CheckIfMatch checks If-Match header against existing.UpdateTime.
func CheckIfMatch(ifMatch string, existing *nosqlstore.Document) (nosqlstore.Precondition, error) {
	im := strings.TrimSpace(ifMatch)
	if im == "" {
		return nosqlstore.Precondition{MustExist: true}, nil
	}
	if im == "*" {
		if existing == nil {
			return nosqlstore.Precondition{}, preconditionFailedErr("Precondition failed: document does not exist for If-Match: *")
		}
		return nosqlstore.Precondition{MustExist: true}, nil
	}
	ts, err := ParseCosmosETag(im)
	if err != nil {
		return nosqlstore.Precondition{}, preconditionFailedErr("Precondition failed: invalid or stale ETag")
	}
	if existing != nil && !existing.UpdateTime.Equal(ts) {
		return nosqlstore.Precondition{}, preconditionFailedErr(fmt.Sprintf("Precondition failed: ETag mismatch"))
	}
	return nosqlstore.Precondition{MustExist: true, ExpectedUpdTime: &ts}, nil
}
