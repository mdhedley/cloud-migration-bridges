package cosmos

import "github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/cosmoscore"

// Type aliases delegating AST representation to cosmoscore.
type (
	SelectQuery       = cosmoscore.SelectQuery
	ProjectionItem    = cosmoscore.ProjectionItem
	JoinClause        = cosmoscore.JoinClause
	OrderByClause     = cosmoscore.OrderByClause
	SQLExpr           = cosmoscore.SQLExpr
	LiteralExpr       = cosmoscore.LiteralExpr
	ParamExpr         = cosmoscore.ParamExpr
	IdentExpr         = cosmoscore.IdentExpr
	MemberExpr        = cosmoscore.MemberExpr
	IndexExpr         = cosmoscore.IndexExpr
	CallExpr          = cosmoscore.CallExpr
	WindowExpr        = cosmoscore.WindowExpr
	UnaryExpr         = cosmoscore.UnaryExpr
	BinaryExpr        = cosmoscore.BinaryExpr
	InExpr            = cosmoscore.InExpr
	BetweenExpr       = cosmoscore.BetweenExpr
	ArrayLiteralExpr  = cosmoscore.ArrayLiteralExpr
	ObjectLiteralExpr = cosmoscore.ObjectLiteralExpr
	ObjectField       = cosmoscore.ObjectField
	SubqueryExpr      = cosmoscore.SubqueryExpr
)

// ParseCosmosSQL parses a Cosmos SQL SELECT statement via cosmoscore (LRU-cached).
func ParseCosmosSQL(query string) (*SelectQuery, error) {
	return cosmoscore.ParseCosmosSQL(query)
}
