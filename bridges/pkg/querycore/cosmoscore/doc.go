// Package cosmoscore implements pure sans-I/O Azure Cosmos DB NoSQL and Azure
// Table Storage OData query compilation, pushdown planning, residual
// evaluation, JSON Patch execution, and bilingual document translation.
//
// Key components:
//   - Cosmos SQL AST parsing, validation, and bounded caching (SelectQuery,
//     ValidateCosmosSQLAST, UnsupportedSQLBuiltinError, SQLASTCacheLen)
//   - Pushdown planning and query compilation (PlanCosmosPushdown,
//     CompileQuery, CompileQueryWithPlanOptions, BuildQueryPlanV2)
//   - OData $filter/$select compilation and evaluation (CompileODataFilter,
//     ParseTablePath, ParseODataEntityKeys, EvalODataFilter, ApplyODataSelect)
//   - Expression evaluation, JSON Patch (ApplyPatch, ApplyPatchValue), and
//     bilingual RID/ETag/TTL/RU helpers
package cosmoscore
