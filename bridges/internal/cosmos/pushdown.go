package cosmos

import (
	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/cosmoscore"
)

type cosmosPushdownPlan struct {
	query              nosqlstore.StructuredQuery
	supplementalXRange *nosqlstore.KeyRange
	hasResidual        bool
	canPushLimit       bool
	fallbackReason     string
}

func fromCorePushdownPlan(p coretypes.PushdownPlan) cosmosPushdownPlan {
	return cosmosPushdownPlan{
		query:              p.Query,
		supplementalXRange: p.SupplementalXRange,
		hasResidual:        p.HasResidual,
		canPushLimit:       p.CanPushLimit,
		fallbackReason:     p.FallbackReason,
	}
}

func planCosmosPushdown(
	q *SelectQuery,
	schema ContainerSchema,
	params map[string]any,
	pkHeader string,
	hasPKHeader bool,
	schemaMode codec.SchemaMode,
	maxItemCount int,
	continuation string,
	maxScanDocs int,
) cosmosPushdownPlan {
	plan := cosmoscore.PlanCosmosPushdown(q, cosmoscore.PlanOptions{
		ContainerID:       schema.ID,
		PartitionKeyPaths: schema.PartitionKey.Paths,
		PartitionKey:      pkHeader,
		HasPartitionKey:   hasPKHeader,
		SchemaMode:        coretypes.SchemaMode(schemaMode),
		MaxItemCount:      maxItemCount,
		Continuation:      continuation,
		MaxScanDocs:       maxScanDocs,
	}, params)
	return fromCorePushdownPlan(plan)
}

func planTableODataPushdown(table string, filter odataExpr, nextPK, nextRK string, maxScanDocs int) cosmosPushdownPlan {
	return fromCorePushdownPlan(cosmoscore.PlanTableODataPushdown(table, filter, nextPK, nextRK, maxScanDocs))
}
