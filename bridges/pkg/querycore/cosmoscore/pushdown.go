package cosmoscore

import (
	"encoding/hex"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/coretypes"
)

// PlanOptions configures Cosmos SQL pushdown planning.
type PlanOptions struct {
	ContainerID       string
	PartitionKeyPaths []string
	PartitionKey      string
	HasPartitionKey   bool
	SchemaMode        coretypes.SchemaMode
	MaxItemCount      int
	Continuation      string
	MaxScanDocs       int
}

// PlanCosmosPushdown computes the backend-agnostic coretypes.PushdownPlan for q.
func PlanCosmosPushdown(q *SelectQuery, opts PlanOptions, params map[string]any) coretypes.PushdownPlan {
	plan := coretypes.PushdownPlan{
		Query: coretypes.StructuredQuery{
			Collection: opts.ContainerID,
			KeyRange: coretypes.KeyRange{
				Collection: opts.ContainerID,
			},
			MaxScanDocs: opts.MaxScanDocs,
		},
	}

	if opts.HasPartitionKey {
		plan.Query.KeyRange.PrefixID = coretypes.EncodeDocKeyComponent(opts.PartitionKey) + "#~#"
	}

	if q == nil {
		return plan
	}

	// Derive single-partition PrefixID from WHERE if header was omitted.
	if !opts.HasPartitionKey && len(opts.PartitionKeyPaths) == 1 && q.FromExpr == nil {
		pkPath := JSONPointerToDotPath(opts.PartitionKeyPaths[0])
		if pkPath != "" {
			var foundPK string
			var hasPK bool
			var conflict bool
			for _, cl := range splitCosmosConjuncts(q.Where) {
				be, ok := cl.(BinaryExpr)
				if !ok || be.Op != "=" {
					continue
				}
				fieldPath, valExpr, okPair := matchFieldConstBinary(q.RootAlias, be, params)
				if !okPair || fieldPath != pkPath {
					continue
				}
				val, okVal := evalConstSQLExpr(valExpr, params)
				if !okVal || IsUndefined(val) {
					continue
				}
				cand := CanonicalPKElement(val)
				if !hasPK {
					foundPK = cand
					hasPK = true
				} else if foundPK != cand {
					conflict = true
				}
			}
			if hasPK && !conflict {
				plan.Query.KeyRange.PrefixID = coretypes.EncodeDocKeyComponent(foundPK) + "#~#"
			}
		}
	}

	if opts.SchemaMode.IsStrictEnvelope() {
		plan.HasResidual = true
		plan.FallbackReason = "strict_envelope"
		return plan
	}

	if q.FromExpr != nil {
		plan.HasResidual = true
		plan.FallbackReason = "unsupported_expr"
		return plan
	}

	if q.Where != nil {
		for _, cl := range splitCosmosConjuncts(q.Where) {
			filters, ok := cosmosClauseToFieldFilters(q.RootAlias, cl, params)
			if !ok {
				plan.HasResidual = true
				if plan.FallbackReason == "" {
					if be, isBin := cl.(BinaryExpr); isBin && be.Op == "OR" {
						plan.FallbackReason = "non_conjunctive_or"
					} else {
						plan.FallbackReason = "unsupported_expr"
					}
				}
				continue
			}
			plan.Query.Filters = append(plan.Query.Filters, filters...)
		}
	}

	// Conservative OrderBy + Limit pushdown only when query shape is flat,
	// conjunctive, unpaginated, and has no residual predicates.
	canPushOrderAndLimit := !plan.HasResidual &&
		len(q.Joins) == 0 &&
		len(q.GroupBy) == 0 &&
		len(CollectAggregates(q)) == 0 &&
		!q.Distinct &&
		opts.Continuation == ""

	var sortClauses []coretypes.SortClause
	if canPushOrderAndLimit && len(q.OrderBy) > 0 {
		for _, ob := range q.OrderBy {
			path, ok := resolveRootFieldPath(q.RootAlias, ob.Expr)
			if !ok || isCosmosSystemField(path) {
				canPushOrderAndLimit = false
				break
			}
			sortClauses = append(sortClauses, coretypes.SortClause{
				Path:       path,
				Descending: ob.Desc,
			})
		}
	}

	if canPushOrderAndLimit {
		plan.Query.OrderBy = sortClauses
		canLimit := true
		if q.IsSelectValue {
			if idExpr, ok := q.ValueExpr.(IdentExpr); !ok || idExpr.Name != q.RootAlias {
				canLimit = false
			}
		}
		if canLimit {
			var pushLim int
			if q.Top != nil {
				pushLim = *q.Top
			}
			if q.Limit != nil {
				off := 0
				if q.Offset != nil {
					off = *q.Offset
				}
				lim := off + *q.Limit
				if pushLim == 0 || lim < pushLim {
					pushLim = lim
				}
			}
			if opts.MaxItemCount > 0 {
				off := 0
				if q.Offset != nil && q.Top == nil {
					off = *q.Offset
				}
				pageNeed := off + opts.MaxItemCount + 1
				if pushLim == 0 || pageNeed < pushLim {
					pushLim = pageNeed
				}
			}
			if pushLim > 0 {
				plan.Query.Limit = pushLim
				plan.CanPushLimit = true
			}
		}
	}

	return plan
}

func splitCosmosConjuncts(expr SQLExpr) []SQLExpr {
	if expr == nil {
		return nil
	}
	if be, ok := expr.(BinaryExpr); ok && be.Op == "AND" {
		left := splitCosmosConjuncts(be.Left)
		right := splitCosmosConjuncts(be.Right)
		return append(left, right...)
	}
	return []SQLExpr{expr}
}

func cosmosClauseToFieldFilters(rootAlias string, expr SQLExpr, params map[string]any) ([]coretypes.FieldFilter, bool) {
	switch e := expr.(type) {
	case BinaryExpr:
		switch e.Op {
		case "=", "!=", "<", "<=", ">", ">=":
			if path, valExpr, ok := matchFieldConstBinary(rootAlias, e, params); ok {
				val, okVal := evalConstSQLExpr(valExpr, params)
				if okVal && !isCosmosSystemField(path) && isPushdownScalar(val) {
					return []coretypes.FieldFilter{{
						Path:  path,
						Op:    coretypes.FilterOp(e.Op),
						Value: val,
					}}, true
				}
			}
			if flipped, okFlip := flipComparisonOp(e.Op); okFlip {
				rev := BinaryExpr{Op: flipped, Left: e.Right, Right: e.Left}
				if path, valExpr, ok := matchFieldConstBinary(rootAlias, rev, params); ok {
					val, okVal := evalConstSQLExpr(valExpr, params)
					if okVal && !isCosmosSystemField(path) && isPushdownScalar(val) {
						return []coretypes.FieldFilter{{
							Path:  path,
							Op:    coretypes.FilterOp(flipped),
							Value: val,
						}}, true
					}
				}
			}
			return nil, false
		default:
			return nil, false
		}

	case InExpr:
		if e.Not || len(e.List) == 0 || len(e.List) > 30 {
			return nil, false
		}
		path, ok := resolveRootFieldPath(rootAlias, e.Left)
		if !ok || isCosmosSystemField(path) {
			return nil, false
		}
		vals := make([]any, 0, len(e.List))
		for _, item := range e.List {
			v, okVal := evalConstSQLExpr(item, params)
			if !okVal || !isPushdownScalar(v) {
				return nil, false
			}
			vals = append(vals, v)
		}
		return []coretypes.FieldFilter{{
			Path:  path,
			Op:    coretypes.FilterOpIn,
			Value: vals,
		}}, true

	case BetweenExpr:
		if e.Not {
			return nil, false
		}
		path, ok := resolveRootFieldPath(rootAlias, e.Expr)
		if !ok || isCosmosSystemField(path) {
			return nil, false
		}
		lo, okLo := evalConstSQLExpr(e.Low, params)
		hi, okHi := evalConstSQLExpr(e.High, params)
		if !okLo || !okHi || !isPushdownScalar(lo) || !isPushdownScalar(hi) {
			return nil, false
		}
		return []coretypes.FieldFilter{
			{Path: path, Op: coretypes.FilterOpGe, Value: lo},
			{Path: path, Op: coretypes.FilterOpLe, Value: hi},
		}, true

	case CallExpr:
		up := strings.ToUpper(strings.TrimSpace(e.Name))
		switch up {
		case "STARTSWITH":
			if len(e.Args) < 2 || len(e.Args) > 3 {
				return nil, false
			}
			if len(e.Args) == 3 {
				ignCase, okIC := evalConstSQLExpr(e.Args[2], params)
				if !okIC || IsTruthy(ignCase) {
					return nil, false
				}
			}
			path, ok := resolveRootFieldPath(rootAlias, e.Args[0])
			if !ok || isCosmosSystemField(path) {
				return nil, false
			}
			pfxVal, okVal := evalConstSQLExpr(e.Args[1], params)
			pfxStr, isStr := pfxVal.(string)
			if !okVal || !isStr || pfxStr == "" {
				return nil, false
			}
			return []coretypes.FieldFilter{{
				Path:  path,
				Op:    coretypes.FilterOpPrefix,
				Value: pfxStr,
			}}, true

		case "ARRAY_CONTAINS":
			if len(e.Args) < 2 || len(e.Args) > 3 {
				return nil, false
			}
			if len(e.Args) == 3 {
				partial, okP := evalConstSQLExpr(e.Args[2], params)
				if !okP || IsTruthy(partial) {
					return nil, false
				}
			}
			path, ok := resolveRootFieldPath(rootAlias, e.Args[0])
			if !ok || isCosmosSystemField(path) {
				return nil, false
			}
			elemVal, okVal := evalConstSQLExpr(e.Args[1], params)
			if !okVal || !isPushdownScalar(elemVal) {
				return nil, false
			}
			return []coretypes.FieldFilter{{
				Path:  path,
				Op:    coretypes.FilterOpArrayContains,
				Value: elemVal,
			}}, true
		}
	}
	return nil, false
}

func matchFieldConstBinary(rootAlias string, be BinaryExpr, params map[string]any) (string, SQLExpr, bool) {
	path, ok := resolveRootFieldPath(rootAlias, be.Left)
	if !ok {
		return "", nil, false
	}
	if _, isConst := evalConstSQLExpr(be.Right, params); !isConst {
		return "", nil, false
	}
	return path, be.Right, true
}

func flipComparisonOp(op string) (string, bool) {
	switch op {
	case "=", "!=":
		return op, true
	case "<":
		return ">", true
	case "<=":
		return ">=", true
	case ">":
		return "<", true
	case ">=":
		return "<=", true
	default:
		return "", false
	}
}

func resolveRootFieldPath(rootAlias string, expr SQLExpr) (string, bool) {
	if rootAlias == "" {
		rootAlias = "c"
	}
	var parts []string
	cur := expr
	for {
		me, ok := cur.(MemberExpr)
		if !ok {
			break
		}
		if me.Field == "" {
			return "", false
		}
		parts = append(parts, me.Field)
		cur = me.Object
	}
	id, ok := cur.(IdentExpr)
	if !ok || id.Name != rootAlias || len(parts) == 0 {
		return "", false
	}
	for i, j := 0, len(parts)-1; i < j; i, j = i+1, j-1 {
		parts[i], parts[j] = parts[j], parts[i]
	}
	return strings.Join(parts, "."), true
}

func evalConstSQLExpr(expr SQLExpr, params map[string]any) (any, bool) {
	switch e := expr.(type) {
	case LiteralExpr:
		if IsUndefined(e.Val) {
			return nil, false
		}
		return e.Val, true
	case ParamExpr:
		if params == nil {
			return nil, false
		}
		v, ok := params[e.Name]
		if !ok || IsUndefined(v) {
			return nil, false
		}
		return normalizeAnyValue(v), true
	case UnaryExpr:
		if e.Op == "-" || e.Op == "+" {
			v, ok := evalConstSQLExpr(e.Expr, params)
			if !ok {
				return nil, false
			}
			if e.Op == "+" {
				return v, true
			}
			if iv, okI := ToExactInt64(v); okI {
				return -iv, true
			}
			if fv, okF := ToFloat64(v); okF {
				return -fv, true
			}
		}
	}
	return nil, false
}

func isPushdownScalar(v any) bool {
	if v == nil || IsUndefined(v) {
		return false
	}
	switch v.(type) {
	case string, bool, int, int32, int64, float64, float32:
		return true
	default:
		return false
	}
}

func isCosmosSystemField(path string) bool {
	top := path
	if idx := strings.IndexByte(path, '.'); idx >= 0 {
		top = path[:idx]
	}
	switch top {
	case "_rid", "_self", "_etag", "_ts", "_attachments":
		return true
	}
	return false
}

// PlanTableODataPushdown computes the backend-agnostic PushdownPlan for an Azure Table OData query.
func PlanTableODataPushdown(table string, filter ODataExpr, nextPK, nextRK string, maxScanDocs int) coretypes.PushdownPlan {
	plan := coretypes.PushdownPlan{
		Query: coretypes.StructuredQuery{
			Collection: table,
			KeyRange: coretypes.KeyRange{
				Collection: table,
			},
			MaxScanDocs: maxScanDocs,
		},
	}

	type rkConstraint struct {
		op string
		rk string
	}
	var (
		fixedPK       string
		hasFixedPK    bool
		pkConflict    bool
		rkConstraints []rkConstraint
	)

	for _, cl := range splitODataConjuncts(filter) {
		bin, ok := cl.(ODataBinary)
		if !ok {
			plan.HasResidual = true
			if plan.FallbackReason == "" {
				plan.FallbackReason = "unsupported_expr"
			}
			continue
		}
		if bin.Op == "or" {
			plan.HasResidual = true
			if plan.FallbackReason == "" {
				plan.FallbackReason = "non_conjunctive_or"
			}
			continue
		}
		ident, litVal, effectiveOp, okPair := extractODataFieldLit(bin)
		if !okPair {
			plan.HasResidual = true
			if plan.FallbackReason == "" {
				plan.FallbackReason = "unsupported_expr"
			}
			continue
		}
		filterOp, okOp := odataRelToFilterOp(effectiveOp)
		if !okOp {
			plan.HasResidual = true
			if plan.FallbackReason == "" {
				plan.FallbackReason = "unsupported_expr"
			}
			continue
		}

		if ident.Name == "PartitionKey" && filterOp == coretypes.FilterOpEq {
			pkStr, isStr := litVal.(string)
			if isStr {
				if !hasFixedPK {
					fixedPK = pkStr
					hasFixedPK = true
				} else if fixedPK != pkStr {
					pkConflict = true
				}
				continue
			}
		}

		if ident.Name == "RowKey" && filterOp != coretypes.FilterOpNe {
			if rkStr, isStr := litVal.(string); isStr {
				rkConstraints = append(rkConstraints, rkConstraint{op: string(filterOp), rk: rkStr})
				continue
			}
		}

		if isPushdownScalar(litVal) {
			plan.Query.Filters = append(plan.Query.Filters, coretypes.FieldFilter{
				Path:  ident.Name,
				Op:    filterOp,
				Value: litVal,
			})
		} else {
			plan.HasResidual = true
			if plan.FallbackReason == "" {
				plan.FallbackReason = "unsupported_expr"
			}
		}
	}

	if hasFixedPK && !pkConflict {
		plan.Query.KeyRange.PrefixID = coretypes.EncodeDocKeyComponent(fixedPK) + "#~#"
	}

	hasPlainUpperBound := false
	hasExactRKEq := false
	for _, rc := range rkConstraints {
		if hasFixedPK && !pkConflict && coretypes.FilterOp(rc.op) == coretypes.FilterOpEq {
			docID := TableEntityDocID(fixedPK, rc.rk)
			if plan.Query.KeyRange.StartAt == "" || docID > plan.Query.KeyRange.StartAt {
				plan.Query.KeyRange.StartAt = docID
			}
			if plan.Query.KeyRange.EndAt == "" || docID < plan.Query.KeyRange.EndAt {
				plan.Query.KeyRange.EndAt = docID
			}
			hasExactRKEq = true
			continue
		}
		if hasFixedPK && !pkConflict && coretypes.EncodeOrderedStringKey(rc.rk) == rc.rk {
			docID := TableEntityDocID(fixedPK, rc.rk)
			switch coretypes.FilterOp(rc.op) {
			case coretypes.FilterOpGe:
				if plan.Query.KeyRange.StartAt == "" || docID > plan.Query.KeyRange.StartAt {
					plan.Query.KeyRange.StartAt = docID
				}
			case coretypes.FilterOpGt:
				if plan.Query.KeyRange.AfterID == "" || docID > plan.Query.KeyRange.AfterID {
					plan.Query.KeyRange.AfterID = docID
				}
			case coretypes.FilterOpLe:
				if plan.Query.KeyRange.EndAt == "" || docID < plan.Query.KeyRange.EndAt {
					plan.Query.KeyRange.EndAt = docID
				}
				hasPlainUpperBound = true
			case coretypes.FilterOpLt:
				if plan.Query.KeyRange.EndBefore == "" || docID < plan.Query.KeyRange.EndBefore {
					plan.Query.KeyRange.EndBefore = docID
				}
				hasPlainUpperBound = true
			}
			continue
		}
		plan.Query.Filters = append(plan.Query.Filters, coretypes.FieldFilter{
			Path:  "RowKey",
			Op:    coretypes.FilterOp(rc.op),
			Value: rc.rk,
		})
	}

	if hasFixedPK && !pkConflict && hasPlainUpperBound && !hasExactRKEq {
		xPrefix := coretypes.EncodeDocKeyComponent(fixedPK) + "#~#~x~"
		xKR := coretypes.KeyRange{
			Collection: table,
			PrefixID:   xPrefix,
		}
		for _, rc := range rkConstraints {
			hexRK := hex.EncodeToString([]byte(rc.rk))
			switch coretypes.FilterOp(rc.op) {
			case coretypes.FilterOpGe:
				start := xPrefix + hexRK
				if xKR.StartAt == "" || start > xKR.StartAt {
					xKR.StartAt = start
				}
			case coretypes.FilterOpGt:
				after := xPrefix + hexRK
				if xKR.AfterID == "" || after > xKR.AfterID {
					xKR.AfterID = after
				}
			case coretypes.FilterOpLe:
				endA := xPrefix + hexRK
				if xKR.EndAt == "" || endA < xKR.EndAt {
					xKR.EndAt = endA
				}
			case coretypes.FilterOpLt:
				endB := xPrefix + hexRK
				if xKR.EndBefore == "" || endB < xKR.EndBefore {
					xKR.EndBefore = endB
				}
			}
		}
		if nextPK == fixedPK && nextRK != "" {
			cursor := xPrefix + hex.EncodeToString([]byte(nextRK))
			if xKR.StartAt == "" || cursor > xKR.StartAt {
				xKR.StartAt = cursor
			}
		}
		plan.SupplementalXRange = &xKR
	}

	if nextPK != "" {
		if nextRK != "" && coretypes.EncodeOrderedStringKey(nextRK) == nextRK {
			cursorID := TableEntityDocID(nextPK, nextRK)
			if plan.Query.KeyRange.StartAt == "" || cursorID > plan.Query.KeyRange.StartAt {
				plan.Query.KeyRange.StartAt = cursorID
			}
		} else if nextRK == "" && plan.Query.KeyRange.PrefixID == "" {
			cursorID := coretypes.EncodeDocKeyComponent(nextPK) + "#~#"
			if plan.Query.KeyRange.StartAt == "" || cursorID > plan.Query.KeyRange.StartAt {
				plan.Query.KeyRange.StartAt = cursorID
			}
		}
	}

	return plan
}

func splitODataConjuncts(expr ODataExpr) []ODataExpr {
	if expr == nil {
		return nil
	}
	if bin, ok := expr.(ODataBinary); ok && bin.Op == "and" {
		return append(splitODataConjuncts(bin.Left), splitODataConjuncts(bin.Right)...)
	}
	return []ODataExpr{expr}
}

func odataRelToFilterOp(op string) (coretypes.FilterOp, bool) {
	switch op {
	case "eq":
		return coretypes.FilterOpEq, true
	case "ne":
		return coretypes.FilterOpNe, true
	case "lt":
		return coretypes.FilterOpLt, true
	case "le":
		return coretypes.FilterOpLe, true
	case "gt":
		return coretypes.FilterOpGt, true
	case "ge":
		return coretypes.FilterOpGe, true
	default:
		return "", false
	}
}

func extractODataFieldLit(bin ODataBinary) (ODataIdent, any, string, bool) {
	if id, ok := bin.Left.(ODataIdent); ok {
		if lit, okL := bin.Right.(ODataLit); okL {
			return id, lit.Val, bin.Op, true
		}
	}
	if lit, okL := bin.Left.(ODataLit); okL {
		if id, ok := bin.Right.(ODataIdent); ok {
			return id, lit.Val, flipODataRelOp(bin.Op), true
		}
	}
	return ODataIdent{}, nil, "", false
}

func flipODataRelOp(op string) string {
	switch op {
	case "lt":
		return "gt"
	case "le":
		return "ge"
	case "gt":
		return "lt"
	case "ge":
		return "le"
	default:
		return op
	}
}
