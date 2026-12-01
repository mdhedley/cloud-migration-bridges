package cosmos

import (
	"encoding/hex"
	"strings"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/nosqlstore"
	"github.com/mdhedley/cloud-migration-bridges/bridges/pkg/bridgecore/codec"
)

type cosmosPushdownPlan struct {
	query              nosqlstore.StructuredQuery
	supplementalXRange *nosqlstore.KeyRange
	hasResidual        bool
	canPushLimit       bool
	fallbackReason     string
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
	plan := cosmosPushdownPlan{
		query: nosqlstore.StructuredQuery{
			Collection: schema.ID,
			KeyRange: nosqlstore.KeyRange{
				Collection: schema.ID,
			},
			MaxScanDocs: maxScanDocs,
		},
	}

	if hasPKHeader {
		plan.query.KeyRange.PrefixID = nosqlstore.EncodeDocKeyComponent(pkHeader) + "#~#"
	}

	if q == nil {
		return plan
	}

	// Derive single-partition PrefixID from WHERE if header was omitted.
	if !hasPKHeader && len(schema.PartitionKey.Paths) == 1 && q.FromExpr == nil {
		pkPath := jsonPointerToDotPath(schema.PartitionKey.Paths[0])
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
				if !okVal || isUndefined(val) {
					continue
				}
				cand := canonicalPKElement(val)
				if !hasPK {
					foundPK = cand
					hasPK = true
				} else if foundPK != cand {
					conflict = true
				}
			}
			if hasPK && !conflict {
				plan.query.KeyRange.PrefixID = nosqlstore.EncodeDocKeyComponent(foundPK) + "#~#"
			}
		}
	}

	if schemaMode == codec.SchemaModeStrictEnvelope {
		plan.hasResidual = true
		plan.fallbackReason = "strict_envelope"
		return plan
	}

	if q.FromExpr != nil {
		plan.hasResidual = true
		plan.fallbackReason = "unsupported_expr"
		return plan
	}

	if q.Where != nil {
		for _, cl := range splitCosmosConjuncts(q.Where) {
			filters, ok := cosmosClauseToFieldFilters(q.RootAlias, cl, params)
			if !ok {
				plan.hasResidual = true
				if plan.fallbackReason == "" {
					if be, isBin := cl.(BinaryExpr); isBin && be.Op == "OR" {
						plan.fallbackReason = "non_conjunctive_or"
					} else {
						plan.fallbackReason = "unsupported_expr"
					}
				}
				continue
			}
			plan.query.Filters = append(plan.query.Filters, filters...)
		}
	}

	// Conservative OrderBy + Limit pushdown only when query shape is flat,
	// conjunctive, unpaginated, and has no residual predicates.
	canPushOrderAndLimit := !plan.hasResidual &&
		len(q.Joins) == 0 &&
		len(q.GroupBy) == 0 &&
		len(collectAggregates(q)) == 0 &&
		!q.Distinct &&
		continuation == ""

	var sortClauses []nosqlstore.SortClause
	if canPushOrderAndLimit && len(q.OrderBy) > 0 {
		for _, ob := range q.OrderBy {
			path, ok := resolveRootFieldPath(q.RootAlias, ob.Expr)
			if !ok || isCosmosSystemField(path) {
				canPushOrderAndLimit = false
				break
			}
			sortClauses = append(sortClauses, nosqlstore.SortClause{
				Path:       path,
				Descending: ob.Desc,
			})
		}
	}

	if canPushOrderAndLimit {
		plan.query.OrderBy = sortClauses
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
			if maxItemCount > 0 {
				off := 0
				if q.Offset != nil && q.Top == nil {
					off = *q.Offset
				}
				pageNeed := off + maxItemCount + 1
				if pushLim == 0 || pageNeed < pushLim {
					pushLim = pageNeed
				}
			}
			if pushLim > 0 {
				plan.query.Limit = pushLim
				plan.canPushLimit = true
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

func cosmosClauseToFieldFilters(rootAlias string, expr SQLExpr, params map[string]any) ([]nosqlstore.FieldFilter, bool) {
	switch e := expr.(type) {
	case BinaryExpr:
		switch e.Op {
		case "=", "!=", "<", "<=", ">", ">=":
			if path, valExpr, ok := matchFieldConstBinary(rootAlias, e, params); ok {
				val, okVal := evalConstSQLExpr(valExpr, params)
				if okVal && !isCosmosSystemField(path) && isPushdownScalar(val) {
					return []nosqlstore.FieldFilter{{
						Path:  path,
						Op:    nosqlstore.FilterOp(e.Op),
						Value: val,
					}}, true
				}
			}
			// Check reversed literal <op> field.
			if flipped, okFlip := flipComparisonOp(e.Op); okFlip {
				rev := BinaryExpr{Op: flipped, Left: e.Right, Right: e.Left}
				if path, valExpr, ok := matchFieldConstBinary(rootAlias, rev, params); ok {
					val, okVal := evalConstSQLExpr(valExpr, params)
					if okVal && !isCosmosSystemField(path) && isPushdownScalar(val) {
						return []nosqlstore.FieldFilter{{
							Path:  path,
							Op:    nosqlstore.FilterOp(flipped),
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
		return []nosqlstore.FieldFilter{{
			Path:  path,
			Op:    nosqlstore.FilterOpIn,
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
		return []nosqlstore.FieldFilter{
			{Path: path, Op: nosqlstore.FilterOpGe, Value: lo},
			{Path: path, Op: nosqlstore.FilterOpLe, Value: hi},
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
				if !okIC || isTruthy(ignCase) {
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
			return []nosqlstore.FieldFilter{{
				Path:  path,
				Op:    nosqlstore.FilterOpPrefix,
				Value: pfxStr,
			}}, true

		case "ARRAY_CONTAINS":
			if len(e.Args) < 2 || len(e.Args) > 3 {
				return nil, false
			}
			if len(e.Args) == 3 {
				partial, okP := evalConstSQLExpr(e.Args[2], params)
				if !okP || isTruthy(partial) {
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
			return []nosqlstore.FieldFilter{{
				Path:  path,
				Op:    nosqlstore.FilterOpArrayContains,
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
		if isUndefined(e.Val) {
			return nil, false
		}
		return e.Val, true
	case ParamExpr:
		if params == nil {
			return nil, false
		}
		v, ok := params[e.Name]
		if !ok || isUndefined(v) {
			return nil, false
		}
		return v, true
	case UnaryExpr:
		if e.Op == "-" || e.Op == "+" {
			v, ok := evalConstSQLExpr(e.Expr, params)
			if !ok {
				return nil, false
			}
			if e.Op == "+" {
				return v, true
			}
			if iv, okI := toInt64(v); okI {
				return -iv, true
			}
			if fv, okF := toFloat64(v); okF {
				return -fv, true
			}
		}
	}
	return nil, false
}

func isPushdownScalar(v any) bool {
	if v == nil || isUndefined(v) {
		return false
	}
	switch v.(type) {
	case string, bool, int, int64, float64, float32:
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

func jsonPointerToDotPath(pointer string) string {
	trimmed := strings.TrimPrefix(strings.TrimSpace(pointer), "/")
	if trimmed == "" {
		return ""
	}
	segs := strings.Split(trimmed, "/")
	for i, s := range segs {
		segs[i] = strings.ReplaceAll(strings.ReplaceAll(s, "~1", "/"), "~0", "~")
		if strings.Contains(segs[i], ".") {
			return ""
		}
	}
	return strings.Join(segs, ".")
}

func planTableODataPushdown(table string, filter odataExpr, nextPK, nextRK string, maxScanDocs int) cosmosPushdownPlan {
	plan := cosmosPushdownPlan{
		query: nosqlstore.StructuredQuery{
			Collection: table,
			KeyRange: nosqlstore.KeyRange{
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
		bin, ok := cl.(odataBinary)
		if !ok {
			plan.hasResidual = true
			if plan.fallbackReason == "" {
				plan.fallbackReason = "unsupported_expr"
			}
			continue
		}
		if bin.op == "or" {
			plan.hasResidual = true
			if plan.fallbackReason == "" {
				plan.fallbackReason = "non_conjunctive_or"
			}
			continue
		}
		ident, litVal, effectiveOp, okPair := extractODataFieldLit(bin)
		if !okPair {
			plan.hasResidual = true
			if plan.fallbackReason == "" {
				plan.fallbackReason = "unsupported_expr"
			}
			continue
		}
		filterOp, okOp := odataRelToFilterOp(effectiveOp)
		if !okOp {
			plan.hasResidual = true
			if plan.fallbackReason == "" {
				plan.fallbackReason = "unsupported_expr"
			}
			continue
		}

		if ident.name == "PartitionKey" && filterOp == nosqlstore.FilterOpEq {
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

		if ident.name == "RowKey" && filterOp != nosqlstore.FilterOpNe {
			if rkStr, isStr := litVal.(string); isStr {
				rkConstraints = append(rkConstraints, rkConstraint{op: string(filterOp), rk: rkStr})
				continue
			}
		}

		if isPushdownScalar(litVal) {
			plan.query.Filters = append(plan.query.Filters, nosqlstore.FieldFilter{
				Path:  ident.name,
				Op:    filterOp,
				Value: litVal,
			})
		} else {
			plan.hasResidual = true
			if plan.fallbackReason == "" {
				plan.fallbackReason = "unsupported_expr"
			}
		}
	}

	if hasFixedPK && !pkConflict {
		plan.query.KeyRange.PrefixID = nosqlstore.EncodeDocKeyComponent(fixedPK) + "#~#"
	}

	hasPlainUpperBound := false
	hasExactRKEq := false
	for _, rc := range rkConstraints {
		if hasFixedPK && !pkConflict && nosqlstore.FilterOp(rc.op) == nosqlstore.FilterOpEq {
			docID := tableEntityDocID(fixedPK, rc.rk)
			if plan.query.KeyRange.StartAt == "" || docID > plan.query.KeyRange.StartAt {
				plan.query.KeyRange.StartAt = docID
			}
			if plan.query.KeyRange.EndAt == "" || docID < plan.query.KeyRange.EndAt {
				plan.query.KeyRange.EndAt = docID
			}
			hasExactRKEq = true
			continue
		}
		if hasFixedPK && !pkConflict && nosqlstore.EncodeOrderedStringKey(rc.rk) == rc.rk {
			docID := tableEntityDocID(fixedPK, rc.rk)
			switch nosqlstore.FilterOp(rc.op) {
			case nosqlstore.FilterOpGe:
				if plan.query.KeyRange.StartAt == "" || docID > plan.query.KeyRange.StartAt {
					plan.query.KeyRange.StartAt = docID
				}
			case nosqlstore.FilterOpGt:
				if plan.query.KeyRange.AfterID == "" || docID > plan.query.KeyRange.AfterID {
					plan.query.KeyRange.AfterID = docID
				}
			case nosqlstore.FilterOpLe:
				if plan.query.KeyRange.EndAt == "" || docID < plan.query.KeyRange.EndAt {
					plan.query.KeyRange.EndAt = docID
				}
				hasPlainUpperBound = true
			case nosqlstore.FilterOpLt:
				if plan.query.KeyRange.EndBefore == "" || docID < plan.query.KeyRange.EndBefore {
					plan.query.KeyRange.EndBefore = docID
				}
				hasPlainUpperBound = true
			}
			continue
		}
		plan.query.Filters = append(plan.query.Filters, nosqlstore.FieldFilter{
			Path:  "RowKey",
			Op:    nosqlstore.FilterOp(rc.op),
			Value: rc.rk,
		})
	}

	if hasFixedPK && !pkConflict && hasPlainUpperBound && !hasExactRKEq {
		xPrefix := nosqlstore.EncodeDocKeyComponent(fixedPK) + "#~#~x~"
		xKR := nosqlstore.KeyRange{
			Collection: table,
			PrefixID:   xPrefix,
		}
		for _, rc := range rkConstraints {
			hexRK := hex.EncodeToString([]byte(rc.rk))
			switch nosqlstore.FilterOp(rc.op) {
			case nosqlstore.FilterOpGe:
				start := xPrefix + hexRK
				if xKR.StartAt == "" || start > xKR.StartAt {
					xKR.StartAt = start
				}
			case nosqlstore.FilterOpGt:
				after := xPrefix + hexRK
				if xKR.AfterID == "" || after > xKR.AfterID {
					xKR.AfterID = after
				}
			case nosqlstore.FilterOpLe:
				endA := xPrefix + hexRK
				if xKR.EndAt == "" || endA < xKR.EndAt {
					xKR.EndAt = endA
				}
			case nosqlstore.FilterOpLt:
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
		plan.supplementalXRange = &xKR
	}

	if nextPK != "" {
		if nextRK != "" && nosqlstore.EncodeOrderedStringKey(nextRK) == nextRK {
			cursorID := tableEntityDocID(nextPK, nextRK)
			if plan.query.KeyRange.StartAt == "" || cursorID > plan.query.KeyRange.StartAt {
				plan.query.KeyRange.StartAt = cursorID
			}
		} else if nextRK == "" && plan.query.KeyRange.PrefixID == "" {
			cursorID := nosqlstore.EncodeDocKeyComponent(nextPK) + "#~#"
			if plan.query.KeyRange.StartAt == "" || cursorID > plan.query.KeyRange.StartAt {
				plan.query.KeyRange.StartAt = cursorID
			}
		}
	}

	return plan
}

func splitODataConjuncts(expr odataExpr) []odataExpr {
	if expr == nil {
		return nil
	}
	if bin, ok := expr.(odataBinary); ok && bin.op == "and" {
		return append(splitODataConjuncts(bin.left), splitODataConjuncts(bin.right)...)
	}
	return []odataExpr{expr}
}

func odataRelToFilterOp(op string) (nosqlstore.FilterOp, bool) {
	switch op {
	case "eq":
		return nosqlstore.FilterOpEq, true
	case "ne":
		return nosqlstore.FilterOpNe, true
	case "lt":
		return nosqlstore.FilterOpLt, true
	case "le":
		return nosqlstore.FilterOpLe, true
	case "gt":
		return nosqlstore.FilterOpGt, true
	case "ge":
		return nosqlstore.FilterOpGe, true
	default:
		return "", false
	}
}

func extractODataFieldLit(bin odataBinary) (odataIdent, any, string, bool) {
	if id, ok := bin.left.(odataIdent); ok {
		if lit, okL := bin.right.(odataLit); okL {
			return id, lit.val, bin.op, true
		}
	}
	if lit, okL := bin.left.(odataLit); okL {
		if id, ok := bin.right.(odataIdent); ok {
			return id, lit.val, flipODataRelOp(bin.op), true
		}
	}
	return odataIdent{}, nil, "", false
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
