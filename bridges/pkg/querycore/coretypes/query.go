package coretypes

import (
	"fmt"
	"strings"
)

// KeyRange configures lexicographical ID range scans.
// StartAt, AfterID, EndAt, and EndBefore are order-independent bounds:
//   - StartAt:   id >= StartAt (inclusive lower bound)
//   - AfterID:   id > AfterID  (exclusive lower bound)
//   - EndAt:     id <= EndAt   (inclusive upper bound)
//   - EndBefore: id < EndBefore (exclusive upper bound)
//
// StartAfter is a directional pagination cursor:
//   - !Descending: id > StartAfter
//   - Descending:  id < StartAfter
type KeyRange struct {
	Collection string
	PrefixID   string
	StartAt    string
	AfterID    string
	StartAfter string
	EndAt      string
	EndBefore  string
	Limit      int
	Descending bool
}

// FilterOp identifies a conjunctive field predicate operator in StructuredQuery.
type FilterOp string

const (
	FilterOpEq            FilterOp = "="
	FilterOpNe            FilterOp = "!="
	FilterOpLt            FilterOp = "<"
	FilterOpLe            FilterOp = "<="
	FilterOpGt            FilterOp = ">"
	FilterOpGe            FilterOp = ">="
	FilterOpIn            FilterOp = "IN"
	FilterOpArrayContains FilterOp = "ARRAY_CONTAINS"
	FilterOpPrefix        FilterOp = "PREFIX"
)

// FieldFilter expresses a single field predicate evaluated conjunctively.
type FieldFilter struct {
	Path  string
	Op    FilterOp
	Value any
}

// SortClause expresses an output sort directive over a document field path.
type SortClause struct {
	Path       string
	Descending bool
}

// StructuredQuery describes a pushdown-capable collection query with optional
// KeyRange bounds, conjunctive field filters, ordering, limit, and scan cap.
type StructuredQuery struct {
	Collection  string
	KeyRange    KeyRange
	Filters     []FieldFilter
	OrderBy     []SortClause
	Limit       int
	MaxScanDocs int
}

// SchemaMode controls whether bridge payloads are stored as clean native GCP
// documents/messages (BILINGUAL_NATIVE, default) or wrapped in strict lossless
// wire envelopes (STRICT_ENVELOPE).
type SchemaMode string

const (
	SchemaModeBilingualNative SchemaMode = "BILINGUAL_NATIVE"
	SchemaModeStrictEnvelope  SchemaMode = "STRICT_ENVELOPE"
	// SchemaModeAuto is an alias for the default BILINGUAL_NATIVE mode.
	SchemaModeAuto SchemaMode = SchemaModeBilingualNative
)

// ParseSchemaMode parses a case-insensitive schema mode string.
// Empty/whitespace input defaults to SchemaModeBilingualNative.
func ParseSchemaMode(raw string) (SchemaMode, error) {
	trimmed := strings.ToUpper(strings.TrimSpace(raw))
	if trimmed == "" {
		return SchemaModeBilingualNative, nil
	}
	switch SchemaMode(trimmed) {
	case SchemaModeBilingualNative:
		return SchemaModeBilingualNative, nil
	case SchemaModeStrictEnvelope:
		return SchemaModeStrictEnvelope, nil
	default:
		return "", fmt.Errorf("coretypes: invalid schema mode %q (expected %s or %s)", raw, SchemaModeBilingualNative, SchemaModeStrictEnvelope)
	}
}

// IsBilingualNative reports whether m is SchemaModeBilingualNative (or empty default).
func (m SchemaMode) IsBilingualNative() bool {
	return m == "" || m == SchemaModeBilingualNative
}

// IsStrictEnvelope reports whether m is SchemaModeStrictEnvelope.
func (m SchemaMode) IsStrictEnvelope() bool {
	return m == SchemaModeStrictEnvelope
}

// String returns the canonical string representation of m.
func (m SchemaMode) String() string {
	if m == "" {
		return string(SchemaModeBilingualNative)
	}
	return string(m)
}

// SelectKind classifies the projection shape of a compiled query so the host
// can return matched int32[] indices for full-doc selections instead of
// re-marshaling entire documents across the Wasm boundary (Speedup #1).
type SelectKind uint8

const (
	SelectKindFullDoc   SelectKind = 0
	SelectKindProjected SelectKind = 1
	SelectKindScalar    SelectKind = 2
	SelectKindAggregate SelectKind = 3
	SelectKindValue     SelectKind = 4
)

// String returns the canonical string name of k.
func (k SelectKind) String() string {
	switch k {
	case SelectKindFullDoc:
		return "full_doc"
	case SelectKindProjected:
		return "projected"
	case SelectKindScalar:
		return "scalar"
	case SelectKindAggregate:
		return "aggregate"
	case SelectKindValue:
		return "value"
	default:
		return fmt.Sprintf("SelectKind(%d)", k)
	}
}

// ParseSelectKind parses a SelectKind name.
func ParseSelectKind(raw string) (SelectKind, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "full_doc", "fulldoc", "":
		return SelectKindFullDoc, nil
	case "projected":
		return SelectKindProjected, nil
	case "scalar":
		return SelectKindScalar, nil
	case "aggregate":
		return SelectKindAggregate, nil
	case "value":
		return SelectKindValue, nil
	default:
		return SelectKindFullDoc, fmt.Errorf("coretypes: unknown select kind %q", raw)
	}
}

// SupportsMatchedIndices reports whether residual evaluation for this select
// kind can return int32[] matched document indices without re-marshaling docs.
func (k SelectKind) SupportsMatchedIndices() bool {
	return k == SelectKindFullDoc
}

// PushdownPlan captures the backend-agnostic query pushdown plan computed by
// compile_query for Cosmos SQL, DynamoDB, and OData queries.
type PushdownPlan struct {
	Query              StructuredQuery
	SupplementalXRange *KeyRange
	HasResidual        bool
	CanPushLimit       bool
	FallbackReason     string
}

// CompileResult is the Speedup #1 output returned by compile_query so the host
// can push down clean queries directly and project only ReferencedFields when
// residual evaluation is required.
type CompileResult struct {
	PushdownPlan     PushdownPlan
	HasResidual      bool
	ReferencedFields []string
	SelectKind       SelectKind
	ASTKey           string
	Diagnostics      []string
	Error            *QueryError
}
