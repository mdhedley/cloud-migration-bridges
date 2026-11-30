package eventgrid

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// AdvancedFilter mirrors Azure Event Grid AdvancedFilter operators.
type AdvancedFilter struct {
	OperatorType string `json:"operatorType"`
	Key          string `json:"key"`
	Value        any    `json:"value,omitempty"`
	Values       []any  `json:"values,omitempty"`
}

// SubscriptionFilter mirrors Azure Event Grid EventSubscriptionFilter.
type SubscriptionFilter struct {
	IncludedEventTypes     []string         `json:"includedEventTypes,omitempty"`
	SubjectBeginsWith      string           `json:"subjectBeginsWith,omitempty"`
	SubjectEndsWith        string           `json:"subjectEndsWith,omitempty"`
	IsSubjectCaseSensitive bool             `json:"isSubjectCaseSensitive,omitempty"`
	AdvancedFilters        []AdvancedFilter `json:"advancedFilters,omitempty"`
}

// Matches evaluates f against ce (returning true if f is nil or all predicates pass).
func (f *SubscriptionFilter) Matches(ce CloudEvent) bool {
	if f == nil {
		return true
	}
	if len(f.IncludedEventTypes) > 0 {
		matchedType := false
		for _, allowed := range f.IncludedEventTypes {
			if strings.EqualFold(allowed, "All") || ce.Type == allowed {
				matchedType = true
				break
			}
		}
		if !matchedType {
			return false
		}
	}

	if f.SubjectBeginsWith != "" {
		if f.IsSubjectCaseSensitive {
			if !strings.HasPrefix(ce.Subject, f.SubjectBeginsWith) {
				return false
			}
		} else {
			if !strings.HasPrefix(strings.ToLower(ce.Subject), strings.ToLower(f.SubjectBeginsWith)) {
				return false
			}
		}
	}

	if f.SubjectEndsWith != "" {
		if f.IsSubjectCaseSensitive {
			if !strings.HasSuffix(ce.Subject, f.SubjectEndsWith) {
				return false
			}
		} else {
			if !strings.HasSuffix(strings.ToLower(ce.Subject), strings.ToLower(f.SubjectEndsWith)) {
				return false
			}
		}
	}

	for _, af := range f.AdvancedFilters {
		if !evalAdvancedFilter(af, ce) {
			return false
		}
	}
	return true
}

func evalAdvancedFilter(af AdvancedFilter, ce CloudEvent) bool {
	val, present := resolveCloudEventKey(ce, af.Key)
	op := strings.TrimSpace(af.OperatorType)

	switch op {
	case "IsNullOrUndefined":
		return !present || val == nil
	case "IsNotNull":
		return present && val != nil
	}

	if !present || val == nil {
		return false
	}

	switch op {
	case "BoolEquals":
		bVal, ok1 := asBool(val)
		bExp, ok2 := asBool(af.Value)
		return ok1 && ok2 && bVal == bExp

	case "NumberGreaterThan", "NumberGreaterThanOrEquals", "NumberLessThan", "NumberLessThanOrEquals":
		numVal, ok1 := asFloat64(val)
		numExp, ok2 := asFloat64(af.Value)
		if !ok1 || !ok2 {
			return false
		}
		switch op {
		case "NumberGreaterThan":
			return numVal > numExp
		case "NumberGreaterThanOrEquals":
			return numVal >= numExp
		case "NumberLessThan":
			return numVal < numExp
		case "NumberLessThanOrEquals":
			return numVal <= numExp
		}

	case "NumberIn", "NumberNotIn":
		numVal, ok := asFloat64(val)
		if !ok {
			return false
		}
		found := false
		for _, cand := range af.Values {
			if cNum, ok2 := asFloat64(cand); ok2 && numVal == cNum {
				found = true
				break
			}
		}
		if op == "NumberIn" {
			return found
		}
		return !found

	case "StringBeginsWith":
		s, ok := asString(val)
		if !ok {
			return false
		}
		for _, cand := range filterValues(af) {
			if strings.HasPrefix(strings.ToLower(s), strings.ToLower(cand)) {
				return true
			}
		}
		return false

	case "StringEndsWith":
		s, ok := asString(val)
		if !ok {
			return false
		}
		for _, cand := range filterValues(af) {
			if strings.HasSuffix(strings.ToLower(s), strings.ToLower(cand)) {
				return true
			}
		}
		return false

	case "StringContains":
		s, ok := asString(val)
		if !ok {
			return false
		}
		for _, cand := range filterValues(af) {
			if strings.Contains(strings.ToLower(s), strings.ToLower(cand)) {
				return true
			}
		}
		return false

	case "StringIn", "StringNotIn":
		s, ok := asString(val)
		if !ok {
			return false
		}
		found := false
		for _, cand := range filterValues(af) {
			if strings.EqualFold(s, cand) {
				found = true
				break
			}
		}
		if op == "StringIn" {
			return found
		}
		return !found
	}
	return false
}

func resolveCloudEventKey(ce CloudEvent, key string) (any, bool) {
	k := strings.TrimSpace(key)
	switch strings.ToLower(k) {
	case "id":
		return ce.ID, ce.ID != ""
	case "source":
		return ce.Source, ce.Source != ""
	case "type", "eventtype":
		return ce.Type, ce.Type != ""
	case "subject":
		return ce.Subject, ce.Subject != ""
	case "time", "eventtime":
		return ce.Time, ce.Time != ""
	case "datacontenttype":
		return ce.DataContentType, ce.DataContentType != ""
	case "dataschema":
		return ce.DataSchema, ce.DataSchema != ""
	case "dataversion":
		v := ce.ExtensionString("egdataversion")
		return v, v != ""
	}
	if strings.HasPrefix(k, "data.") || k == "data" {
		if k == "data" {
			return ce.Data, ce.Data != nil
		}
		return walkJSONPath(ce.Data, strings.Split(strings.TrimPrefix(k, "data."), "."))
	}
	if ce.Extensions != nil {
		if v, ok := ce.Extensions[k]; ok {
			return v, true
		}
	}
	return walkJSONPath(ce.Data, strings.Split(k, "."))
}

func walkJSONPath(cur any, parts []string) (any, bool) {
	for _, part := range parts {
		m, ok := cur.(map[string]any)
		if !ok {
			return nil, false
		}
		v, exists := m[part]
		if !exists {
			return nil, false
		}
		cur = v
	}
	return cur, true
}

func filterValues(af AdvancedFilter) []string {
	var out []string
	if af.Value != nil {
		if s, ok := asString(af.Value); ok {
			out = append(out, s)
		}
	}
	for _, v := range af.Values {
		if s, ok := asString(v); ok {
			out = append(out, s)
		}
	}
	return out
}

func asString(v any) (string, bool) {
	switch tv := v.(type) {
	case string:
		return tv, true
	case fmt.Stringer:
		return tv.String(), true
	default:
		return "", false
	}
}

func asBool(v any) (bool, bool) {
	switch tv := v.(type) {
	case bool:
		return tv, true
	case string:
		b, err := strconv.ParseBool(tv)
		return b, err == nil
	default:
		return false, false
	}
}

func asFloat64(v any) (float64, bool) {
	switch tv := v.(type) {
	case float64:
		return tv, !math.IsNaN(tv)
	case float32:
		return float64(tv), !math.IsNaN(float64(tv))
	case int:
		return float64(tv), true
	case int64:
		return float64(tv), true
	case string:
		f, err := strconv.ParseFloat(tv, 64)
		return f, err == nil && !math.IsNaN(f)
	default:
		return 0, false
	}
}

// CompileToEventarcCEL compiles a SubscriptionFilter into an Eventarc Advanced CEL expression.
func CompileToEventarcCEL(f *SubscriptionFilter) string {
	if f == nil {
		return "true"
	}
	var clauses []string
	if len(f.IncludedEventTypes) > 0 {
		quoted := make([]string, 0, len(f.IncludedEventTypes))
		for _, t := range f.IncludedEventTypes {
			quoted = append(quoted, strconv.Quote(t))
		}
		clauses = append(clauses, "message.type in ["+strings.Join(quoted, ", ")+"]")
	}
	if f.SubjectBeginsWith != "" {
		if f.IsSubjectCaseSensitive {
			clauses = append(clauses, fmt.Sprintf("message.subject.startsWith(%s)", strconv.Quote(f.SubjectBeginsWith)))
		} else {
			clauses = append(clauses, fmt.Sprintf("message.subject.lowerAscii().startsWith(%s)", strconv.Quote(strings.ToLower(f.SubjectBeginsWith))))
		}
	}
	if f.SubjectEndsWith != "" {
		if f.IsSubjectCaseSensitive {
			clauses = append(clauses, fmt.Sprintf("message.subject.endsWith(%s)", strconv.Quote(f.SubjectEndsWith)))
		} else {
			clauses = append(clauses, fmt.Sprintf("message.subject.lowerAscii().endsWith(%s)", strconv.Quote(strings.ToLower(f.SubjectEndsWith))))
		}
	}
	for _, af := range f.AdvancedFilters {
		if c := compileAdvancedFilterCEL(af); c != "" {
			clauses = append(clauses, c)
		}
	}
	if len(clauses) == 0 {
		return "true"
	}
	return strings.Join(clauses, " && ")
}

func compileAdvancedFilterCEL(af AdvancedFilter) string {
	field := celFieldExpr(af.Key)
	switch af.OperatorType {
	case "NumberGreaterThan":
		if n, ok := asFloat64(af.Value); ok {
			return fmt.Sprintf("double(%s) > %s", field, strconv.FormatFloat(n, 'g', -1, 64))
		}
	case "NumberGreaterThanOrEquals":
		if n, ok := asFloat64(af.Value); ok {
			return fmt.Sprintf("double(%s) >= %s", field, strconv.FormatFloat(n, 'g', -1, 64))
		}
	case "NumberLessThan":
		if n, ok := asFloat64(af.Value); ok {
			return fmt.Sprintf("double(%s) < %s", field, strconv.FormatFloat(n, 'g', -1, 64))
		}
	case "NumberLessThanOrEquals":
		if n, ok := asFloat64(af.Value); ok {
			return fmt.Sprintf("double(%s) <= %s", field, strconv.FormatFloat(n, 'g', -1, 64))
		}
	case "StringContains":
		vals := filterValues(af)
		if len(vals) > 0 {
			return fmt.Sprintf("string(%s).contains(%s)", field, strconv.Quote(vals[0]))
		}
	case "StringIn":
		vals := filterValues(af)
		quoted := make([]string, len(vals))
		for i, v := range vals {
			quoted[i] = strconv.Quote(v)
		}
		return fmt.Sprintf("%s in [%s]", field, strings.Join(quoted, ", "))
	case "StringNotIn":
		vals := filterValues(af)
		quoted := make([]string, len(vals))
		for i, v := range vals {
			quoted[i] = strconv.Quote(v)
		}
		return fmt.Sprintf("!(%s in [%s])", field, strings.Join(quoted, ", "))
	case "IsNotNull":
		return fmt.Sprintf("%s != null", field)
	case "IsNullOrUndefined":
		return fmt.Sprintf("%s == null", field)
	}
	return ""
}

func celFieldExpr(key string) string {
	k := strings.TrimSpace(key)
	switch strings.ToLower(k) {
	case "subject":
		return "message.subject"
	case "type", "eventtype":
		return "message.type"
	case "source":
		return "message.source"
	case "id":
		return "message.id"
	}
	if strings.HasPrefix(k, "data.") {
		return "json.decode(message.data)." + strings.TrimPrefix(k, "data.")
	}
	return "message.attributes[" + strconv.Quote(k) + "]"
}

// CompileToPubSubFilter compiles basic CloudEvents attribute predicates into a Pub/Sub filter string.
// Enforces GCP Pub/Sub's 256-byte limit and skips ce-type filtering when "All" is included.
func CompileToPubSubFilter(f *SubscriptionFilter) string {
	if f == nil {
		return ""
	}
	var clauses []string
	if len(f.IncludedEventTypes) > 0 {
		hasAll := false
		parts := make([]string, 0, len(f.IncludedEventTypes))
		for _, t := range f.IncludedEventTypes {
			if strings.EqualFold(t, "All") {
				hasAll = true
				break
			}
			parts = append(parts, fmt.Sprintf(`attributes."ce-type" = %s`, strconv.Quote(t)))
		}
		if !hasAll && len(parts) > 0 {
			clauses = append(clauses, "("+strings.Join(parts, " OR ")+")")
		}
	}
	if f.SubjectBeginsWith != "" && f.IsSubjectCaseSensitive {
		clauses = append(clauses, fmt.Sprintf(`hasPrefix(attributes."ce-subject", %s)`, strconv.Quote(f.SubjectBeginsWith)))
	}
	res := strings.Join(clauses, " AND ")
	if len(res) > 256 {
		return ""
	}
	return res
}
