package servicebus

import "github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/sbcore"

// CompileCorrelationFilter compiles a Service Bus CorrelationFilter into a
// GCP Pub/Sub subscription filter string (max 256 bytes, or "" if unsupported/too long).
func CompileCorrelationFilter(cf *CorrelationFilter) string {
	return sbcore.CompileCorrelationFilter(cf)
}

// CompileSQLFilterToPubSub best-effort compiles simple Service Bus SQL filter predicates
// (`1=1`, `1=0`, `sys.Subject = '...'`, `key = '...'`, `key IN (...)`, `key IS NOT NULL`, `AND`)
// into Pub/Sub subscription filter syntax (<= 256 bytes), returning "" when bridge-side evaluation is needed.
func CompileSQLFilterToPubSub(expr string) string {
	return sbcore.CompileSQLFilterToPubSub(expr)
}

// MatchesRule reports whether msg satisfies rule (CorrelationFilter, SqlFilter, TrueFilter, FalseFilter).
func MatchesRule(rule RuleMeta, msg Message) bool {
	return sbcore.MatchesRule(rule, msg)
}

// ApplySQLRuleAction evaluates a Service Bus SqlRuleAction (`SET ...`, `REMOVE ...`)
// against a copy of msg and returns the modified Message.
func ApplySQLRuleAction(action string, msg Message) (Message, error) {
	return sbcore.ApplySQLRuleAction(action, msg)
}
