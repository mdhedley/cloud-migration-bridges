// Package sbcore implements pure sans-I/O Azure Service Bus message modeling,
// SQL-92 subscription rule filter/action compilation and evaluation, correlation
// filter matching, and mixed-endian .NET Guid LockToken conversion.
//
// Key components:
//   - Message, BrokerProperties, RuleMeta, and CorrelationFilter models
//   - Bounded SQL-92 RuleEngine and batch/pushdown compilers (NewRuleEngine,
//     MatchesRule, EvalRuleBatch, EvalSQLFilter, EvalSQLFilterBatch,
//     CompileSQLFilterToPubSub, CompileCorrelationFilter)
//   - Wire conversion helpers (UUIDToDotNetGuidBytes, DotNetGuidBytesToUUID,
//     ClampAckDeadline, FormatRFC1123UTC, MessageFromBatchValue,
//     MessageToBatchValue)
package sbcore
