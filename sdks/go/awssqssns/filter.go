package awssqssns

import "github.com/mdhedley/cloud-migration-bridges/bridges/pkg/querycore/snscore"

const maxPubSubFilterBytes = snscore.MaxPubSubFilterBytes

// MatchesFilterPolicy evaluates an SNS FilterPolicy JSON string against
// MessageAttributes or MessageBody via snscore.
func MatchesFilterPolicy(policyJSON string, attrs map[string]MessageAttributeValue, body, scope string) bool {
	return snscore.MatchesFilterPolicy(policyJSON, attrs, body, scope)
}

// CompilePubSubFilter translates supported MessageAttributes-scoped SNS FilterPolicy
// clauses into a GCP Pub/Sub subscription filter expression (<= 256 bytes).
func CompilePubSubFilter(policyJSON string) string {
	return snscore.CompilePubSubFilter(policyJSON)
}

// CompilePubSubFilterWithScope translates supported SNS FilterPolicy clauses into
// a GCP Pub/Sub subscription filter expression (<= 256 bytes) via snscore.
func CompilePubSubFilterWithScope(policyJSON, scope string) (string, bool) {
	return snscore.CompilePubSubFilterWithScope(policyJSON, scope)
}
