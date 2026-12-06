// Package snscore implements pure sans-I/O AWS SNS FilterPolicy compilation and
// evaluation, AWS SQS MD5 digest computation, stateless HMAC-SHA256 receipt
// handle codecs, and AWS Query parameter parsing.
//
// Key components:
//   - Bounded FilterCache and SNS FilterPolicy matching/pushdown
//     (ParseFilterPolicy, EvalFilterPolicy, EvalFilterPolicyBatch,
//     MatchesFilterPolicy, CompilePubSubFilter, CompilePubSubFilterWithScope)
//   - SQS attribute filtering and strict MD5 computation (IsInternalSQSAttribute,
//     StripInternalAttributes, ComputeBodyMD5, ComputeMessageAttributesMD5)
//   - Stateless receipt handle codecs (PipeReceiptCodec, JSONReceiptCodec) and
//     AWS Query form parsers (ParseIndexedNames, ParseQueryMessageAttributes)
package snscore
