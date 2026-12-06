// Package awssqssns provides a pure-Go Stage 2 source-compatible AWS SQS and
// SNS wrapper around Cloud Pub/Sub (cloud.google.com/go/pubsub/v2) with direct
// Go import of bridges/pkg/querycore/snscore for Stage 1 filter and codec parity.
//
// It wraps *pubsub.Client via *core.BridgeClient[*pubsub.Client] and provides:
//   - SQSClient and NewSQSClient (supporting GetQueueURL, SendMessage,
//     SendMessageBatch, ReceiveMessage, DeleteMessage, ChangeMessageVisibility,
//     and PurgeQueue) and SNSClient and NewSNSClient (supporting Publish)
//     configured via ClientOptions and PubSubTransport
//   - HMAC-signed receipt handles (ReceiptCodec, NewReceiptCodec, ReceiptPayload,
//     ReceiptPrefix) and AWS MD5 digest helpers (MD5OfMessageBody,
//     MD5OfMessageAttributes, MessageAttributeValue, IsInternalSQSAttribute,
//     StripInternalAttributes)
//   - SNS FilterPolicy evaluation and Pub/Sub subscription filter compilation
//     (MatchesFilterPolicy, CompilePubSubFilter, CompilePubSubFilterWithScope)
//   - BridgeError and MapPubSubError with error sentinels (ErrInvalidParameterValue,
//     ErrBatchEntryIdsNotDistinct, ErrBatchRequestTooLong, ErrEmptyBatchRequest,
//     ErrTooManyEntriesInBatchRequest, ErrQueueDoesNotExist, ErrTopicNotFound,
//     ErrReceiptHandleIsInvalid, ErrPurgeQueueInProgress, ErrAccessDenied,
//     ErrTransientService), embedded Native() Stage 3 escape hatch, and
//     ForAuditActor / WithAuditActor propagation.
package awssqssns
