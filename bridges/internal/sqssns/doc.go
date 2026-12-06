// Package sqssns implements the AWS SQS (AWS JSON 1.0 and Query/XML) and AWS
// SNS (Query/XML) messaging bridge backed by Google Cloud Pub/Sub, Cloud
// Firestore, Cloud Tasks, or MemoryDriver.
//
// Key components:
//   - Standard and .fifo queues with 5-minute deduplication (FIFODedupStore)
//     and MessageGroupId ordering
//   - Visibility timeout leases (bridgecore/lease), DLQ redrive, delayed
//     delivery, and strict SQS MD5 digests excluding bridge audit attributes
//   - SNS topic fan-out with FilterPolicy evaluation and pushdown via
//     querycore/snscore
package sqssns
