// Package lease provides a memory-efficient, min-heap background heartbeat
// lease manager for extending Cloud Pub/Sub message acknowledgement deadlines
// beyond the 600-second single-RPC ceiling (up to 12 hours / 43,200 seconds
// for AWS SQS VisibilityTimeout and Azure Service Bus / Event Grid locks).
//
// Architecture highlights:
//   - Single min-heap scheduler goroutine (container/heap) avoiding one
//     goroutine per leased message (~320 B/lease footprint).
//   - Bounded renewal concurrency semaphore preventing backend fanout spikes.
//   - Multi-replica coordination via TombstoneStore so ACK/NACK/Delete on
//     Replica B halts Replica A's background heartbeat loop.
//   - Strict 1:1 Prometheus gauge accounting via ActiveLeaseMetrics
//     (structurally satisfied by *telemetry.Metrics without import cycles).
package lease
