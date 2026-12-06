// Package kinesis implements the AWS Kinesis Data Streams bridge (AWS JSON
// 1.1, AWS CBOR 1.1, and HTTP/2 binary EventStream SubscribeToShard) plus
// CloudWatch PutMetricData, backed by Google Cloud Pub/Sub or MemoryBackend.
//
// Key components:
//   - Virtual shard rings (ShardRing), HMAC-sealed shard iterators
//     (SealIterator, UnsealIterator), and Enhanced Fan-Out registration
//   - KPL protobuf record deaggregation (IsKPLAggregated, DeaggregateKPL)
//   - StreamBackend drivers (PubSubBackend, MemoryBackend), Handler, and
//     Prometheus metrics (KinesisMetrics)
package kinesis
