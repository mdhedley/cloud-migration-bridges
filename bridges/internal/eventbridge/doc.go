// Package eventbridge implements the AWS EventBridge JSON 1.1 and Smithy
// rpc-v2-cbor API bridge targeting Google Cloud Eventarc, Cloud Pub/Sub, and
// SQS cross-bridge targets.
//
// Key components:
//   - Event bus, rule, and target APIs (PutEvents, PutPartnerEvents,
//     TestEventPattern, DescribeEventBus, ListEventBuses, CreateEventBus,
//     DeleteEventBus)
//   - EventBridge pattern compilation and CEL translation (EventPatternToCEL,
//     CompiledPattern, ParseAndValidatePattern)
//   - CloudEvents 1.0 envelope translation (BuildCloudEvent) with X-Ray and
//     W3C traceparent propagation
package eventbridge
