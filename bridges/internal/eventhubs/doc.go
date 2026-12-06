// Package eventhubs implements the Azure Event Hubs ingestion, consumption,
// and management bridge over AMQP 1.0 (TCP), AMQP-over-WebSocket
// (/$servicebus/websocket via eventhubs/amqp), and HTTP REST, backed by Google
// Cloud Pub/Sub (PubSubDriver) or MemoryDriver.
//
// Key components:
//   - HTTP REST publish and hub/consumer-group admin endpoints (Router, Service)
//   - AMQP 1.0 adapter and TCP listener (NewAMQPAdapter, AMQPTCPListener)
//   - Partition selector parsing (Selector, ParseSelector), exclusive receiver
//     epoch fencing (EpochRegistry), and Prometheus metrics
package eventhubs
