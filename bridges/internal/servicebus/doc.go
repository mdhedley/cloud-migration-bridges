// Package servicebus implements the Azure Service Bus and Azure Queue Storage
// bridge over AMQP 1.0 (TCP), AMQP-over-WebSocket (/$servicebus/websocket via
// servicebus/amqp), Service Bus REST, $management RPC, and AtomPub admin,
// backed by Google Cloud Pub/Sub, Cloud Firestore, Cloud Tasks, or
// MemoryDriver.
//
// Key components:
//   - PeekLock, ReceiveAndDelete, Complete/Abandon/DeadLetter/Defer,
//     $DeadLetterQueue, sessions, and SQL-92 filter pushdown via
//     querycore/sbcore
//   - bridgecore/lease heartbeats, Firestore/memory tombstones, scheduled
//     delivery, and Azure Queue Storage XML REST
//   - Router, Service, ServiceBusBackend, NewAMQPAdapter, and AMQPTCPListener
package servicebus
