// Package eventgrid implements the Azure Event Grid REST API bridge for Custom
// Topics, Event Domains, and Namespace Pull Delivery backed by Google Cloud
// Eventarc, Cloud Pub/Sub, or MemoryDriver.
//
// Key components:
//   - Namespace pull lifecycle (:publish, :receive, :acknowledge, :release,
//     :reject, :renewlock with EgV1. lock tokens)
//   - EventGridEvent and CloudEvents v1.0 validation, webhook handshake
//     validation (/_shim/webhook), and Service Bus cross-bridge fan-out
//   - Subscription filter compilation to Eventarc CEL (CompileToEventarcCEL)
//     and Cloud Pub/Sub filters (CompileToPubSubFilter)
package eventgrid
