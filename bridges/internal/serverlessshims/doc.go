// Package serverlessshims implements the Cloud Run sidecar and runtime shim
// translating inbound HTTP, Cloud Pub/Sub push, Eventarc/CloudEvents, API
// Gateway, ALB, S3/DynamoDB/SQS, and Azure Functions triggers onto the AWS
// Lambda Runtime Interface, Extensions API, and Telemetry API.
//
// Key components:
//   - Inbound trigger translation (Dispatcher, Handler, HTTPFormat,
//     PubSubTarget, SourceRuntime)
//   - Lambda Runtime/Extensions/Telemetry HTTP server (RuntimeServer)
//   - Child process supervision and argument parsing (ChildSupervisor,
//     ParseEntrypointArgs)
package serverlessshims
