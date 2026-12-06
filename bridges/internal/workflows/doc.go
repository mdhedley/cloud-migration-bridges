// Package workflows implements the AWS Step Functions (AWSStepFunctions and
// AmazonStatesService JSON 1.0) and Azure Logic Apps / Durable Functions HTTP
// orchestration bridge backed by Google Cloud Workflows or MemoryBackend.
//
// Key components:
//   - Execution lifecycle, state machine CRUD, and task callbacks
//     (StartExecution, StartSyncExecution, DescribeExecution,
//     GetExecutionHistory, SendTaskSuccess, SendTaskFailure,
//     SendTaskHeartbeat)
//   - ASL-to-Cloud-Workflows compilation via workflows/asl, idempotency hash
//     verification (ExecutionStore), and HMAC task token sealing
//     (TaskTokenCodec)
package workflows
