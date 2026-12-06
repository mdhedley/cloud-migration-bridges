// Package azservicebus provides a pure-Go Stage 2 source-compatible Azure
// Service Bus and Azure Storage Queues wrapper around Cloud Pub/Sub
// (cloud.google.com/go/pubsub/v2) with direct Go import of
// bridges/pkg/querycore/sbcore for Stage 1 wire and deadline parity.
//
// It wraps *pubsub.Client via *core.BridgeClient[*pubsub.Client] and provides:
//   - Client and NewClient (EnsureQueue, NewSender, NewReceiverForQueue,
//     NewReceiverForSubscription), Sender (SendMessages), and Receiver
//     (ReceiveMessages, CompleteMessage, AbandonMessage, DeadLetterMessage,
//     RenewMessageLock) with session ordering and lock-token tracking
//   - QueueClient and NewQueueClient for Azure Storage Queues (Create,
//     SendMessage, ReceiveMessages, UpdateMessage, DeleteMessage) with
//     QueueMessage pop-receipt tracking and ClientOptions / PubSubTransport
//   - Mixed-endian Microsoft .NET Guid wire conversion (UUIDToDotNetGuidBytes,
//     DotNetGuidBytesToUUID) and Pub/Sub ack deadline clamping (ClampAckDeadline,
//     MaxPubSubAckDeadlineSeconds, DefaultLockDurationSeconds,
//     MaxSBMessageBytes, MaxQueueMessageBytes)
//   - BridgeError, MapPubSubError, and IsAlreadyExists with error sentinels
//     (ErrNotFound, ErrAlreadyExists, ErrMessageLockLost,
//     ErrMessageSizeExceeded, ErrUnauthorizedAccess, ErrServiceBusy,
//     ErrServiceTimeout, ErrPopReceiptMismatch, ErrInvalidArgument), embedded
//     Native() Stage 3 escape hatch, and ForAuditActor / WithAuditActor propagation.
package azservicebus
