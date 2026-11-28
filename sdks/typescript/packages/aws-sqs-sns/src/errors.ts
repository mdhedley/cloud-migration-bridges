export class SqsSnsBridgeError extends Error {
  readonly code: string;
  readonly statusCode: number;

  constructor(code: string, message: string, statusCode = 400, cause?: unknown) {
    super(`${code}: ${message}`, cause !== undefined ? { cause } : undefined);
    this.name = new.target.name;
    this.code = code;
    this.statusCode = statusCode;
  }
}

export class InvalidParameterValueException extends SqsSnsBridgeError {
  constructor(message: string) {
    super("InvalidParameterValue", message, 400);
  }
}

export class BatchEntryIdsNotDistinctException extends SqsSnsBridgeError {
  constructor(message = "Batch entry Ids must be distinct.") {
    super("BatchEntryIdsNotDistinct", message, 400);
  }
}

export class BatchRequestTooLongException extends SqsSnsBridgeError {
  constructor(message = "Batch request exceeds 262144 bytes.") {
    super("BatchRequestTooLong", message, 400);
  }
}

export class EmptyBatchRequestException extends SqsSnsBridgeError {
  constructor(message = "Batch request must contain at least one entry.") {
    super("EmptyBatchRequest", message, 400);
  }
}

export class TooManyEntriesInBatchRequestException extends SqsSnsBridgeError {
  constructor(message = "Batch request must not exceed 10 entries.") {
    super("TooManyEntriesInBatchRequest", message, 400);
  }
}

export class QueueDoesNotExistException extends SqsSnsBridgeError {
  constructor(message = "The specified queue does not exist.") {
    super("AWS.SimpleQueueService.NonExistentQueue", message, 400);
  }
}

export class TopicNotFoundException extends SqsSnsBridgeError {
  constructor(message = "Topic does not exist.") {
    super("NotFound", message, 404);
  }
}

export class ReceiptHandleIsInvalidException extends SqsSnsBridgeError {
  constructor(message = "The input receipt handle is invalid.") {
    super("ReceiptHandleIsInvalid", message, 400);
  }
}

export class PurgeQueueInProgressException extends SqsSnsBridgeError {
  constructor(message = "Only one PurgeQueue operation is allowed every 60 seconds.") {
    super("AWS.SimpleQueueService.PurgeQueueInProgress", message, 403);
  }
}

export class AccessDeniedException extends SqsSnsBridgeError {
  constructor(message = "Access denied.") {
    super("AccessDenied", message, 403);
  }
}

export class TransientServiceException extends SqsSnsBridgeError {
  constructor(code: string, message: string, cause?: unknown) {
    super(code, message, 503, cause);
  }
}

export function mapPubSubError(err: unknown, isSns = false): Error {
  if (err instanceof SqsSnsBridgeError) {
    return err;
  }
  const grpcErr = err as { code?: unknown; message?: string };
  const code = typeof grpcErr?.code === "number" ? grpcErr.code : -1;
  const msg = typeof grpcErr?.message === "string" ? grpcErr.message : String(err);

  if (code === 5) {
    return isSns ? new TopicNotFoundException(msg) : new QueueDoesNotExistException(msg);
  }
  if (code === 7 || code === 16) {
    return new AccessDeniedException(msg);
  }
  if (code === 3 || code === 9) {
    return new InvalidParameterValueException(msg);
  }
  if (code === 14 || code === 4 || code === 13 || code === 8 || code === 10) {
    return new TransientServiceException("ServiceUnavailable", msg, err);
  }
  if (err instanceof Error) {
    return err;
  }
  return new TransientServiceException("InternalError", msg, err);
}
