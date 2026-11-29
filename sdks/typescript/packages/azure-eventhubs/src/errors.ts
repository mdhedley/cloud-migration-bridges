export class EventHubBridgeError extends Error {
  readonly code: string;
  readonly statusCode: number;

  constructor(code: string, message: string, statusCode = 400, cause?: unknown) {
    super(`${code}: ${message}`, cause !== undefined ? { cause } : undefined);
    this.name = new.target.name;
    this.code = code;
    this.statusCode = statusCode;
  }
}

export class MessageSizeExceededError extends EventHubBridgeError {
  constructor(message = "Event batch exceeds maximum size.") {
    super("MessageSizeExceeded", message, 413);
  }
}

export class MessagingEntityNotFoundError extends EventHubBridgeError {
  constructor(message = "Event Hub or consumer group not found.") {
    super("MessagingEntityNotFound", message, 404);
  }
}

export class MessagingEntityAlreadyExistsError extends EventHubBridgeError {
  constructor(message = "Event Hub or subscription already exists.") {
    super("MessagingEntityAlreadyExists", message, 409);
  }
}

export class InvalidArgumentError extends EventHubBridgeError {
  constructor(message: string) {
    super("InvalidArgument", message, 400);
  }
}

export class UnauthorizedAccessError extends EventHubBridgeError {
  constructor(message = "Unauthorized access.") {
    super("UnauthorizedAccess", message, 403);
  }
}

export class ServiceBusyError extends EventHubBridgeError {
  constructor(message = "Rate exceeded or service busy.") {
    super("ServiceBusy", message, 429);
  }
}

export class ServiceCommunicationError extends EventHubBridgeError {
  constructor(code: string, message: string, cause?: unknown) {
    super(code, message, 503, cause);
  }
}

export function isAlreadyExistsError(err: unknown): boolean {
  return (err as { code?: unknown })?.code === 6;
}

export function mapPubSubError(err: unknown): EventHubBridgeError {
  if (err instanceof EventHubBridgeError) {
    return err;
  }
  const code = typeof (err as { code?: unknown })?.code === "number"
    ? (err as { code: number }).code
    : undefined;
  const msg = err instanceof Error ? err.message : String(err);
  switch (code) {
    case 5:
      return new MessagingEntityNotFoundError(msg);
    case 6:
      return new MessagingEntityAlreadyExistsError(msg);
    case 3:
    case 9:
      return new InvalidArgumentError(msg);
    case 7:
    case 16:
      return new UnauthorizedAccessError(msg);
    case 8:
      return new ServiceBusyError(msg);
    case 4:
    case 10:
    case 13:
    case 14:
      return new ServiceCommunicationError("ServiceUnavailable", msg, err);
    default:
      return new ServiceCommunicationError("ServiceCommunicationProblem", msg, err);
  }
}
