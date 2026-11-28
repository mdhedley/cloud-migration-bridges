export class ServiceBusBridgeError extends Error {
  readonly code: string;
  readonly statusCode: number;

  constructor(code: string, message: string, statusCode = 400, cause?: unknown) {
    super(`${code}: ${message}`, cause !== undefined ? { cause } : undefined);
    this.name = new.target.name;
    this.code = code;
    this.statusCode = statusCode;
  }
}

export class MessagingEntityNotFoundError extends ServiceBusBridgeError {
  constructor(message = "Messaging entity not found.", cause?: unknown) {
    super("MessagingEntityNotFound", message, 404, cause);
  }
}

export class MessagingEntityAlreadyExistsError extends ServiceBusBridgeError {
  constructor(message = "Messaging entity already exists.", cause?: unknown) {
    super("MessagingEntityAlreadyExists", message, 409, cause);
  }
}

export class MessageLockLostError extends ServiceBusBridgeError {
  constructor(message = "The lock supplied is invalid or expired.", cause?: unknown) {
    super("MessageLockLost", message, 410, cause);
  }
}

export class MessageSizeExceededError extends ServiceBusBridgeError {
  constructor(message = "Message or batch size exceeded.", cause?: unknown) {
    super("MessageSizeExceeded", message, 413, cause);
  }
}

export class SessionCannotBeLockedError extends ServiceBusBridgeError {
  constructor(message = "Session cannot be locked.", cause?: unknown) {
    super("SessionCannotBeLocked", message, 409, cause);
  }
}

export class PopReceiptMismatchError extends ServiceBusBridgeError {
  constructor(message = "The specified pop receipt did not match.", cause?: unknown) {
    super("PopReceiptMismatch", message, 400, cause);
  }
}

export class UnauthorizedAccessError extends ServiceBusBridgeError {
  constructor(message = "Unauthorized access.", cause?: unknown) {
    super("UnauthorizedAccess", message, 403, cause);
  }
}

export class ServiceBusyError extends ServiceBusBridgeError {
  constructor(message = "Service busy.", cause?: unknown) {
    super("ServiceBusy", message, 503, cause);
  }
}

export class ServiceTimeoutError extends ServiceBusBridgeError {
  constructor(message = "Service operation timed out.", cause?: unknown) {
    super("ServiceTimeout", message, 504, cause);
  }
}

export class InvalidArgumentError extends ServiceBusBridgeError {
  constructor(message = "Invalid argument.", cause?: unknown) {
    super("InvalidArgument", message, 400, cause);
  }
}

function grpcCode(err: unknown): number {
  const rec = err as { code?: unknown };
  if (typeof rec?.code === "number") {
    return rec.code;
  }
  return -1;
}

export function isAlreadyExistsError(err: unknown): boolean {
  if (err instanceof MessagingEntityAlreadyExistsError) {
    return true;
  }
  const code = grpcCode(err);
  if (code === 6) {
    return true;
  }
  const msg = String((err as { message?: unknown })?.message ?? err).toLowerCase();
  return msg.includes("alreadyexists") || msg.includes("already exists");
}

export function mapPubSubError(err: unknown): unknown {
  if (err instanceof ServiceBusBridgeError) {
    return err;
  }
  const code = grpcCode(err);
  const msg = String((err as { message?: unknown })?.message ?? err);
  if (code === 5) return new MessagingEntityNotFoundError(msg, err);
  if (code === 6) return new MessagingEntityAlreadyExistsError(msg, err);
  if (code === 7 || code === 16) return new UnauthorizedAccessError(msg, err);
  if (code === 3) return new InvalidArgumentError(msg, err);
  if (code === 4) return new ServiceTimeoutError(msg, err);
  if (code === 8 || code === 14) return new ServiceBusyError(msg, err);
  if (code === 9) return new MessageLockLostError(msg, err);
  return err;
}
