export class KinesisBridgeError extends Error {
  readonly code: string;
  readonly statusCode: number;

  constructor(code: string, message: string, statusCode = 400, cause?: unknown) {
    super(`${code}: ${message}`, cause !== undefined ? { cause } : undefined);
    this.name = new.target.name;
    this.code = code;
    this.statusCode = statusCode;
  }
}

export class ValidationException extends KinesisBridgeError {
  constructor(message: string) {
    super("ValidationException", message, 400);
  }
}

export class InvalidArgumentException extends KinesisBridgeError {
  constructor(message: string) {
    super("InvalidArgumentException", message, 400);
  }
}

export class ResourceNotFoundException extends KinesisBridgeError {
  constructor(message = "Stream or consumer was not found.") {
    super("ResourceNotFoundException", message, 400);
  }
}

export class ResourceInUseException extends KinesisBridgeError {
  constructor(message = "Resource is already in use.") {
    super("ResourceInUseException", message, 400);
  }
}

export class ExpiredIteratorException extends KinesisBridgeError {
  constructor(message = "ShardIterator has expired.") {
    super("ExpiredIteratorException", message, 400);
  }
}

export class ProvisionedThroughputExceededException extends KinesisBridgeError {
  constructor(message = "Rate exceeded for shard or ordering key.") {
    super("ProvisionedThroughputExceededException", message, 400);
  }
}

export class AccessDeniedException extends KinesisBridgeError {
  constructor(message = "Access denied.") {
    super("AccessDeniedException", message, 400);
  }
}

export class TransientServiceException extends KinesisBridgeError {
  constructor(code: string, message: string, cause?: unknown) {
    super(code, message, 503, cause);
  }
}

export function mapPubSubError(err: unknown): KinesisBridgeError {
  if (err instanceof KinesisBridgeError) {
    return err;
  }
  const code = typeof (err as { code?: unknown })?.code === "number"
    ? (err as { code: number }).code
    : undefined;
  const msg = err instanceof Error ? err.message : String(err);
  switch (code) {
    case 5:
      return new ResourceNotFoundException(msg);
    case 6:
      return new ResourceInUseException(msg);
    case 3:
    case 9:
      return new InvalidArgumentException(msg);
    case 7:
    case 16:
      return new AccessDeniedException(msg);
    case 8:
      return new ProvisionedThroughputExceededException(msg);
    case 4:
    case 10:
    case 13:
    case 14:
      return new TransientServiceException("ServiceUnavailable", msg, err);
    default:
      return new TransientServiceException("InternalFailure", msg, err);
  }
}
