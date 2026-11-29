export class EventBridgeServiceException extends Error {
  readonly code: string;
  readonly statusCode: number;

  constructor(code: string, message: string, statusCode = 400, cause?: unknown) {
    super(`${code}: ${message}`, cause !== undefined ? { cause } : undefined);
    this.name = new.target.name;
    this.code = code;
    this.statusCode = statusCode;
  }
}

export class ValidationException extends EventBridgeServiceException {
  constructor(message: string) {
    super("ValidationException", message, 400);
  }
}

export class InvalidEventPatternException extends EventBridgeServiceException {
  constructor(message: string) {
    super("InvalidEventPatternException", message, 400);
  }
}

export class ResourceNotFoundException extends EventBridgeServiceException {
  constructor(message = "Event bus does not exist.") {
    super("ResourceNotFoundException", message, 400);
  }
}

export class AccessDeniedException extends EventBridgeServiceException {
  constructor(message = "Access denied.") {
    super("AccessDeniedException", message, 403);
  }
}

export class TransientServiceException extends EventBridgeServiceException {
  constructor(code: string, message: string, cause?: unknown) {
    super(code, message, 503, cause);
  }
}

export function isAlreadyExistsError(err: unknown): boolean {
  const code = (err as { code?: unknown })?.code;
  return code === 6 || code === "ALREADY_EXISTS";
}

export function mapPubSubError(err: unknown): Error {
  if (err instanceof EventBridgeServiceException) {
    return err;
  }
  const grpcErr = err as { code?: unknown; message?: string };
  const code = typeof grpcErr?.code === "number" ? grpcErr.code : -1;
  const msg = typeof grpcErr?.message === "string" ? grpcErr.message : String(err);

  if (code === 5) {
    return new ResourceNotFoundException(msg);
  }
  if (code === 7 || code === 16) {
    return new AccessDeniedException(msg);
  }
  if (code === 3 || code === 9) {
    return new ValidationException(msg);
  }
  if (code === 14 || code === 4 || code === 13 || code === 8 || code === 10) {
    return new TransientServiceException("ServiceUnavailable", msg, err);
  }
  if (err instanceof Error) {
    return err;
  }
  return new TransientServiceException("InternalError", msg, err);
}
