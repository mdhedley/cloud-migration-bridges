export class EventGridBridgeError extends Error {
  readonly code: string;
  readonly statusCode: number;

  constructor(message: string, code = "InternalServerError", statusCode = 500) {
    super(message);
    this.name = new.target.name;
    this.code = code;
    this.statusCode = statusCode;
  }
}

export class ValidationException extends EventGridBridgeError {
  constructor(message: string, code = "BadRequest") {
    super(message, code, 400);
  }
}

export class PayloadTooLargeException extends EventGridBridgeError {
  constructor(message: string) {
    super(message, "PayloadTooLarge", 413);
  }
}

export class ResourceNotFoundException extends EventGridBridgeError {
  constructor(message: string) {
    super(message, "ResourceNotFound", 404);
  }
}

export class UnauthorizedException extends EventGridBridgeError {
  constructor(message: string) {
    super(message, "Unauthorized", 401);
  }
}

export class ForbiddenException extends EventGridBridgeError {
  constructor(message: string) {
    super(message, "Forbidden", 403);
  }
}

export class TokenLostException extends EventGridBridgeError {
  constructor(message = "Lock token has expired or is invalid.") {
    super(message, "TokenLost", 404);
  }
}

export class TransientServiceException extends EventGridBridgeError {
  constructor(message: string, code = "ServiceUnavailable", statusCode = 503) {
    super(message, code, statusCode);
  }
}

export function mapGcpError(err: unknown): EventGridBridgeError {
  if (err instanceof EventGridBridgeError) return err;
  const code = (err as { code?: number } | null)?.code;
  const msg = err instanceof Error ? err.message : String(err);
  switch (code) {
    case 3:
      return new ValidationException(msg);
    case 5:
      return new ResourceNotFoundException(msg);
    case 7:
      return new ForbiddenException(msg);
    case 16:
      return new UnauthorizedException(msg);
    case 8:
      return new TransientServiceException(msg, "TooManyRequests", 429);
    case 4:
    case 10:
    case 14:
      return new TransientServiceException(msg);
    default:
      return new EventGridBridgeError(msg);
  }
}
