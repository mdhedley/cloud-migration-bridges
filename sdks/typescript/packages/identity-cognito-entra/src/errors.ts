export class IdentityBridgeError extends Error {
  readonly code: string;
  readonly statusCode: number;
  readonly errorOrigin: string;

  constructor(
    code: string,
    message: string,
    options: { statusCode?: number; errorOrigin?: string } = {},
  ) {
    super(`${code}: ${message}`);
    this.name = new.target.name;
    this.code = code;
    this.statusCode = options.statusCode ?? 400;
    this.errorOrigin = options.errorOrigin ?? "bridge-identity";
  }
}

export class NotAuthorizedException extends IdentityBridgeError {
  constructor(message = "Not authorized") {
    super("NotAuthorizedException", message, { statusCode: 400, errorOrigin: "gcp-identityplatform" });
  }
}

export class UserNotFoundException extends IdentityBridgeError {
  constructor(message = "User does not exist.") {
    super("UserNotFoundException", message, { statusCode: 400, errorOrigin: "gcp-identityplatform" });
  }
}

export class UsernameExistsException extends IdentityBridgeError {
  constructor(message = "An account with the given email already exists.") {
    super("UsernameExistsException", message, { statusCode: 400, errorOrigin: "gcp-identityplatform" });
  }
}

export class UserNotConfirmedException extends IdentityBridgeError {
  constructor(message = "User is not confirmed.") {
    super("UserNotConfirmedException", message, { statusCode: 400, errorOrigin: "gcp-identityplatform" });
  }
}

export class InvalidParameterException extends IdentityBridgeError {
  constructor(message = "Invalid parameter") {
    super("InvalidParameterException", message, { statusCode: 400, errorOrigin: "bridge-validation" });
  }
}

export class CodeMismatchException extends IdentityBridgeError {
  constructor(message = "Invalid verification code provided.") {
    super("CodeMismatchException", message, { statusCode: 400, errorOrigin: "gcp-identityplatform" });
  }
}

export class ExpiredCodeException extends IdentityBridgeError {
  constructor(message = "Verification code expired.") {
    super("ExpiredCodeException", message, { statusCode: 400, errorOrigin: "gcp-identityplatform" });
  }
}

export class ResourceNotFoundException extends IdentityBridgeError {
  constructor(message = "Resource not found.") {
    super("ResourceNotFoundException", message, { statusCode: 400, errorOrigin: "gcp-identityplatform" });
  }
}

export class AccessDeniedException extends IdentityBridgeError {
  constructor(
    message = "Control-plane DDL is disabled when AUTO_PROVISION_DEV=false; provision via //terraform/modules/identity-cognito-entra",
    errorOrigin = "bridge-cpguard",
  ) {
    super("AccessDeniedException", message, { statusCode: 400, errorOrigin });
  }
}

export class UnauthorizedException extends IdentityBridgeError {
  constructor(message = "Invalid Bearer token") {
    super("UnauthorizedException", message, { statusCode: 401, errorOrigin: "bridge-oauth2" });
  }
}

export class ValidationException extends IdentityBridgeError {
  constructor(message: string) {
    super("ValidationException", message, { statusCode: 400, errorOrigin: "bridge-validation" });
  }
}
