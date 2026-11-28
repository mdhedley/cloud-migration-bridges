export class CosmosBridgeError extends Error {
  readonly statusCode: number;
  readonly code: string;
  readonly subStatus: number;

  constructor(statusCode: number, code: string, message: string, subStatus = 0) {
    super(message);
    this.name = "CosmosBridgeError";
    this.statusCode = statusCode;
    this.code = code;
    this.subStatus = subStatus;
  }
}

export class CosmosResourceNotFoundError extends CosmosBridgeError {
  constructor(message = "Entity not found", subStatus = 0) {
    super(404, "NotFound", message, subStatus);
    this.name = "CosmosResourceNotFoundError";
  }
}

export class CosmosConflictError extends CosmosBridgeError {
  constructor(message = "Entity with the specified id already exists") {
    super(409, "Conflict", message, 0);
    this.name = "CosmosConflictError";
  }
}

export class CosmosPreconditionFailedError extends CosmosBridgeError {
  constructor(message = "Precondition failed") {
    super(412, "PreconditionFailed", message, 0);
    this.name = "CosmosPreconditionFailedError";
  }
}

export class CosmosBadRequestError extends CosmosBridgeError {
  constructor(message = "Bad request") {
    super(400, "BadRequest", message, 0);
    this.name = "CosmosBadRequestError";
  }
}

export class CosmosPayloadTooLargeError extends CosmosBridgeError {
  constructor(message = "Request size exceeds limit") {
    super(413, "RequestEntityTooLarge", message, 0);
    this.name = "CosmosPayloadTooLargeError";
  }
}

export interface BatchResultEntry {
  readonly statusCode: number;
  readonly eTag?: string;
  readonly resource?: Record<string, unknown>;
}

export class CosmosBatchError extends CosmosBridgeError {
  readonly results: readonly BatchResultEntry[];

  constructor(message: string, results: readonly BatchResultEntry[], failedStatus = 412) {
    super(failedStatus, "TransactionalBatchFailed", message, 0);
    this.name = "CosmosBatchError";
    this.results = results;
  }
}

export class TableBridgeError extends Error {
  readonly statusCode: number;
  readonly code: string;

  constructor(statusCode: number, code: string, message: string) {
    super(message);
    this.name = "TableBridgeError";
    this.statusCode = statusCode;
    this.code = code;
  }
}
