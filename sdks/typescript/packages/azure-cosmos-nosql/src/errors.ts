import { BridgeKernelError } from "@cloud-migration-bridges/core";

export class CosmosBridgeError extends Error {
  readonly statusCode: number;
  readonly code: string;
  readonly subStatus: number;
  readonly errorOrigin: string;

  constructor(
    statusCode: number,
    code: string,
    message: string,
    subStatus = 0,
    errorOrigin = "",
  ) {
    super(message);
    this.name = "CosmosBridgeError";
    this.statusCode = statusCode;
    this.code = code;
    this.subStatus = subStatus;
    this.errorOrigin = errorOrigin;
  }
}

export class CosmosResourceNotFoundError extends CosmosBridgeError {
  constructor(message = "Entity not found", subStatus = 0, errorOrigin = "") {
    super(404, "NotFound", message, subStatus, errorOrigin);
    this.name = "CosmosResourceNotFoundError";
  }
}

export class CosmosConflictError extends CosmosBridgeError {
  constructor(message = "Entity with the specified id already exists", subStatus = 0, errorOrigin = "") {
    super(409, "Conflict", message, subStatus, errorOrigin);
    this.name = "CosmosConflictError";
  }
}

export class CosmosPreconditionFailedError extends CosmosBridgeError {
  constructor(message = "Precondition failed", subStatus = 0, errorOrigin = "") {
    super(412, "PreconditionFailed", message, subStatus, errorOrigin);
    this.name = "CosmosPreconditionFailedError";
  }
}

export class CosmosBadRequestError extends CosmosBridgeError {
  constructor(message = "Bad request", subStatus = 0, errorOrigin = "") {
    super(400, "BadRequest", message, subStatus, errorOrigin);
    this.name = "CosmosBadRequestError";
  }
}

export class CosmosPayloadTooLargeError extends CosmosBridgeError {
  constructor(message = "Request size exceeds limit", subStatus = 0, errorOrigin = "") {
    super(413, "RequestEntityTooLarge", message, subStatus, errorOrigin);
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
  readonly errorOrigin: string;

  constructor(statusCode: number, code: string, message: string, errorOrigin = "") {
    super(message);
    this.name = "TableBridgeError";
    this.statusCode = statusCode;
    this.code = code;
    this.errorOrigin = errorOrigin;
  }
}

export function mapKernelErrorToCosmos(err: unknown): unknown {
  if (!(err instanceof BridgeKernelError)) {
    return err;
  }
  switch (err.httpStatus) {
    case 404:
      return new CosmosResourceNotFoundError(err.message, err.subStatus, err.errorOrigin);
    case 409:
      return new CosmosConflictError(err.message, err.subStatus, err.errorOrigin);
    case 412:
      return new CosmosPreconditionFailedError(err.message, err.subStatus, err.errorOrigin);
    case 413:
      return new CosmosPayloadTooLargeError(err.message, err.subStatus, err.errorOrigin);
    default:
      return new CosmosBadRequestError(err.message, err.subStatus, err.errorOrigin);
  }
}

export function mapKernelErrorToTable(err: unknown): unknown {
  if (!(err instanceof BridgeKernelError)) {
    return err;
  }
  return new TableBridgeError(err.httpStatus, err.code, err.message, err.errorOrigin);
}
