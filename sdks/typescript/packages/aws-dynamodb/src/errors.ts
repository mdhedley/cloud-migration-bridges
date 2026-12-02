import type { AttributeValueMap } from "./codec.js";

export interface CancellationReason {
  readonly Code: string;
  readonly Message?: string;
  readonly Item?: AttributeValueMap;
}

export class DynamoDBBridgeError extends Error {
  readonly code: string;
  readonly httpStatus: number;
  readonly errorOrigin: string;
  readonly $metadata: { readonly httpStatusCode: number };
  readonly Item?: AttributeValueMap;
  readonly CancellationReasons?: readonly CancellationReason[];

  constructor(
    code: string,
    message: string,
    options: {
      readonly httpStatus?: number;
      readonly errorOrigin?: string;
      readonly item?: AttributeValueMap;
      readonly cancellationReasons?: readonly CancellationReason[];
    } = {},
  ) {
    super(`${code}: ${message}`);
    this.name = code;
    this.code = code;
    this.httpStatus = options.httpStatus ?? 400;
    this.errorOrigin = options.errorOrigin ?? "";
    this.$metadata = { httpStatusCode: this.httpStatus };
    if (options.item) {
      this.Item = options.item;
    }
    if (options.cancellationReasons) {
      this.CancellationReasons = options.cancellationReasons;
    }
  }
}

export class ValidationException extends DynamoDBBridgeError {
  constructor(message: string, errorOrigin = "") {
    super("ValidationException", message, { httpStatus: 400, errorOrigin });
  }
}

export class ConditionalCheckFailedException extends DynamoDBBridgeError {
  constructor(message = "The conditional request failed", item?: AttributeValueMap, errorOrigin = "") {
    super("ConditionalCheckFailedException", message, { httpStatus: 400, item, errorOrigin });
  }
}

export class TransactionCanceledException extends DynamoDBBridgeError {
  constructor(
    message = "Transaction cancelled",
    cancellationReasons: readonly CancellationReason[] = [],
  ) {
    super("TransactionCanceledException", message, { httpStatus: 400, cancellationReasons });
  }
}

export class IdempotentParameterMismatchException extends DynamoDBBridgeError {
  constructor(message = "ClientRequestToken reused with different parameters") {
    super("IdempotentParameterMismatchException", message, { httpStatus: 400 });
  }
}
