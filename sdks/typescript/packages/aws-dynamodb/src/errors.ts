import type { AttributeValueMap } from "./codec.js";

export interface CancellationReason {
  readonly Code: string;
  readonly Message?: string;
  readonly Item?: AttributeValueMap;
}

export class DynamoDBBridgeError extends Error {
  readonly code: string;
  readonly httpStatus: number;
  readonly $metadata: { readonly httpStatusCode: number };
  readonly Item?: AttributeValueMap;
  readonly CancellationReasons?: readonly CancellationReason[];

  constructor(
    code: string,
    message: string,
    options: {
      readonly httpStatus?: number;
      readonly item?: AttributeValueMap;
      readonly cancellationReasons?: readonly CancellationReason[];
    } = {},
  ) {
    super(`${code}: ${message}`);
    this.name = code;
    this.code = code;
    this.httpStatus = options.httpStatus ?? 400;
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
  constructor(message: string) {
    super("ValidationException", message, { httpStatus: 400 });
  }
}

export class ConditionalCheckFailedException extends DynamoDBBridgeError {
  constructor(message = "The conditional request failed", item?: AttributeValueMap) {
    super("ConditionalCheckFailedException", message, { httpStatus: 400, item });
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
