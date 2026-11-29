export class GenAiBridgeError extends Error {
  readonly code: string;
  readonly statusCode: number;
  readonly errorOrigin: string;
  readonly retryAfter?: number;

  constructor(
    code: string,
    message: string,
    options: { statusCode?: number; errorOrigin?: string; retryAfter?: number } = {},
  ) {
    super(`${code}: ${message}`);
    this.name = "GenAiBridgeError";
    this.code = code;
    this.statusCode = options.statusCode ?? 400;
    this.errorOrigin = options.errorOrigin ?? "bridge-validation";
    this.retryAfter = options.retryAfter;
  }
}

export class ValidationException extends GenAiBridgeError {
  constructor(message = "Invalid request parameters") {
    super("ValidationException", message, {
      statusCode: 400,
      errorOrigin: "bridge-validation",
    });
    this.name = "ValidationException";
  }
}

export class ThrottlingException extends GenAiBridgeError {
  constructor(message = "Rate limit exceeded by Vertex AI Dynamic Shared Quota", retryAfter = 1) {
    super("ThrottlingException", message, {
      statusCode: 429,
      errorOrigin: "gcp-quota",
      retryAfter,
    });
    this.name = "ThrottlingException";
  }
}

export class ContentFilterError extends GenAiBridgeError {
  readonly category: string;
  readonly innererror: {
    code: string;
    content_filter_result: Record<string, { filtered: boolean; detected: boolean }>;
  };

  constructor(
    message = "The response was filtered due to the prompt triggering Google Cloud Model Armor safety policy (ResponsibleAIPolicyViolation: jailbreak detected).",
    category = "jailbreak",
  ) {
    super("content_filter", message, {
      statusCode: 400,
      errorOrigin: "gcp-model-armor",
    });
    this.name = "ContentFilterError";
    this.category = category;
    this.innererror = {
      code: "ResponsibleAIPolicyViolation",
      content_filter_result: {
        [category]: { filtered: true, detected: true },
      },
    };
  }

  toAoaiErrorPayload(): Record<string, unknown> {
    return {
      error: {
        message: this.message,
        type: "invalid_request_error",
        param: "prompt",
        code: "content_filter",
        status: 400,
        innererror: this.innererror,
      },
    };
  }
}

export class RateLimitError extends GenAiBridgeError {
  constructor(message = "Requests to the Vertex AI backend exceeded quota.", retryAfter = 1) {
    super("rate_limit_exceeded", message, {
      statusCode: 429,
      errorOrigin: "gcp-quota",
      retryAfter,
    });
    this.name = "RateLimitError";
  }
}
