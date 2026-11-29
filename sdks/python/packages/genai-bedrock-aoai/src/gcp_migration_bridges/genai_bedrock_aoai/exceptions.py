"""Typed exceptions for Stage 2 AWS Bedrock Runtime & Azure OpenAI bridges."""

from __future__ import annotations

from typing import Any


class GenAiBridgeError(Exception):
    def __init__(
        self,
        code: str,
        message: str,
        *,
        status_code: int = 400,
        error_origin: str = "bridge-validation",
        retry_after: int | None = None,
    ) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.status_code = status_code
        self.error_origin = error_origin
        self.retry_after = retry_after


class ValidationException(GenAiBridgeError):
    def __init__(self, message: str = "Invalid request parameters") -> None:
        super().__init__(
            "ValidationException",
            message,
            status_code=400,
            error_origin="bridge-validation",
        )


class ThrottlingException(GenAiBridgeError):
    def __init__(
        self,
        message: str = "Rate limit exceeded by Vertex AI Dynamic Shared Quota",
        *,
        retry_after: int = 1,
    ) -> None:
        super().__init__(
            "ThrottlingException",
            message,
            status_code=429,
            error_origin="gcp-quota",
            retry_after=retry_after,
        )


class AccessDeniedException(GenAiBridgeError):
    def __init__(self, message: str = "Access denied") -> None:
        super().__init__(
            "AccessDeniedException",
            message,
            status_code=403,
            error_origin="bridge-auth",
        )


class ContentFilterError(GenAiBridgeError):
    """Azure OpenAI 400 ResponsibleAIPolicyViolation triggered by Model Armor."""

    def __init__(
        self,
        message: str = (
            "The response was filtered due to the prompt triggering Google Cloud "
            "Model Armor safety policy (ResponsibleAIPolicyViolation: jailbreak detected)."
        ),
        *,
        category: str = "jailbreak",
    ) -> None:
        super().__init__(
            "content_filter",
            message,
            status_code=400,
            error_origin="gcp-model-armor",
        )
        self.category = category
        self.innererror: dict[str, Any] = {
            "code": "ResponsibleAIPolicyViolation",
            "content_filter_result": {
                category: {"filtered": True, "detected": True},
            },
        }

    def to_aoai_error_payload(self) -> dict[str, Any]:
        return {
            "error": {
                "message": self.message,
                "type": "invalid_request_error",
                "param": "prompt",
                "code": "content_filter",
                "status": 400,
                "innererror": self.innererror,
            }
        }


class RateLimitError(GenAiBridgeError):
    """Azure OpenAI 429 rate-limit error mapped from Vertex 429."""

    def __init__(
        self,
        message: str = "Requests to the Vertex AI backend exceeded quota.",
        *,
        retry_after: int = 1,
    ) -> None:
        super().__init__(
            "rate_limit_exceeded",
            message,
            status_code=429,
            error_origin="gcp-quota",
            retry_after=retry_after,
        )
