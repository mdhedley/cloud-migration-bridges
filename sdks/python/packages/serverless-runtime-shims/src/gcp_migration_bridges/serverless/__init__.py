"""Stage 2 Serverless Runtime Shims SDK for Cloud Run (AWS Lambda & Azure Functions)."""

from . import aws, azure
from .aws import (
    LambdaContext,
    adapt_lambda_dynamodb_handler,
    adapt_lambda_eventbridge_handler,
    adapt_lambda_http_v1,
    adapt_lambda_http_v2,
    adapt_lambda_s3_handler,
    adapt_lambda_sqs_handler,
    encode_s3_object_key,
)
from .azure import (
    BridgeFunctionContext,
    adapt_azure_cosmos,
    adapt_azure_eventgrid_webhook,
    adapt_azure_http,
)
from .client import HttpShimResponse, NativeInvocation, ServerlessShimClient

__all__ = [
    "BridgeFunctionContext",
    "HttpShimResponse",
    "LambdaContext",
    "NativeInvocation",
    "ServerlessShimClient",
    "adapt_lambda_dynamodb_handler",
    "adapt_lambda_eventbridge_handler",
    "adapt_lambda_http_v1",
    "adapt_lambda_http_v2",
    "adapt_lambda_s3_handler",
    "adapt_lambda_sqs_handler",
    "adapt_azure_cosmos",
    "adapt_azure_eventgrid_webhook",
    "adapt_azure_http",
    "aws",
    "azure",
    "encode_s3_object_key",
]
