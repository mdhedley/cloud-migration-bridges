"""Regression tests for AWS service-specific endpoint override env var names."""

from __future__ import annotations

import importlib.util
import json
import os
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parents[2]
FORBIDDEN_ENV_VARS = (
    "AWS_ENDPOINT_URL_EVENTS",
    "AWS_ENDPOINT_URL_DYNAMODBSTREAMS",
    "AWS_ENDPOINT_URL_STATES",
    "AWS_ENDPOINT_URL_COGNITO_IDP",
)

CANONICAL_BOTOCORE_SERVICES: dict[str, str] = {
    "AWS_ENDPOINT_URL_BEDROCK_RUNTIME": "bedrock-runtime",
    "AWS_ENDPOINT_URL_CLOUDWATCH": "cloudwatch",
    "AWS_ENDPOINT_URL_COGNITO_IDENTITY_PROVIDER": "cognito-idp",
    "AWS_ENDPOINT_URL_DYNAMODB": "dynamodb",
    "AWS_ENDPOINT_URL_DYNAMODB_STREAMS": "dynamodbstreams",
    "AWS_ENDPOINT_URL_EVENTBRIDGE": "events",
    "AWS_ENDPOINT_URL_KINESIS": "kinesis",
    "AWS_ENDPOINT_URL_KMS": "kms",
    "AWS_ENDPOINT_URL_S3": "s3",
    "AWS_ENDPOINT_URL_SECRETS_MANAGER": "secretsmanager",
    "AWS_ENDPOINT_URL_SFN": "stepfunctions",
    "AWS_ENDPOINT_URL_SNS": "sns",
    "AWS_ENDPOINT_URL_SQS": "sqs",
    "AWS_ENDPOINT_URL_SSM": "ssm",
    "AWS_ENDPOINT_URL_STS": "sts",
}


def _collect_manifest_aws_env_vars() -> set[str]:
    env_vars: set[str] = set()
    for path in sorted((REPO_ROOT / "manifests").glob("*.manifest.json")):
        data = json.loads(path.read_text(encoding="utf-8"))
        for entry in data.get("envOverrides", []):
            var = entry.get("variable", "")
            if var.startswith("AWS_ENDPOINT_URL_"):
                env_vars.add(var)
    return env_vars


class TestAwsEndpointEnvVars(unittest.TestCase):
    def test_no_forbidden_aws_endpoint_env_vars_in_repo(self) -> None:
        scan_globs: list[tuple[Path, str]] = [
            (REPO_ROOT / "manifests", "*.manifest.json"),
            (REPO_ROOT / "tools" / "bridge-compass" / "internal" / "manifests" / "embedded", "*.manifest.json"),
            (REPO_ROOT / "terraform" / "modules", "*.tf"),
            (REPO_ROOT / "conformance" / "e2e", "*.py"),
            (REPO_ROOT / "conformance" / "cohort", "*.py"),
        ]
        paths: list[Path] = []
        for root, pattern in scan_globs:
            paths.extend(sorted(root.rglob(pattern)))
        portal_json = REPO_ROOT / "docs" / "portal" / "data.json"
        if portal_json.exists():
            paths.append(portal_json)

        guard_files = {
            "conformance/e2e/suites/wave0_foundation.py",
            "conformance/e2e/suites/wave4_ga_tier2.py",
        }
        hits: list[str] = []
        for p in paths:
            rel = p.relative_to(REPO_ROOT).as_posix()
            if rel in guard_files:
                continue
            text = p.read_text(encoding="utf-8")
            for forbidden in FORBIDDEN_ENV_VARS:
                if forbidden in text:
                    hits.append(f"{rel}: {forbidden}")
        self.assertEqual(hits, [], f"Found forbidden AWS endpoint env vars: {hits}")

    def test_manifest_aws_endpoint_env_vars_resolve_in_botocore(self) -> None:
        manifest_vars = _collect_manifest_aws_env_vars()
        self.assertEqual(manifest_vars, set(CANONICAL_BOTOCORE_SERVICES.keys()))

        if importlib.util.find_spec("botocore") is None:
            self.skipTest("botocore is not installed in this Python environment")

        import botocore.session  # type: ignore[import-untyped]

        target_url = "http://127.0.0.1:19999"
        for env_var, service_name in sorted(CANONICAL_BOTOCORE_SERVICES.items()):
            with self.subTest(env_var=env_var, service=service_name):
                with patch.dict(os.environ, {env_var: target_url}, clear=False):
                    session = botocore.session.get_session()
                    client = session.create_client(
                        service_name,
                        region_name="us-east-1",
                        aws_access_key_id="test",
                        aws_secret_access_key="test",
                    )
                    self.assertEqual(client._endpoint.host, target_url)


if __name__ == "__main__":
    unittest.main()
