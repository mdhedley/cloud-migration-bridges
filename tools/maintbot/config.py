"""Configuration, canonical constants, protected paths, and subprocess isolation."""

from __future__ import annotations

import os
import shutil
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

DEFAULT_REPO_SLUG = "mdhedley/cloud-migration-bridges"
DEFAULT_REPO_URL = "git@github.com:mdhedley/cloud-migration-bridges.git"
DEFAULT_BASE_BRANCH = "staging"
DEFAULT_GIT_AUTHOR_NAME = "mdhedley"
DEFAULT_GIT_AUTHOR_EMAIL = "4700683+mdhedley@users.noreply.github.com"

DEFAULT_MODEL_SANITIZER = "gemini-4-hydrogen-low"
DEFAULT_MODEL_FLASH = "gemini-4-hydrogen-medium"
DEFAULT_MODEL_PRO = "gemini-4-neon-high"

DEFAULT_SANITIZER_TIMEOUT_SEC = 120
DEFAULT_FIX_TIMEOUT_SEC = 1800
NATIVE_6WAY_FIX_TIMEOUT_SEC = 2400
DEFAULT_TEST_TIMEOUT_SEC = 900

SCHEMA_PATH = Path(__file__).resolve().parent / "sanitized_ticket.schema.json"

CANONICAL_BRIDGE_SLUGS: tuple[str, ...] = (
    "aws-dynamodb",
    "azure-cosmos-nosql",
    "aws-sqs-sns",
    "azure-servicebus-queues",
    "aws-eventbridge",
    "azure-eventgrid",
    "aws-kinesis",
    "azure-eventhubs",
    "azure-blob-storage",
    "aws-s3-advanced",
    "secrets-config-kms",
    "serverless-runtime-shims",
    "genai-bedrock-aoai",
    "workflows-stepfunctions",
    "identity-cognito-entra",
)

SPECIAL_AREA_SLUGS: tuple[str, ...] = (
    "bridgecore",
    "bridge-compass",
    "terraform",
    "unknown",
)

ALLOWED_BRIDGE_SLUGS: frozenset[str] = frozenset(CANONICAL_BRIDGE_SLUGS) | frozenset(
    SPECIAL_AREA_SLUGS
)

SLUG_TO_GO_PKG: dict[str, tuple[str, str]] = {
    "aws-dynamodb": ("bridges/cmd/aws-dynamodb", "bridges/internal/ddb"),
    "azure-cosmos-nosql": ("bridges/cmd/azure-cosmos-nosql", "bridges/internal/cosmos"),
    "aws-sqs-sns": ("bridges/cmd/aws-sqs-sns", "bridges/internal/sqssns"),
    "azure-servicebus-queues": ("bridges/cmd/azure-servicebus-queues", "bridges/internal/servicebus"),
    "aws-eventbridge": ("bridges/cmd/aws-eventbridge", "bridges/internal/eventbridge"),
    "azure-eventgrid": ("bridges/cmd/azure-eventgrid", "bridges/internal/eventgrid"),
    "aws-kinesis": ("bridges/cmd/aws-kinesis", "bridges/internal/kinesis"),
    "azure-eventhubs": ("bridges/cmd/azure-eventhubs", "bridges/internal/eventhubs"),
    "azure-blob-storage": ("bridges/cmd/azure-blob-storage", "bridges/internal/azblob"),
    "aws-s3-advanced": ("bridges/cmd/aws-s3-advanced", "bridges/internal/s3adv"),
    "secrets-config-kms": ("bridges/cmd/secrets-config-kms", "bridges/internal/secretskms"),
    "serverless-runtime-shims": ("bridges/cmd/serverless-runtime-shims", "bridges/internal/serverlessshims"),
    "genai-bedrock-aoai": ("bridges/cmd/genai-bedrock-aoai", "bridges/internal/genai"),
    "workflows-stepfunctions": ("bridges/cmd/workflows-stepfunctions", "bridges/internal/workflows"),
    "identity-cognito-entra": ("bridges/cmd/identity-cognito-entra", "bridges/internal/identity"),
}

TRUSTED_DRIFT_AUTHORS: frozenset[str] = frozenset(
    {
        "github-actions[bot]",
        "app/github-actions",
        "mdhedley",
    }
)

LABEL_QUEUED = "agy:queued"
LABEL_REVIEW = "agy:review"
LABEL_INVESTIGATE = "agy:investigate"
LABEL_WORKING = "agy:working"
LABEL_PR_OPENED = "agy:pr-opened"
LABEL_REVIEWED = "agy:reviewed"
LABEL_NEEDS_HUMAN = "agy:needs-human"
LABEL_VERIFY_SPEC = "do-not-merge/verify-spec"
LABEL_TRAIN_REGRESSION = "train-regression"
LABEL_RISK_HIGH = "risk/high"

PROTECTED_DIR_PREFIXES: tuple[str, ...] = (
    ".github/",
    "infra/",
    "tools/maintbot/",
    "scripts/",
    ".agent/",
)

PROTECTED_EXACT_PATHS: frozenset[str] = frozenset(
    {
        "bridges/Dockerfile.bridge",
        ".coderabbit.yaml",
        ".golangci.yml",
        "AGENTS.md",
        "CLAUDE.md",
        "manifests/tier-a-parity.json",
        "GEMINI.md",
        "Makefile",
    }
)

PROTECTED_PATH_PATTERNS: tuple[str, ...] = (
    ".github/**",
    "infra/**",
    "bridges/Dockerfile.bridge",
    "tools/maintbot/**",
    "scripts/**",
    ".coderabbit.yaml",
    ".golangci.yml",
    "AGENTS.md",
    "CLAUDE.md",
    ".agent/**",
    "manifests/tier-a-parity.json",
    "GEMINI.md",
    "Makefile",
)

ISOLATION_ENV_OVERRIDES: dict[str, str] = {
    "GOOGLE_APPLICATION_CREDENTIALS": "/nonexistent-adc.json",
    "GH_CONFIG_DIR": "/nonexistent-gh-config",
    "GCE_METADATA_HOST": "127.0.0.1:1",
    "GCE_METADATA_IP": "127.0.0.1:1",
    "NO_GCE_CHECK": "true",
    "CLOUDSDK_CORE_ACCOUNT": "none",
    "CLOUDSDK_AUTH_CREDENTIAL_FILE_OVERRIDE": "",
    "AWS_ACCESS_KEY_ID": "",
    "AWS_SECRET_ACCESS_KEY": "",
    "AZURE_CLIENT_ID": "",
    "PYTHONDONTWRITEBYTECODE": "1",
}

STRIPPED_AGENT_ENV_KEYS: tuple[str, ...] = ("GH_TOKEN", "GITHUB_TOKEN")


def is_protected_path(rel_path: str) -> bool:
    """Return True if a repository-relative path is protected from bot edits."""
    norm = rel_path.strip().replace("\\", "/")
    while norm.startswith("./"):
        norm = norm[2:]
    norm = norm.lstrip("/")
    if not norm:
        return False
    if norm in PROTECTED_EXACT_PATHS:
        return True
    return any(norm.startswith(prefix) for prefix in PROTECTED_DIR_PREFIXES)


def build_isolated_agent_env(
    base_env: Mapping[str, str] | None = None,
) -> dict[str, str]:
    """Return a clean environment for `agy` subprocesses with cloud/GCE/GH creds stripped."""
    env = dict(os.environ if base_env is None else base_env)
    for key in STRIPPED_AGENT_ENV_KEYS:
        env.pop(key, None)
    env.update(ISOLATION_ENV_OVERRIDES)
    return env


def _default_agy_bin() -> str:
    env_val = os.environ.get("AGY_BIN", "").strip()
    if env_val:
        return env_val
    found = shutil.which("agy")
    if found:
        return found
    return str(Path.home() / ".local" / "bin" / "agy")


@dataclass(frozen=True)
class MaintbotConfig:
    """Runtime configuration for Maintbot sweep, sanitizer, and state store."""

    repo_dir: Path
    state_path: Path
    lock_path: Path
    worktrees_dir: Path
    repo_slug: str = DEFAULT_REPO_SLUG
    base_branch: str = DEFAULT_BASE_BRANCH
    agy_bin: str = ""
    gh_bin: str = "gh"
    python_bin: str = sys.executable or "python3"
    schema_path: Path = SCHEMA_PATH
    model_sanitizer: str = DEFAULT_MODEL_SANITIZER
    model_flash: str = DEFAULT_MODEL_FLASH
    model_pro: str = DEFAULT_MODEL_PRO
    git_author_name: str = DEFAULT_GIT_AUTHOR_NAME
    git_author_email: str = DEFAULT_GIT_AUTHOR_EMAIL
    sanitizer_timeout_sec: int = DEFAULT_SANITIZER_TIMEOUT_SEC
    fix_timeout_default_sec: int = DEFAULT_FIX_TIMEOUT_SEC
    fix_timeout_native_6way_sec: int = NATIVE_6WAY_FIX_TIMEOUT_SEC
    test_timeout_sec: int = DEFAULT_TEST_TIMEOUT_SEC
    dry_run: bool = False

    def __post_init__(self) -> None:
        if not self.agy_bin:
            object.__setattr__(self, "agy_bin", _default_agy_bin())
        if not self.base_branch.strip():
            raise ValueError("base_branch must be non-empty")
        if not self.repo_slug.strip():
            raise ValueError("repo_slug must be non-empty")

    @classmethod
    def from_env(
        cls,
        *,
        repo_dir: Path | None = None,
        state_path: Path | None = None,
        lock_path: Path | None = None,
        worktrees_dir: Path | None = None,
        dry_run: bool = False,
    ) -> MaintbotConfig:
        """Build configuration from environment variables and explicit CLI overrides."""
        bot_home = Path(
            os.environ.get("AGY_BOT_HOME", "").strip()
            or str(Path.home() / ".local" / "share" / "agy-bot")
        )
        resolved_repo = repo_dir or Path(
            os.environ.get("AGY_BOT_REPO_DIR", "").strip() or str(bot_home / "repo")
        )
        resolved_state = state_path or Path(
            os.environ.get("AGY_BOT_STATE_PATH", "").strip() or str(bot_home / "state.json")
        )
        resolved_lock = lock_path or Path(
            os.environ.get("AGY_BOT_LOCK_PATH", "").strip() or str(bot_home / "sweep.lock")
        )
        resolved_worktrees = worktrees_dir or Path(
            os.environ.get("AGY_BOT_WORKTREES_DIR", "").strip()
            or str(bot_home / "worktrees")
        )
        return cls(
            repo_dir=resolved_repo.resolve(),
            state_path=resolved_state.resolve(),
            lock_path=resolved_lock.resolve(),
            worktrees_dir=resolved_worktrees.resolve(),
            repo_slug=os.environ.get("AGY_BOT_REPO_SLUG", DEFAULT_REPO_SLUG).strip()
            or DEFAULT_REPO_SLUG,
            base_branch=os.environ.get("MAINTBOT_BASE_BRANCH", DEFAULT_BASE_BRANCH).strip()
            or DEFAULT_BASE_BRANCH,
            agy_bin=_default_agy_bin(),
            gh_bin=os.environ.get("GH_BIN", "gh").strip() or "gh",
            python_bin=sys.executable or "python3",
            schema_path=SCHEMA_PATH,
            model_sanitizer=os.environ.get("AGY_MODEL_SANITIZER", DEFAULT_MODEL_SANITIZER).strip()
            or DEFAULT_MODEL_SANITIZER,
            model_flash=os.environ.get("AGY_MODEL_FLASH", DEFAULT_MODEL_FLASH).strip()
            or DEFAULT_MODEL_FLASH,
            model_pro=os.environ.get("AGY_MODEL_PRO", DEFAULT_MODEL_PRO).strip()
            or DEFAULT_MODEL_PRO,
            dry_run=dry_run,
        )
