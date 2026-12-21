"""RFC 8785 JCS canonical AAD, GKMS\\x01 envelope, and double-underscore secret normalization."""

from __future__ import annotations

import json
import re
from collections.abc import Sequence

_ARN_RANDOM_SUFFIX = re.compile(r"-[A-Za-z0-9]{6}$")
_GKMS_MAGIC = b"GKMS\x01"
_STAGE_UNSAFE = re.compile(r"[^a-z0-9_-]")

MIN_RECOVERY_WINDOW_DAYS = 7
MAX_RECOVERY_WINDOW_DAYS = 30
DEFAULT_RECOVERY_WINDOW_DAYS = 30


def validate_delete_secret_window(
    force_delete: bool = False,
    recovery_window_in_days: int | None = None,
) -> int:
    """Validate AWS Secrets Manager DeleteSecret recovery window arguments."""
    if force_delete:
        if recovery_window_in_days is not None:
            raise ValueError(
                "Cannot specify both ForceDeleteWithoutRecovery and RecoveryWindowInDays"
            )
        return 0
    if recovery_window_in_days is None:
        return DEFAULT_RECOVERY_WINDOW_DAYS
    if isinstance(recovery_window_in_days, bool) or not isinstance(recovery_window_in_days, int):
        raise ValueError("RecoveryWindowInDays must be an integer")
    if recovery_window_in_days < MIN_RECOVERY_WINDOW_DAYS or recovery_window_in_days > MAX_RECOVERY_WINDOW_DAYS:
        raise ValueError(
            f"RecoveryWindowInDays must be between {MIN_RECOVERY_WINDOW_DAYS} and {MAX_RECOVERY_WINDOW_DAYS}"
        )
    return recovery_window_in_days


def resolve_secret_version_ref(
    version_id: str = "",
    version_stage: str = "AWSCURRENT",
    enabled_versions: Sequence[str] = (),
) -> str:
    """Resolve AWS Secrets Manager VersionId / VersionStage to a GCP Secret Manager version ref."""
    vid = version_id.strip()
    if vid:
        return vid
    stage = version_stage.strip()
    if not stage or stage == "AWSCURRENT":
        return "latest"
    if stage == "AWSPREVIOUS":
        nums: set[int] = set()
        for raw in enabled_versions:
            seg = raw.strip().rsplit("/", 1)[-1]
            if seg.isdigit():
                val = int(seg)
                if val > 0:
                    nums.add(val)
        if len(nums) < 2:
            raise LookupError("No AWSPREVIOUS version exists for secret")
        ordered = sorted(nums, reverse=True)
        return str(ordered[1])
    norm = _STAGE_UNSAFE.sub("-", stage.lower())
    return f"stage-{norm}"


def normalize_secret_name(raw: str) -> tuple[str, str]:
    s = raw.strip()
    if s.startswith("arn:aws:secretsmanager:") and ":secret:" in s:
        s = s.split(":secret:", 1)[1]
        s = _ARN_RANDOM_SUFFIX.sub("", s)
    gcp_id = s.lstrip("/").replace("/", "_--_")
    return s, gcp_id


def canonical_aad(encryption_context: dict[str, str] | None) -> bytes:
    """Serialize EncryptionContext according to RFC 8785 JCS sorted by UTF-16 code units."""
    if not encryption_context:
        return b""
    sorted_items = sorted(
        encryption_context.items(),
        key=lambda kv: kv[0].encode("utf-16-be"),
    )
    parts = [
        f"{json.dumps(k, ensure_ascii=False)}:{json.dumps(v, ensure_ascii=False)}"
        for k, v in sorted_items
    ]
    return ("{" + ",".join(parts) + "}").encode("utf-8")


def wrap_gkms(key_name: str, ciphertext: bytes) -> bytes:
    hdr = f"{key_name}|".encode("utf-8")
    return _GKMS_MAGIC + hdr + ciphertext


def unwrap_gkms(blob: bytes) -> tuple[str, bytes]:
    if not blob.startswith(_GKMS_MAGIC):
        raise ValueError("invalid GKMS envelope header")
    rest = blob[len(_GKMS_MAGIC) :]
    sep = rest.find(b"|")
    if sep <= 0 or sep >= len(rest) - 1:
        raise ValueError("malformed GKMS envelope")
    return rest[:sep].decode("utf-8"), rest[sep + 1 :]


def parse_json_object_payload(raw: str | bytes) -> dict[str, object]:
    """Strictly parse a JSON object payload; empty/whitespace defaults to {}."""
    text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
    stripped = text.strip()
    if not stripped:
        return {}
    parsed = json.loads(stripped)
    if not isinstance(parsed, dict):
        raise ValueError("JSON payload must be an object")
    return parsed
