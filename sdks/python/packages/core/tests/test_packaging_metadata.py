"""Regression tests for polyglot SDK versions, pnpm pin, and bounded core deps."""

from __future__ import annotations

import json
import re
import tomllib
import xml.etree.ElementTree as ET
from pathlib import Path

SDKS_ROOT = Path(__file__).resolve().parents[4]
PYTHON_WRAPPERS = (
    "aws-dynamodb",
    "aws-s3-advanced",
    "aws-sqs-sns",
    "azure-blob-storage",
    "azure-cosmos-nosql",
    "azure-servicebus-queues",
    "secrets-config-kms",
)
ALL_PACKAGES = ("core", *PYTHON_WRAPPERS)
SEMVER_RE = re.compile(r"^(\d+)\.(\d+)\.(\d+)$")
BOUNDED_CORE_DEP_RE = re.compile(
    r"^cloud-migration-bridges-core>=(\d+\.\d+\.\d+),<(\d+\.\d+\.\d+)$"
)


def _parse_semver(version: str) -> tuple[int, int, int]:
    match = SEMVER_RE.fullmatch(version)
    assert match is not None, f"Expected X.Y.Z semver version, got {version!r}"
    return (int(match.group(1)), int(match.group(2)), int(match.group(3)))


def _read_pom_version(pom_path: Path, xpath: str) -> str:
    root = ET.fromstring(pom_path.read_text(encoding="utf-8"))
    ns = {"m": "http://maven.apache.org/POM/4.0.0"}
    elem = root.find(xpath, ns)
    assert elem is not None and elem.text, f"Missing {xpath} in {pom_path}"
    return elem.text.strip()


def _read_msbuild_version(xml_path: Path) -> str:
    root = ET.fromstring(xml_path.read_text(encoding="utf-8"))
    elem = root.find("./PropertyGroup/Version")
    assert elem is not None and elem.text, f"Missing <Version> in {xml_path}"
    return elem.text.strip()


def test_python_wrappers_bound_core_dependency() -> None:
    core_pyproject = SDKS_ROOT / "python" / "packages" / "core" / "pyproject.toml"
    core_data = tomllib.loads(core_pyproject.read_text(encoding="utf-8"))
    core_version: str = core_data["project"]["version"]
    major, minor, _patch = _parse_semver(core_version)
    expected_lower = f"{major}.{minor}.0"
    expected_upper = f"{major}.{minor + 1}.0"

    for slug in PYTHON_WRAPPERS:
        pyproject_path = SDKS_ROOT / "python" / "packages" / slug / "pyproject.toml"
        data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
        deps: list[str] = data["project"]["dependencies"]
        core_deps = [
            dep for dep in deps if dep.startswith("cloud-migration-bridges-core")
        ]
        assert len(core_deps) == 1, (
            f"{pyproject_path} must declare exactly one core dependency"
        )
        match = BOUNDED_CORE_DEP_RE.fullmatch(core_deps[0])
        assert match is not None, (
            f"{pyproject_path} has unbounded core dependency {core_deps[0]!r}; "
            "expected >=X.Y.0,<X.(Y+1).0"
        )
        assert match.group(1) == expected_lower, (
            f"{pyproject_path} core lower bound "
            f"{match.group(1)!r} != {expected_lower!r}"
        )
        assert match.group(2) == expected_upper, (
            f"{pyproject_path} core upper bound "
            f"{match.group(2)!r} != {expected_upper!r}"
        )


def test_typescript_workspace_pins_pnpm_package_manager() -> None:
    ts_root_pkg = json.loads(
        (SDKS_ROOT / "typescript" / "package.json").read_text(encoding="utf-8")
    )
    assert ts_root_pkg.get("packageManager") == "pnpm@9.15.9", (
        "sdks/typescript/package.json must pin packageManager to pnpm@9.15.9"
    )


def test_all_four_registry_ecosystems_align_on_0_6_0_or_higher() -> None:
    py_root_version: str = tomllib.loads(
        (SDKS_ROOT / "python" / "pyproject.toml").read_text(encoding="utf-8")
    )["project"]["version"]
    assert _parse_semver(py_root_version) >= (0, 6, 0), (
        f"Expected SDK version >= 0.6.0, found {py_root_version!r}"
    )

    for slug in ALL_PACKAGES:
        py_pkg_version: str = tomllib.loads(
            (SDKS_ROOT / "python" / "packages" / slug / "pyproject.toml").read_text(
                encoding="utf-8"
            )
        )["project"]["version"]
        assert py_pkg_version == py_root_version, (
            f"Python package {slug} version {py_pkg_version!r} != {py_root_version!r}"
        )

    ts_root_version: str = json.loads(
        (SDKS_ROOT / "typescript" / "package.json").read_text(encoding="utf-8")
    )["version"]
    assert ts_root_version == py_root_version, (
        f"TypeScript workspace version {ts_root_version!r} != {py_root_version!r}"
    )
    for slug in ALL_PACKAGES:
        ts_pkg_version: str = json.loads(
            (SDKS_ROOT / "typescript" / "packages" / slug / "package.json").read_text(
                encoding="utf-8"
            )
        )["version"]
        assert ts_pkg_version == py_root_version, (
            f"TypeScript package {slug} version "
            f"{ts_pkg_version!r} != {py_root_version!r}"
        )

    java_parent_version = _read_pom_version(
        SDKS_ROOT / "java" / "pom.xml",
        "./m:version",
    )
    assert java_parent_version == py_root_version, (
        f"Java parent pom.xml version {java_parent_version!r} != {py_root_version!r}"
    )
    for slug in ALL_PACKAGES:
        java_mod_parent_version = _read_pom_version(
            SDKS_ROOT / "java" / slug / "pom.xml",
            "./m:parent/m:version",
        )
        assert java_mod_parent_version == py_root_version, (
            f"Java module {slug} parent version "
            f"{java_mod_parent_version!r} != {py_root_version!r}"
        )

    dotnet_props_path = SDKS_ROOT / "dotnet" / "Directory.Build.props"
    dotnet_props_version = _read_msbuild_version(dotnet_props_path)
    assert dotnet_props_version == py_root_version, (
        f".NET Directory.Build.props version "
        f"{dotnet_props_version!r} != {py_root_version!r}"
    )
    dotnet_core_csproj = (
        SDKS_ROOT
        / "dotnet"
        / "src"
        / "CloudMigrationBridges.Core"
        / "CloudMigrationBridges.Core.csproj"
    )
    dotnet_core_version = _read_msbuild_version(dotnet_core_csproj)
    assert dotnet_core_version == py_root_version, (
        f".NET Core csproj version {dotnet_core_version!r} != {py_root_version!r}"
    )
