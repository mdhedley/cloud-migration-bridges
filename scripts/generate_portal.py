#!/usr/bin/env python3
"""Deterministic Manifest-Driven Compatibility Portal Generator (F27).

Reads all manifests/*.manifest.json sorted by bridgeId, validates invariants
against manifests/schema.json expectations and F27 conformance contracts, and
emits deterministic, timestamp-free static portal assets under docs/portal/:
  - data.json
  - index.html
  - styles.css
  - app.js

Usage:
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py
  PYTHONDONTWRITEBYTECODE=1 python3 scripts/generate_portal.py --check
"""

from __future__ import annotations

import argparse
import glob
import json
import os
import re
import sys
from pathlib import Path
from typing import Any

CANONICAL_ALL_15_BRIDGES: tuple[str, ...] = (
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

REQUIRED_MANIFEST_FIELDS: tuple[str, ...] = (
    "manifestVersion",
    "bridgeId",
    "displayName",
    "specPaths",
    "terraformModules",
    "tier",
    "sourceCloud",
    "sourceService",
    "authModes",
    "wireProtocols",
    "envOverrides",
    "gcpTargets",
    "sdkIdentifiers",
    "operations",
    "knownLimitations",
    "scalingAlerts",
)

REQUIRED_PORTAL_TOKENS: tuple[str, ...] = (
    "supported",
    "discovery_only",
    "ddl_guarded",
    "dev_only",
    "unsupported",
    "tier-1",
    "tier-2",
    "FEDERATED_PRINCIPAL",
)

FORBIDDEN_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("AWS_ENDPOINT_URL_EVENTS", re.compile(r"\bAWS_ENDPOINT_URL_EVENTS\b")),
    ("AWS_ENDPOINT_URL_DYNAMODBSTREAMS", re.compile(r"\bAWS_ENDPOINT_URL_DYNAMODBSTREAMS\b")),
    (
        "//terraform/modules/aws-eventbridge-kinesis",
        re.compile(r"//terraform/modules/aws-eventbridge-kinesis\b"),
    ),
    (
        "//terraform/modules/azure-eventgrid-eventhubs",
        re.compile(r"//terraform/modules/azure-eventgrid-eventhubs\b"),
    ),
    (
        "//terraform/modules/storage-s3-azureblob",
        re.compile(r"//terraform/modules/storage-s3-azureblob\b"),
    ),
    (
        "//terraform/modules/serverless-shim",
        re.compile(r"//terraform/modules/serverless-shim\b"),
    ),
    ("@gcp-bridges/", re.compile(r"@gcp-bridges/")),
)

STUB_PATTERN = re.compile(r"\b(?:TODO|TBD|FIXME)\b|lorem ipsum|coming soon", re.IGNORECASE)
UNDEFINED_JSON_PATTERN = re.compile(
    r'(?::\s*"?undefined"?(?=[,\}\]\s])|(?<![A-Za-z0-9_])undefined(?![A-Za-z0-9_]))'
)
TEMPLATE_PLACEHOLDER_PATTERN = re.compile(r"\{\{[^}]+\}\}")
TERRAFORM_MODULE_PATTERN = re.compile(r"^//terraform/modules/([a-z0-9-]+)$")

# Explicit port/spec mapping for the 4 dual-service manifests and AMQP TCP secondary ports.
DUAL_SLUG_METADATA: dict[str, dict[str, Any]] = {
    "aws-eventbridge": {
        "sourceCloud": "aws",
        "ports": [8085],
        "specSuffix": "05-aws-eventbridge.md",
    },
    "aws-kinesis": {
        "sourceCloud": "aws",
        "ports": [8087],
        "specSuffix": "07-aws-kinesis.md",
    },
    "azure-eventgrid": {
        "sourceCloud": "azure",
        "ports": [8086],
        "specSuffix": "06-azure-eventgrid.md",
    },
    "azure-eventhubs": {
        "sourceCloud": "azure",
        "ports": [8088, 5673],
        "specSuffix": "08-azure-eventhubs.md",
    },
    "azure-blob-storage": {
        "sourceCloud": "azure",
        "ports": [8089],
        "specSuffix": "09-azure-blob-storage.md",
    },
    "aws-s3-advanced": {
        "sourceCloud": "aws",
        "ports": [8090],
        "specSuffix": "10-aws-s3-advanced.md",
    },
    "secrets-config-kms": {
        "sourceCloud": "multi-cloud",
        "ports": [8091],
        "specSuffix": "11-secrets-config-kms.md",
    },
    "serverless-runtime-shims": {
        "sourceCloud": "multi-cloud",
        "ports": [8080, 9001],
        "specSuffix": "12-serverless-runtime-shims.md",
    },
}

EXTRA_AMQP_PORTS: dict[str, int] = {
    "azure-servicebus-queues": 5672,
    "azure-eventhubs": 5673,
}


def load_and_validate_manifests(manifests_dir: Path, repo_root: Path) -> list[dict[str, Any]]:
    manifest_paths = sorted(Path(p) for p in glob.glob(str(manifests_dir / "*.manifest.json")))
    if not manifest_paths:
        raise ValueError(f"No *.manifest.json files found in {manifests_dir}")

    manifests: list[dict[str, Any]] = []
    seen_ids: set[str] = set()
    discovered_slugs: set[str] = set()

    for mp in manifest_paths:
        raw = mp.read_text(encoding="utf-8")
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError(f"{mp} root must be a JSON object")

        for field in REQUIRED_MANIFEST_FIELDS:
            if field not in data:
                raise ValueError(f"{mp} missing required field {field!r}")

        bid = data["bridgeId"]
        if not isinstance(bid, str) or not bid:
            raise ValueError(f"{mp} has invalid bridgeId {bid!r}")
        if bid in seen_ids:
            raise ValueError(f"Duplicate bridgeId {bid!r} in {mp}")
        seen_ids.add(bid)

        spec_paths = data["specPaths"]
        if not isinstance(spec_paths, list) or not spec_paths:
            raise ValueError(f"{mp} specPaths must be a non-empty list")
        for sp in spec_paths:
            if not (repo_root / sp).is_file():
                raise ValueError(f"{mp} references missing specPath {sp!r}")

        tf_mods = data["terraformModules"]
        if not isinstance(tf_mods, list) or not tf_mods:
            raise ValueError(f"{mp} terraformModules must be a non-empty list")
        for mod in tf_mods:
            m = TERRAFORM_MODULE_PATTERN.match(mod)
            if not m:
                raise ValueError(f"{mp} invalid terraformModule path {mod!r}")
            discovered_slugs.add(m.group(1))

        ops = data["operations"]
        if not isinstance(ops, list) or not ops:
            raise ValueError(f"{mp} operations must be a non-empty list")

        manifests.append(data)

    missing_slugs = set(CANONICAL_ALL_15_BRIDGES) - discovered_slugs
    if missing_slugs:
        raise ValueError(f"Manifests missing canonical slugs: {sorted(missing_slugs)}")

    manifests.sort(key=lambda item: item["bridgeId"])
    return manifests


def _slug_from_tf_module(mod: str) -> str:
    m = TERRAFORM_MODULE_PATTERN.match(mod)
    if not m:
        raise ValueError(f"Invalid terraform module path: {mod!r}")
    return m.group(1)


def _ports_for_manifest(manifest: dict[str, Any]) -> list[int]:
    ports: set[int] = set()
    for wp in manifest["wireProtocols"]:
        ports.add(int(wp["defaultSidecarPort"]))
    bid = manifest["bridgeId"]
    if bid in EXTRA_AMQP_PORTS:
        ports.add(EXTRA_AMQP_PORTS[bid])
    for mod in manifest["terraformModules"]:
        slug = _slug_from_tf_module(mod)
        if slug in EXTRA_AMQP_PORTS:
            ports.add(EXTRA_AMQP_PORTS[slug])
    return sorted(ports)


def _resolve_spec_for_slug(manifest: dict[str, Any], slug: str) -> str:
    specs: list[str] = list(manifest["specPaths"])
    if len(specs) == 1:
        return specs[0]
    meta = DUAL_SLUG_METADATA.get(slug)
    if meta:
        suffix = meta["specSuffix"]
        for sp in specs:
            if sp.endswith(suffix):
                return sp
    for sp in specs:
        if slug in sp:
            return sp
    return specs[0]


def build_portal_data(manifests: list[dict[str, Any]]) -> dict[str, Any]:
    tier_counts: dict[str, int] = {"tier-1": 0, "tier-2": 0}
    cloud_counts: dict[str, int] = {"aws": 0, "azure": 0, "multi-cloud": 0}
    status_counts: dict[str, int] = {
        "supported": 0,
        "discovery_only": 0,
        "ddl_guarded": 0,
        "dev_only": 0,
        "unsupported": 0,
    }
    plane_counts: dict[str, int] = {
        "data": 0,
        "control_read": 0,
        "control_write": 0,
    }

    slug_entries_by_slug: dict[str, dict[str, Any]] = {}
    bridges_out: list[dict[str, Any]] = []
    total_ops = 0

    for m in manifests:
        bid = m["bridgeId"]
        tier = m["tier"]
        cloud = m["sourceCloud"]
        tier_counts[tier] = tier_counts.get(tier, 0) + 1
        cloud_counts[cloud] = cloud_counts.get(cloud, 0) + 1

        bridge_status_counts: dict[str, int] = {
            "supported": 0,
            "discovery_only": 0,
            "ddl_guarded": 0,
            "dev_only": 0,
            "unsupported": 0,
        }
        bridge_plane_counts: dict[str, int] = {
            "data": 0,
            "control_read": 0,
            "control_write": 0,
        }

        ops = m["operations"]
        total_ops += len(ops)
        for op in ops:
            st = op["status"]
            pl = op["plane"]
            status_counts[st] = status_counts.get(st, 0) + 1
            bridge_status_counts[st] = bridge_status_counts.get(st, 0) + 1
            plane_counts[pl] = plane_counts.get(pl, 0) + 1
            bridge_plane_counts[pl] = bridge_plane_counts.get(pl, 0) + 1

        bridge_slugs = [_slug_from_tf_module(mod) for mod in m["terraformModules"]]
        bridge_ports = _ports_for_manifest(m)

        for mod in m["terraformModules"]:
            slug = _slug_from_tf_module(mod)
            if len(m["terraformModules"]) == 1:
                slug_ports = bridge_ports
                slug_cloud = cloud
            else:
                meta = DUAL_SLUG_METADATA.get(slug, {})
                slug_ports = sorted(meta.get("ports", bridge_ports))
                slug_cloud = meta.get("sourceCloud", cloud)

            slug_entries_by_slug[slug] = {
                "slug": slug,
                "bridgeId": bid,
                "tier": tier,
                "sourceCloud": slug_cloud,
                "ports": slug_ports,
                "terraformModule": mod,
                "specPath": _resolve_spec_for_slug(m, slug),
            }

        bridge_entry: dict[str, Any] = {
            "bridgeId": bid,
            "displayName": m["displayName"],
            "manifestVersion": m["manifestVersion"],
            "lifecycleStatus": m.get("lifecycleStatus", "active"),
            "tier": tier,
            "sourceCloud": cloud,
            "sourceService": m["sourceService"],
            "canonicalSlugs": bridge_slugs,
            "ports": bridge_ports,
            "specPaths": m["specPaths"],
            "terraformModules": m["terraformModules"],
            "operationCount": len(ops),
            "statusCounts": bridge_status_counts,
            "planeCounts": bridge_plane_counts,
            "authModes": m["authModes"],
            "wireProtocols": m["wireProtocols"],
            "envOverrides": m["envOverrides"],
            "gcpTargets": m["gcpTargets"],
            "sdkIdentifiers": m["sdkIdentifiers"],
            "operations": ops,
            "knownLimitations": m["knownLimitations"],
            "scalingAlerts": m["scalingAlerts"],
        }
        if "category0Target" in m:
            bridge_entry["category0Target"] = m["category0Target"]
        bridges_out.append(bridge_entry)

    canonical_slugs = [slug_entries_by_slug[s] for s in CANONICAL_ALL_15_BRIDGES]

    return {
        "schemaVersion": "1.0.0",
        "summary": {
            "manifestCount": len(bridges_out),
            "canonicalSlugCount": len(canonical_slugs),
            "totalOperations": total_ops,
            "tierCounts": tier_counts,
            "cloudCounts": cloud_counts,
            "statusCounts": status_counts,
            "planeCounts": plane_counts,
        },
        "canonicalSlugs": canonical_slugs,
        "bridges": bridges_out,
    }


def render_index_html() -> str:
    return """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Cloud Migration Bridges — Interactive Compatibility Portal</title>
  <link rel="stylesheet" href="./styles.css">
</head>
<body>
  <header class="portal-header">
    <div class="container header-inner">
      <div class="brand-block">
        <p class="eyebrow">cloud-migration-bridges &middot; Manifest-Synchronized Explorer</p>
        <h1>Interactive Compatibility Portal</h1>
        <p class="subtitle">
          Explore AWS &amp; Azure to Google Cloud wire-protocol bridges across
          <span class="badge badge-tier-1">tier-1</span> and
          <span class="badge badge-tier-2">tier-2</span> manifests,
          <code>FEDERATED_PRINCIPAL</code> identity modes, 5-language Stage 2 SDKs, and operation parity.
        </p>
      </div>
      <div class="header-badges" id="header-kpis" aria-label="Portal summary KPIs">
        <div class="kpi-card"><span class="kpi-value" id="kpi-manifests">11</span><span class="kpi-label">Manifests</span></div>
        <div class="kpi-card"><span class="kpi-value" id="kpi-slugs">15</span><span class="kpi-label">Canonical Slugs</span></div>
        <div class="kpi-card"><span class="kpi-value" id="kpi-ops">169</span><span class="kpi-label">Operations</span></div>
      </div>
    </div>
  </header>

  <main class="container portal-main">
    <div id="load-alert" class="alert-banner hidden" role="status"></div>

    <section class="panel" aria-labelledby="filters-heading">
      <div class="panel-header">
        <h2 id="filters-heading">Filter &amp; Search Operations</h2>
        <button id="reset-filters" type="button" class="btn-secondary">Reset Filters</button>
      </div>
      <div class="filters-grid">
        <label class="filter-field filter-search">
          <span>Search bridge, slug, operation, env var, or GCP target</span>
          <input id="search-input" type="search" placeholder="e.g. PutItem, FEDERATED_PRINCIPAL, Spanner, 8081, dynamodb" autocomplete="off">
        </label>
        <label class="filter-field">
          <span>Tier</span>
          <select id="filter-tier">
            <option value="all">All Tiers (tier-1 + tier-2)</option>
            <option value="tier-1">tier-1</option>
            <option value="tier-2">tier-2</option>
          </select>
        </label>
        <label class="filter-field">
          <span>Source Cloud</span>
          <select id="filter-cloud">
            <option value="all">All Clouds</option>
            <option value="aws">aws</option>
            <option value="azure">azure</option>
            <option value="multi-cloud">multi-cloud</option>
          </select>
        </label>
        <label class="filter-field">
          <span>Compatibility Status</span>
          <select id="filter-status">
            <option value="all">All Statuses</option>
            <option value="supported">supported</option>
            <option value="discovery_only">discovery_only</option>
            <option value="ddl_guarded">ddl_guarded</option>
            <option value="dev_only">dev_only</option>
            <option value="unsupported">unsupported</option>
          </select>
        </label>
        <label class="filter-field">
          <span>Operation Plane</span>
          <select id="filter-plane">
            <option value="all">All Planes</option>
            <option value="data">data</option>
            <option value="control_read">control_read</option>
            <option value="control_write">control_write</option>
          </select>
        </label>
        <label class="filter-field">
          <span>Auth Mode</span>
          <select id="filter-auth">
            <option value="all">All Auth Modes</option>
            <option value="FEDERATED_PRINCIPAL">FEDERATED_PRINCIPAL</option>
            <option value="VERIFIED_HMAC_MAPPING">VERIFIED_HMAC_MAPPING</option>
            <option value="WORKLOAD_PASSTHROUGH">WORKLOAD_PASSTHROUGH</option>
          </select>
        </label>
      </div>
      <div class="status-legend" aria-label="Compatibility status summary">
        <span class="badge badge-supported">supported</span>
        <span class="badge badge-discovery_only">discovery_only</span>
        <span class="badge badge-ddl_guarded">ddl_guarded</span>
        <span class="badge badge-dev_only">dev_only</span>
        <span class="badge badge-unsupported">unsupported</span>
        <span id="filter-result-summary" class="result-summary">Loading manifest matrix...</span>
      </div>
    </section>

    <section class="panel" aria-labelledby="slug-index-heading">
      <div class="panel-header">
        <h2 id="slug-index-heading">Canonical 15-Bridge Service &amp; Port Index</h2>
        <span class="muted-note">Click any bridge slug to inspect its manifest, operations, SDKs, and limitations</span>
      </div>
      <div id="canonical-slugs-grid" class="slugs-grid"></div>
    </section>

    <section class="portal-workspace" aria-label="Manifest Explorer">
      <aside class="manifest-sidebar panel">
        <h2>Manifests (11)</h2>
        <ul id="manifest-list" class="manifest-list"></ul>
      </aside>

      <section id="bridge-detail" class="bridge-detail panel" aria-live="polite">
        <p class="muted-note">Select a bridge manifest from the list or canonical slug grid to view full compatibility details.</p>
      </section>
    </section>
  </main>

  <footer class="portal-footer">
    <div class="container footer-inner">
      <span>Generated deterministically from <code>manifests/*.manifest.json</code> by <code>scripts/generate_portal.py</code>.</span>
      <span>Default security posture: <code>AUTH_MODE=FEDERATED_PRINCIPAL</code> &middot; <code>SCHEMA_MODE=BILINGUAL_NATIVE</code> &middot; <code>AUTO_PROVISION_DEV=false</code></span>
    </div>
  </footer>

  <script defer src="./app.js"></script>
</body>
</html>
"""


def render_styles_css() -> str:
    return """/* Deterministic Stylesheet for Cloud Migration Bridges Compatibility Portal */
:root {
  --bg: #f8fafc;
  --surface: #ffffff;
  --surface-alt: #f1f5f9;
  --border: #cbd5e1;
  --text: #0f172a;
  --text-muted: #475569;
  --accent: #1d4ed8;
  --accent-soft: #dbeafe;
  --supported-bg: #dcfce7;
  --supported-fg: #166534;
  --discovery-bg: #dbeafe;
  --discovery-fg: #1e40af;
  --dev-bg: #fef3c7;
  --dev-fg: #92400e;
  --unsupported-bg: #fee2e2;
  --unsupported-fg: #991b1b;
  --tier1-bg: #e0e7ff;
  --tier1-fg: #3730a3;
  --tier2-bg: #f3e8ff;
  --tier2-fg: #6b21a8;
  --radius: 10px;
  --shadow: 0 1px 3px rgba(15, 23, 42, 0.08);
  --font-sans: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  --font-mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
}

* {
  box-sizing: border-box;
}

body {
  margin: 0;
  font-family: var(--font-sans);
  background: var(--bg);
  color: var(--text);
  line-height: 1.5;
}

code, pre {
  font-family: var(--font-mono);
  font-size: 0.875em;
}

code {
  background: var(--surface-alt);
  padding: 0.1rem 0.35rem;
  border-radius: 4px;
}

.container {
  max-width: 1380px;
  margin: 0 auto;
  padding: 0 1.25rem;
}

.portal-header {
  background: linear-gradient(135deg, #0f172a 0%, #1e3a8a 100%);
  color: #f8fafc;
  padding: 1.75rem 0;
  border-bottom: 3px solid #3b82f6;
}

.portal-header code {
  background: rgba(255, 255, 255, 0.14);
  color: #f8fafc;
}

.header-inner {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 1.25rem;
}

.eyebrow {
  margin: 0 0 0.25rem;
  text-transform: uppercase;
  letter-spacing: 0.08em;
  font-size: 0.75rem;
  color: #93c5fd;
  font-weight: 700;
}

.portal-header h1 {
  margin: 0 0 0.4rem;
  font-size: 1.85rem;
}

.subtitle {
  margin: 0;
  max-width: 760px;
  color: #e2e8f0;
  font-size: 0.95rem;
}

.header-badges {
  display: flex;
  gap: 0.75rem;
  flex-wrap: wrap;
}

.kpi-card {
  background: rgba(255, 255, 255, 0.1);
  border: 1px solid rgba(255, 255, 255, 0.2);
  border-radius: var(--radius);
  padding: 0.65rem 1rem;
  min-width: 112px;
  text-align: center;
}

.kpi-value {
  display: block;
  font-size: 1.45rem;
  font-weight: 700;
}

.kpi-label {
  display: block;
  font-size: 0.75rem;
  color: #cbd5e1;
}

.portal-main {
  padding: 1.25rem 1.25rem 2.5rem;
  display: flex;
  flex-direction: column;
  gap: 1.15rem;
}

.panel {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: var(--radius);
  padding: 1rem 1.15rem;
  box-shadow: var(--shadow);
}

.panel-header {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  align-items: center;
  gap: 0.75rem;
  margin-bottom: 0.85rem;
}

.panel-header h2, .manifest-sidebar h2 {
  margin: 0;
  font-size: 1.1rem;
}

.muted-note {
  color: var(--text-muted);
  font-size: 0.875rem;
}

.alert-banner {
  background: #fffbeb;
  border: 1px solid #f59e0b;
  color: #78350f;
  padding: 0.9rem 1rem;
  border-radius: var(--radius);
  font-size: 0.92rem;
}

.hidden {
  display: none;
}

.filters-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
  gap: 0.75rem;
}

.filter-search {
  grid-column: span 2;
}

.filter-field {
  display: flex;
  flex-direction: column;
  gap: 0.25rem;
  font-size: 0.8rem;
  font-weight: 600;
  color: var(--text-muted);
}

.filter-field input,
.filter-field select {
  padding: 0.5rem 0.65rem;
  border: 1px solid var(--border);
  border-radius: 6px;
  font-size: 0.9rem;
  background: var(--surface);
  color: var(--text);
}

.btn-secondary {
  border: 1px solid var(--border);
  background: var(--surface-alt);
  color: var(--text);
  padding: 0.42rem 0.75rem;
  border-radius: 6px;
  font-size: 0.85rem;
  font-weight: 600;
  cursor: pointer;
}

.btn-secondary:hover {
  background: #e2e8f0;
}

.status-legend {
  margin-top: 0.85rem;
  display: flex;
  flex-wrap: wrap;
  align-items: center;
  gap: 0.5rem;
}

.result-summary {
  margin-left: auto;
  font-size: 0.85rem;
  color: var(--text-muted);
  font-weight: 600;
}

.badge {
  display: inline-block;
  padding: 0.14rem 0.5rem;
  border-radius: 999px;
  font-size: 0.74rem;
  font-weight: 700;
  font-family: var(--font-mono);
}

.badge-supported { background: var(--supported-bg); color: var(--supported-fg); }
.badge-discovery_only { background: var(--discovery-bg); color: var(--discovery-fg); }
.badge-ddl_guarded,
.badge-dev_only { background: var(--dev-bg); color: var(--dev-fg); }
.badge-unsupported { background: var(--unsupported-bg); color: var(--unsupported-fg); }
.badge-tier-1 { background: var(--tier1-bg); color: var(--tier1-fg); }
.badge-tier-2 { background: var(--tier2-bg); color: var(--tier2-fg); }
.badge-neutral { background: var(--surface-alt); color: var(--text); border: 1px solid var(--border); }

.slugs-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(225px, 1fr));
  gap: 0.65rem;
}

.slug-chip {
  text-align: left;
  border: 1px solid var(--border);
  background: var(--surface-alt);
  border-radius: 8px;
  padding: 0.6rem 0.75rem;
  cursor: pointer;
  display: flex;
  flex-direction: column;
  gap: 0.28rem;
  transition: border-color 0.15s ease, background 0.15s ease;
}

.slug-chip:hover,
.slug-chip.active {
  border-color: var(--accent);
  background: var(--accent-soft);
}

.slug-chip-top {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 0.4rem;
}

.slug-title {
  font-family: var(--font-mono);
  font-size: 0.82rem;
  font-weight: 700;
  color: var(--text);
}

.slug-meta {
  font-size: 0.76rem;
  color: var(--text-muted);
}

.portal-workspace {
  display: grid;
  grid-template-columns: 330px minmax(0, 1fr);
  gap: 1.15rem;
  align-items: start;
}

.manifest-list {
  list-style: none;
  margin: 0.75rem 0 0;
  padding: 0;
  display: flex;
  flex-direction: column;
  gap: 0.5rem;
}

.manifest-item-btn {
  width: 100%;
  text-align: left;
  border: 1px solid var(--border);
  background: var(--surface);
  border-radius: 8px;
  padding: 0.65rem 0.75rem;
  cursor: pointer;
  display: flex;
  flex-direction: column;
  gap: 0.3rem;
}

.manifest-item-btn:hover,
.manifest-item-btn.active {
  border-color: var(--accent);
  background: #eff6ff;
}

.manifest-item-title {
  font-weight: 700;
  font-size: 0.9rem;
  color: var(--text);
}

.manifest-item-sub {
  font-size: 0.78rem;
  color: var(--text-muted);
  display: flex;
  flex-wrap: wrap;
  gap: 0.35rem;
  align-items: center;
}

.detail-section {
  margin-top: 1.25rem;
  padding-top: 1rem;
  border-top: 1px solid var(--border);
}

.detail-section h3 {
  margin: 0 0 0.65rem;
  font-size: 1rem;
}

.meta-cards {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
  gap: 0.75rem;
  margin-top: 0.75rem;
}

.meta-card {
  background: var(--surface-alt);
  border: 1px solid var(--border);
  border-radius: 8px;
  padding: 0.7rem 0.85rem;
  font-size: 0.84rem;
}

.meta-card strong {
  display: block;
  margin-bottom: 0.25rem;
}

.table-wrap {
  overflow-x: auto;
}

table {
  width: 100%;
  border-collapse: collapse;
  font-size: 0.84rem;
}

th, td {
  border-bottom: 1px solid var(--border);
  padding: 0.5rem 0.55rem;
  text-align: left;
  vertical-align: top;
}

th {
  background: var(--surface-alt);
  font-weight: 700;
  color: var(--text);
}

.alert-item {
  border-left: 4px solid var(--accent);
  background: var(--surface-alt);
  padding: 0.65rem 0.85rem;
  border-radius: 0 6px 6px 0;
  margin-bottom: 0.6rem;
  font-size: 0.85rem;
}

.alert-item.sev-high,
.alert-item.sev-critical {
  border-left-color: #dc2626;
}

.alert-item.sev-medium,
.alert-item.sev-warning {
  border-left-color: #d97706;
}

.portal-footer {
  border-top: 1px solid var(--border);
  background: var(--surface);
  padding: 1rem 0;
  font-size: 0.8rem;
  color: var(--text-muted);
}

.footer-inner {
  display: flex;
  flex-wrap: wrap;
  justify-content: space-between;
  gap: 0.75rem;
}

@media (max-width: 960px) {
  .portal-workspace {
    grid-template-columns: 1fr;
  }
  .filter-search {
    grid-column: span 1;
  }
}
"""


def render_app_js() -> str:
    return """/* Interactive Compatibility Explorer for cloud-migration-bridges (F27) */
(function () {
  "use strict";

  const state = {
    data: null,
    selectedBridgeId: null,
    filters: {
      search: "",
      tier: "all",
      cloud: "all",
      status: "all",
      plane: "all",
      auth: "all",
    },
  };

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== null && typeof text !== "undefined") {
      node.textContent = String(text);
    }
    return node;
  }

  function clearNode(node) {
    while (node.firstChild) {
      node.removeChild(node.firstChild);
    }
  }

  function makeBadge(text, kind) {
    return el("span", "badge badge-" + kind, text);
  }

  function showLoadError(err) {
    const banner = document.getElementById("load-alert");
    clearNode(banner);
    banner.classList.remove("hidden");

    const title = el("strong", "", "Unable to fetch ./data.json in this browser context. ");
    banner.appendChild(title);

    if (window.location && window.location.protocol === "file:") {
      banner.appendChild(
        el(
          "span",
          "",
          "Browsers block fetch('./data.json') over file:// origins due to CORS. Serve docs/portal/ over HTTP locally with: "
        )
      );
      banner.appendChild(el("code", "", "python3 -m http.server --directory docs/portal 8000"));
      banner.appendChild(el("span", "", " and open http://127.0.0.1:8000/"));
    } else {
      banner.appendChild(el("span", "", String(err && err.message ? err.message : err)));
    }
  }

  function operationMatches(op, bridge) {
    const f = state.filters;
    if (f.status !== "all" && op.status !== f.status) return false;
    if (f.plane !== "all" && op.plane !== f.plane) return false;
    if (f.search) {
      const q = f.search;
      const hay = [
        bridge.bridgeId,
        bridge.displayName,
        bridge.sourceService,
        bridge.canonicalSlugs.join(" "),
        bridge.terraformModules.join(" "),
        op.operation,
        op.subService,
        op.gcpMapping,
        op.notes || "",
        op.remediation || "",
      ]
        .join(" ")
        .toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  }

  function bridgeMatches(bridge) {
    const f = state.filters;
    if (f.tier !== "all" && bridge.tier !== f.tier) return false;
    if (f.cloud !== "all" && bridge.sourceCloud !== f.cloud) return false;
    if (f.auth !== "all") {
      const supported = (bridge.authModes && bridge.authModes.supportedModes) || [];
      if (!supported.includes(f.auth)) return false;
    }

    const matchingOps = bridge.operations.filter(function (op) {
      return operationMatches(op, bridge);
    });
    if (matchingOps.length > 0) return true;

    if (f.status === "all" && f.plane === "all" && f.search) {
      const metaHay = [
        bridge.bridgeId,
        bridge.displayName,
        bridge.sourceService,
        bridge.canonicalSlugs.join(" "),
        bridge.ports.join(" "),
        bridge.terraformModules.join(" "),
        bridge.envOverrides
          .map(function (e) {
            return e.variable + " " + e.sidecarDefaultValue;
          })
          .join(" "),
        bridge.wireProtocols
          .map(function (w) {
            return w.name + " " + w.transport;
          })
          .join(" "),
        JSON.stringify(bridge.sdkIdentifiers),
      ]
        .join(" ")
        .toLowerCase();
      return metaHay.includes(f.search);
    }

    return false;
  }

  function parseBridgeHash() {
    const h = window.location.hash || "";
    if (h.startsWith("#bridge=")) {
      try {
        return decodeURIComponent(h.slice("#bridge=".length));
      } catch (_err) {
        return null;
      }
    }
    return null;
  }

  function selectBridge(bridgeId, updateHash) {
    state.selectedBridgeId = bridgeId;
    if (updateHash && window.history && window.history.replaceState) {
      window.history.replaceState(null, "", "#bridge=" + encodeURIComponent(bridgeId));
    }
    renderAll();
  }

  function renderSlugGrid(visibleBridgeIds) {
    const grid = document.getElementById("canonical-slugs-grid");
    clearNode(grid);

    state.data.canonicalSlugs.forEach(function (entry) {
      const btn = el("button", "slug-chip");
      btn.type = "button";
      if (state.selectedBridgeId === entry.bridgeId) {
        btn.classList.add("active");
      }
      if (!visibleBridgeIds.has(entry.bridgeId)) {
        btn.style.opacity = "0.5";
      }

      const top = el("div", "slug-chip-top");
      top.appendChild(el("span", "slug-title", entry.slug));
      top.appendChild(makeBadge(entry.tier, entry.tier));
      btn.appendChild(top);

      const portsText = entry.ports
        .map(function (p) {
          return ":" + p;
        })
        .join(", ");
      btn.appendChild(
        el("div", "slug-meta", entry.sourceCloud + " | ports " + portsText + " | manifest: " + entry.bridgeId)
      );

      btn.addEventListener("click", function () {
        selectBridge(entry.bridgeId, true);
      });
      grid.appendChild(btn);
    });
  }

  function renderManifestList(filteredBridges) {
    const list = document.getElementById("manifest-list");
    clearNode(list);

    if (filteredBridges.length === 0) {
      list.appendChild(el("li", "muted-note", "No bridge manifests match the current filters."));
      return;
    }

    filteredBridges.forEach(function (bridge) {
      const li = el("li");
      const btn = el("button", "manifest-item-btn");
      btn.type = "button";
      if (bridge.bridgeId === state.selectedBridgeId) {
        btn.classList.add("active");
      }

      btn.appendChild(el("div", "manifest-item-title", bridge.bridgeId));
      const sub = el("div", "manifest-item-sub");
      sub.appendChild(makeBadge(bridge.tier, bridge.tier));
      sub.appendChild(makeBadge(bridge.sourceCloud, "neutral"));
      const matchedOps = bridge.operations.filter(function (op) {
        return operationMatches(op, bridge);
      }).length;
      sub.appendChild(
        el("span", "", matchedOps + "/" + bridge.operationCount + " ops")
      );
      btn.appendChild(sub);

      btn.addEventListener("click", function () {
        selectBridge(bridge.bridgeId, true);
      });
      li.appendChild(btn);
      list.appendChild(li);
    });
  }

  function renderDetail(bridge) {
    const container = document.getElementById("bridge-detail");
    clearNode(container);

    if (!bridge) {
      container.appendChild(
        el("p", "muted-note", "No matching bridge selected. Adjust filters or reset to inspect all 11 manifests.")
      );
      return;
    }

    const header = el("div", "panel-header");
    const titleWrap = el("div");
    titleWrap.appendChild(el("h2", "", bridge.displayName));
    titleWrap.appendChild(
      el(
        "p",
        "muted-note",
        "bridgeId: " +
          bridge.bridgeId +
          " | service: " +
          bridge.sourceService +
          " | slugs: " +
          bridge.canonicalSlugs.join(", ")
      )
    );
    header.appendChild(titleWrap);

    const badges = el("div", "status-legend");
    badges.style.marginTop = "0";
    badges.appendChild(makeBadge(bridge.tier, bridge.tier));
    badges.appendChild(makeBadge(bridge.sourceCloud, "neutral"));
    badges.appendChild(makeBadge(bridge.authModes.defaultMode, "neutral"));
    badges.appendChild(makeBadge("lifecycle:" + (bridge.lifecycleStatus || "active"), "neutral"));
    header.appendChild(badges);
    container.appendChild(header);

    const metaCards = el("div", "meta-cards");

    const tfCard = el("div", "meta-card");
    tfCard.appendChild(el("strong", "", "Terraform Modules & Specs"));
    tfCard.appendChild(el("div", "", "Modules: " + bridge.terraformModules.join(", ")));
    tfCard.appendChild(el("div", "", "Specs: " + bridge.specPaths.join(", ")));
    if (bridge.category0Target) {
      const c0 =
        typeof bridge.category0Target === "string"
          ? bridge.category0Target
          : bridge.category0Target.targetService + " (" + bridge.category0Target.guidePath + ")";
      tfCard.appendChild(el("div", "", "Category 0 Target: " + c0));
    }
    metaCards.appendChild(tfCard);

    const authCard = el("div", "meta-card");
    authCard.appendChild(el("strong", "", "Identity & 4-Layer Audit"));
    authCard.appendChild(
      el(
        "div",
        "",
        "Default: " +
          bridge.authModes.defaultMode +
          " (supported: " +
          bridge.authModes.supportedModes.join(", ") +
          ")"
      )
    );
    authCard.appendChild(
      el(
        "div",
        "",
        "Audit: " + bridge.authModes.auditSchemaVersion + " (" + bridge.authModes.defaultAuditProfile + ")"
      )
    );
    authCard.appendChild(el("div", "muted-note", bridge.authModes.callerVerificationMechanism));
    metaCards.appendChild(authCard);

    const gcpCard = el("div", "meta-card");
    gcpCard.appendChild(el("strong", "", "GCP Targets & Schema Mode"));
    gcpCard.appendChild(
      el(
        "div",
        "",
        "Default Data Mode: " +
          bridge.gcpTargets.defaultDataMode +
          " | Strict Envelope Opt-In: " +
          String(bridge.gcpTargets.strictEnvelopeOptIn)
      )
    );
    gcpCard.appendChild(
      el(
        "div",
        "",
        "Default Profile: " +
          bridge.gcpTargets.defaultProfile.name +
          " (" +
          bridge.gcpTargets.defaultProfile.gcpServices.join(", ") +
          ")"
      )
    );
    metaCards.appendChild(gcpCard);
    container.appendChild(metaCards);

    // Wire protocols & Env overrides
    const wireSec = el("div", "detail-section");
    wireSec.appendChild(el("h3", "", "Wire Protocols & Environment Overrides"));
    const wireTableWrap = el("div", "table-wrap");
    const wireTable = el("table");
    const wireHead = el("thead");
    const wireHr = el("tr");
    ["Protocol", "Cloud", "Transport", "Port", "Routing Match"].forEach(function (h) {
      wireHr.appendChild(el("th", "", h));
    });
    wireHead.appendChild(wireHr);
    wireTable.appendChild(wireHead);
    const wireBody = el("tbody");
    bridge.wireProtocols.forEach(function (wp) {
      const tr = el("tr");
      tr.appendChild(el("td", "", wp.name));
      tr.appendChild(el("td", "", wp.sourceCloud));
      tr.appendChild(el("td", "", wp.transport));
      tr.appendChild(el("td", "", ":" + wp.defaultSidecarPort));
      tr.appendChild(el("td", "", wp.routingMatch));
      wireBody.appendChild(tr);
    });
    wireTable.appendChild(wireBody);
    wireTableWrap.appendChild(wireTable);
    wireSec.appendChild(wireTableWrap);

    const envTableWrap = el("div", "table-wrap");
    envTableWrap.style.marginTop = "0.75rem";
    const envTable = el("table");
    const envHead = el("thead");
    const envHr = el("tr");
    ["Environment Variable", "Default Value", "Required", "Description"].forEach(function (h) {
      envHr.appendChild(el("th", "", h));
    });
    envHead.appendChild(envHr);
    envTable.appendChild(envHead);
    const envBody = el("tbody");
    bridge.envOverrides.forEach(function (ev) {
      const tr = el("tr");
      const varTd = el("td");
      varTd.appendChild(el("code", "", ev.variable));
      tr.appendChild(varTd);
      const valTd = el("td");
      valTd.appendChild(el("code", "", ev.sidecarDefaultValue));
      tr.appendChild(valTd);
      tr.appendChild(el("td", "", ev.required ? "yes" : "optional"));
      tr.appendChild(el("td", "", ev.description));
      envBody.appendChild(tr);
    });
    envTable.appendChild(envBody);
    envTableWrap.appendChild(envTable);
    wireSec.appendChild(envTableWrap);
    container.appendChild(wireSec);

    // 5-Language Stage 2 SDK matrix
    const sdkSec = el("div", "detail-section");
    sdkSec.appendChild(el("h3", "", "Stage 2 5-Language SDK Coordinates"));
    const sdkWrap = el("div", "table-wrap");
    const sdkTable = el("table");
    const sdkHead = el("thead");
    const sdkHr = el("tr");
    ["Language", "Stage 2 Package", "Escape Hatch", "Source Packages Detected"].forEach(function (h) {
      sdkHr.appendChild(el("th", "", h));
    });
    sdkHead.appendChild(sdkHr);
    sdkTable.appendChild(sdkHead);
    const sdkBody = el("tbody");
    ["python", "typescript", "java", "csharp", "go"].forEach(function (lang) {
      const spec = bridge.sdkIdentifiers[lang];
      const tr = el("tr");
      tr.appendChild(el("td", "", lang));
      const pkgTd = el("td");
      pkgTd.appendChild(el("code", "", spec.stage2WrapperPackage));
      tr.appendChild(pkgTd);
      const escTd = el("td");
      escTd.appendChild(el("code", "", spec.nativeEscapeHatchType));
      tr.appendChild(escTd);
      tr.appendChild(el("td", "", spec.packageNames.join(", ")));
      sdkBody.appendChild(tr);
    });
    sdkTable.appendChild(sdkBody);
    sdkWrap.appendChild(sdkTable);
    sdkSec.appendChild(sdkWrap);
    container.appendChild(sdkSec);

    // Operations matrix
    const opSec = el("div", "detail-section");
    const filteredOps = bridge.operations.filter(function (op) {
      return operationMatches(op, bridge);
    });
    const opsToShow = filteredOps.length > 0 ? filteredOps : bridge.operations;
    opSec.appendChild(
      el(
        "h3",
        "",
        "Operations Compatibility Matrix (" +
          opsToShow.length +
          " shown / " +
          bridge.operationCount +
          " total)"
      )
    );
    const opWrap = el("div", "table-wrap");
    const opTable = el("table");
    const opHead = el("thead");
    const opHr = el("tr");
    ["Operation", "Sub-Service", "Plane", "Status", "GCP Mapping & Notes"].forEach(function (h) {
      opHr.appendChild(el("th", "", h));
    });
    opHead.appendChild(opHr);
    opTable.appendChild(opHead);
    const opBody = el("tbody");
    opsToShow.forEach(function (op) {
      const tr = el("tr");
      const nameTd = el("td");
      nameTd.appendChild(el("code", "", op.operation));
      tr.appendChild(nameTd);
      tr.appendChild(el("td", "", op.subService));
      tr.appendChild(el("td", "", op.plane));
      const stTd = el("td");
      stTd.appendChild(makeBadge(op.status, op.status));
      tr.appendChild(stTd);
      const mapTd = el("td");
      mapTd.appendChild(el("div", "", op.gcpMapping));
      if (op.notes) {
        mapTd.appendChild(el("div", "muted-note", op.notes));
      }
      if (op.remediation) {
        mapTd.appendChild(el("div", "muted-note", "Remediation: " + op.remediation));
      }
      tr.appendChild(mapTd);
      opBody.appendChild(tr);
    });
    opTable.appendChild(opBody);
    opWrap.appendChild(opTable);
    opSec.appendChild(opWrap);
    container.appendChild(opSec);

    // Known Limitations & Scaling Alerts
    const limSec = el("div", "detail-section");
    limSec.appendChild(el("h3", "", "Known Limitations & Scaling Alerts"));
    bridge.knownLimitations.forEach(function (lim) {
      const card = el("div", "alert-item sev-" + lim.severity);
      card.appendChild(
        el("strong", "", "[" + lim.id + " | " + lim.severity + "] " + lim.summary)
      );
      card.appendChild(el("div", "", lim.detail));
      card.appendChild(el("div", "muted-note", "Mitigation: " + lim.mitigation));
      limSec.appendChild(card);
    });
    bridge.scalingAlerts.forEach(function (sa) {
      const card = el("div", "alert-item sev-" + sa.severity);
      card.appendChild(
        el("strong", "", "[" + sa.id + " | " + sa.severity + "] " + sa.title)
      );
      card.appendChild(el("div", "", "Quota/Limit: " + sa.gcpLimitOrQuota));
      card.appendChild(el("div", "muted-note", "Recommendation: " + sa.recommendation));
      limSec.appendChild(card);
    });
    container.appendChild(limSec);
  }

  function renderAll() {
    if (!state.data) return;

    const filteredBridges = state.data.bridges.filter(bridgeMatches);
    const visibleBridgeIds = new Set(
      filteredBridges.map(function (b) {
        return b.bridgeId;
      })
    );

    if (
      !state.selectedBridgeId ||
      !visibleBridgeIds.has(state.selectedBridgeId)
    ) {
      state.selectedBridgeId =
        filteredBridges.length > 0 ? filteredBridges[0].bridgeId : null;
    }

    const totalMatchingOps = filteredBridges.reduce(function (acc, b) {
      return (
        acc +
        b.operations.filter(function (op) {
          return operationMatches(op, b);
        }).length
      );
    }, 0);

    const summaryEl = document.getElementById("filter-result-summary");
    summaryEl.textContent =
      "Showing " +
      filteredBridges.length +
      " of " +
      state.data.summary.manifestCount +
      " manifests (" +
      totalMatchingOps +
      " matching operations across " +
      state.data.summary.totalOperations +
      " total)";

    renderSlugGrid(visibleBridgeIds);
    renderManifestList(filteredBridges);

    const activeBridge =
      filteredBridges.find(function (b) {
        return b.bridgeId === state.selectedBridgeId;
      }) || null;
    renderDetail(activeBridge);
  }

  function bindControls() {
    const searchEl = document.getElementById("search-input");
    const tierEl = document.getElementById("filter-tier");
    const cloudEl = document.getElementById("filter-cloud");
    const statusEl = document.getElementById("filter-status");
    const planeEl = document.getElementById("filter-plane");
    const authEl = document.getElementById("filter-auth");
    const resetEl = document.getElementById("reset-filters");

    searchEl.addEventListener("input", function () {
      state.filters.search = searchEl.value.trim().toLowerCase();
      renderAll();
    });
    tierEl.addEventListener("change", function () {
      state.filters.tier = tierEl.value;
      renderAll();
    });
    cloudEl.addEventListener("change", function () {
      state.filters.cloud = cloudEl.value;
      renderAll();
    });
    statusEl.addEventListener("change", function () {
      state.filters.status = statusEl.value;
      renderAll();
    });
    planeEl.addEventListener("change", function () {
      state.filters.plane = planeEl.value;
      renderAll();
    });
    authEl.addEventListener("change", function () {
      state.filters.auth = authEl.value;
      renderAll();
    });
    resetEl.addEventListener("click", function () {
      searchEl.value = "";
      tierEl.value = "all";
      cloudEl.value = "all";
      statusEl.value = "all";
      planeEl.value = "all";
      authEl.value = "all";
      state.filters = {
        search: "",
        tier: "all",
        cloud: "all",
        status: "all",
        plane: "all",
        auth: "all",
      };
      renderAll();
    });
  }

  function init() {
    bindControls();
    fetch("./data.json")
      .then(function (resp) {
        if (!resp.ok) {
          throw new Error("HTTP " + resp.status + " loading ./data.json");
        }
        return resp.json();
      })
      .then(function (data) {
        state.data = data;
        document.getElementById("kpi-manifests").textContent = String(
          data.summary.manifestCount
        );
        document.getElementById("kpi-slugs").textContent = String(
          data.summary.canonicalSlugCount
        );
        document.getElementById("kpi-ops").textContent = String(
          data.summary.totalOperations
        );

        const hashId = parseBridgeHash();
        const hasHashMatch =
          hashId &&
          data.bridges.some(function (b) {
            return b.bridgeId === hashId;
          });
        state.selectedBridgeId = hasHashMatch
          ? hashId
          : data.bridges.length > 0
          ? data.bridges[0].bridgeId
          : null;
        renderAll();
      })
      .catch(showLoadError);
  }

  document.addEventListener("DOMContentLoaded", init);
})();
"""


def validate_rendered_outputs(
    outputs: dict[str, str], manifests: list[dict[str, Any]]
) -> None:
    data_raw = outputs["data.json"]
    parsed = json.loads(data_raw)

    if ": NaN" in data_raw:
        raise ValueError("data.json contains forbidden ': NaN' literal")
    m_undef = UNDEFINED_JSON_PATTERN.search(data_raw)
    if m_undef:
        raise ValueError(f"data.json contains forbidden standalone 'undefined': {m_undef.group(0)!r}")

    portal_bridges = {b["bridgeId"]: b for b in parsed["bridges"]}
    manifest_ids = {m["bridgeId"] for m in manifests}
    if set(portal_bridges.keys()) != manifest_ids:
        raise ValueError(
            f"Portal bridgeIds {sorted(portal_bridges)} != manifests {sorted(manifest_ids)}"
        )
    for m in manifests:
        bid = m["bridgeId"]
        pb = portal_bridges[bid]
        if len(pb["operations"]) != len(m["operations"]) or pb["operationCount"] != len(m["operations"]):
            raise ValueError(f"Operation count mismatch for {bid}")

    index_html = outputs["index.html"]
    low_html = index_html.lower()
    for tag in ("<html", "<head", "<body"):
        if tag not in low_html:
            raise ValueError(f"index.html missing required tag {tag}")
    if TEMPLATE_PLACEHOLDER_PATTERN.search(index_html):
        raise ValueError("index.html contains unrendered {{...}} template placeholder")

    for fname, content in outputs.items():
        for label, pat in FORBIDDEN_PATTERNS:
            if pat.search(content):
                raise ValueError(f"Forbidden deprecated identifier {label!r} found in {fname}")
        m_stub = STUB_PATTERN.search(content)
        if m_stub:
            raise ValueError(f"Placeholder stub {m_stub.group(0)!r} found in {fname}")

    combined = "\n".join(outputs.values())
    for tok in REQUIRED_PORTAL_TOKENS:
        if tok not in combined:
            raise ValueError(f"Generated portal outputs missing required token {tok!r}")
    for slug in CANONICAL_ALL_15_BRIDGES:
        if slug not in combined:
            raise ValueError(f"Generated portal outputs missing canonical bridge slug {slug!r}")


def generate_outputs(manifests_dir: Path, repo_root: Path) -> dict[str, str]:
    manifests = load_and_validate_manifests(manifests_dir, repo_root)
    portal_data = build_portal_data(manifests)
    outputs: dict[str, str] = {
        "data.json": json.dumps(portal_data, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
        "index.html": render_index_html(),
        "styles.css": render_styles_css(),
        "app.js": render_app_js(),
    }
    validate_rendered_outputs(outputs, manifests)
    return outputs


def write_or_check(out_dir: Path, outputs: dict[str, str], check_only: bool) -> int:
    if check_only:
        if not out_dir.is_dir():
            print(f"ERROR: portal output directory missing: {out_dir}", file=sys.stderr)
            return 1
        diffs: list[str] = []
        for fname, expected in outputs.items():
            fpath = out_dir / fname
            if not fpath.is_file():
                diffs.append(f"missing {fpath}")
                continue
            actual = fpath.read_text(encoding="utf-8")
            if actual != expected:
                diffs.append(f"out-of-sync {fpath}")
        expected_names = set(outputs.keys())
        actual_names = {p.name for p in out_dir.iterdir()}
        unexpected = sorted(actual_names - expected_names)
        for u in unexpected:
            diffs.append(f"unexpected entry {out_dir / u}")
        if diffs:
            print("ERROR: docs/portal/ is out of sync with manifests/*.manifest.json:", file=sys.stderr)
            for d in diffs:
                print(f"  - {d}", file=sys.stderr)
            return 1
        print(f"OK: {out_dir} matches manifests/*.manifest.json byte-for-byte ({len(outputs)} files).")
        return 0

    out_dir.mkdir(parents=True, exist_ok=True)
    for fname, content in outputs.items():
        (out_dir / fname).write_text(content, encoding="utf-8")
    print(f"Generated {len(outputs)} portal files in {out_dir}.")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Deterministically generate docs/portal/ from manifests/*.manifest.json."
    )
    parser.add_argument(
        "--manifests-dir",
        default="manifests",
        help="Path to directory containing *.manifest.json files (default: manifests)",
    )
    parser.add_argument(
        "--out-dir",
        default="docs/portal",
        help="Output directory for generated portal assets (default: docs/portal)",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Verify generated output matches files on disk byte-for-byte without writing",
    )
    args = parser.parse_args(argv)

    repo_root = Path(__file__).resolve().parent.parent
    manifests_dir = Path(args.manifests_dir)
    if not manifests_dir.is_absolute():
        manifests_dir = (Path.cwd() / manifests_dir).resolve()
    out_dir = Path(args.out_dir)
    if not out_dir.is_absolute():
        out_dir = (Path.cwd() / out_dir).resolve()

    outputs = generate_outputs(manifests_dir, repo_root)
    return write_or_check(out_dir, outputs, args.check)


if __name__ == "__main__":
    raise SystemExit(main())
