---
trigger: glob
globs:
  - bridges/internal/**
  - bridges/pkg/querycore/**
  - sdks/**
  - conformance/vectors/**
---

# Tier-A Parity Workspace Rule

Obey the Two-Mode Tier-A Parity Protocol (`v2`) and repository constitution when editing bridges, `querycore`, Stage 2 SDKs, or golden vectors:

- Parity workflow (`wasm_kernel_backed` vs `native_6way_sync`): [../../AGENTS.md](../../AGENTS.md)
- Constitutional invariants & anti-reward-hacking rules: [../../GEMINI.md](../../GEMINI.md)
- Machine-readable registry: [../../manifests/tier-a-parity.json](../../manifests/tier-a-parity.json)
