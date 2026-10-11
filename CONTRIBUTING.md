# Contributing to Yori

Thank you for your interest in contributing to **Yori**.

## Core Standards

- **Keep the harness lean.** Yori is a thin, truthful personal-assistant runtime over Kageha's HTTP API. Put task-specific workflows in Kageha skills rather than hardcoding domain parsers or regex intent routers into Yori.
- **Respect the Outbound Policy Gate.** Every proactive outbound message must go through `src/outbound_gate.rs` so quiet hours, rolling caps, deduplication, and staleness rules stay consistent across all channels.
- **Preserve hybrid tenancy.** Every database table carries `tenant_id` (default `"default"`). Local single-owner setup must remain zero-ceremony.
- **Never commit secrets or real user fixtures.** Use synthetic data in all tests and examples.

## Submitting Changes

1. Run formatting, lints, and tests locally:
   ```bash
   npm --prefix web run build
   cargo fmt --check
   cargo clippy --all-targets
   cargo test
   ```
2. Keep pull requests focused on a single concern with tests covering new behavior or bug fixes.
