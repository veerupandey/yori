# Yori Development Rules

- **Lean harness:** Yori is a thin, truthful personal-assistant surface on top of Kageha's HTTP API. Never add brittle regex intent routers, vendor-specific booking parsers, or duplicated agent logic. Put task workflows in Kageha skills.
- **Single source of safety truth:** Every proactive outbound message must pass through `src/outbound_gate.rs` (quiet hours, rolling 3/hr per-channel cap, staleness & missed-reminder honesty). Never send directly around the gate.
- **Pure Kageha HTTP boundary:** Yori never reads Kageha's internal SQLite database or credential vault. All agent execution, memory, owner profile, schedules, and approvals go over Kageha's HTTP API.
- **Hybrid single-owner & hub cleanliness:** Every table carries `tenant_id` (default `"default"`). Single-owner local startup must remain zero-ceremony.
- **Honest delivery reporting:** Never claim an external action, reminder, or delivery succeeded unless backed by a channel or Kageha receipt.
