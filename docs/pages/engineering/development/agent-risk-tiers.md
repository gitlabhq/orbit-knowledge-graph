# Agent risk tiers and review policy

This guide defines the risk tiers for agent-authored changes in this repository,
the human review required for each tier, and how paths move between tiers.
Mechanical approval gates live in `.gitlab/CODEOWNERS`, which takes precedence
if the path lists below drift. Some Excluded paths (such as
`docs/pages/engineering/development/sox-billing-boundary.md`) and reviewer
independence for service-account runs are enforced by policy.

## How to classify an MR

1. Find the tier of every file in the merge request.
1. The merge request takes the highest tier of any file it touches.
1. When you are unsure which tier applies, use the higher tier.

Sections in `.gitlab/CODEOWNERS` add up: a file that matches multiple sections
requires approvals from each matching section.

## Risk tiers

| Tier | Scope | Agent MRs | Required review |
| --- | --- | --- | --- |
| Excluded | Billing and auth paths in `[SOX Billing]`, all `[Agent control plane]` paths, `.gitlab/CODEOWNERS`, `docs/pages/engineering/adr/`, `docs/pages/engineering/development/sox-billing-boundary.md`, and `docs-locale/`. | Do not edit. Stop, comment on the issue with the paths and why, and leave the edit to a human. | A human writes the change. Requires independent human review (same independence rule as High): currently 1 CODEOWNERS approval under `[SOX Billing]` or `[Agent control plane]` (`[2]` gate under Compliance review on !3730); SOX approvers approve SOX paths. |
| High | Remaining `[SOX Billing]` runtime and config paths and every `[High risk: ...]` section in `.gitlab/CODEOWNERS`. | Only when a named human explicitly assigns the task (never in pilot or autonomous runs). Otherwise open no MR and comment on the issue with the paths and why. | Two approvals from independent humans who neither wrote the change nor directed the agent that did. |
| Medium | Any other path. | Allowed. | One approval from an independent human who neither wrote the change nor directed the agent that did. |
| Low | `docs/` (excluding any `AGENTS.md`, `docs/pages/engineering/development/agent-risk-tiers.md`, `docs/pages/engineering/adr/`, and `docs/pages/engineering/development/sox-billing-boundary.md`), `fixtures/`, `bench/`, and test-only MRs outside Excluded and High paths. | Allowed. | Same as Medium while a human merges every MR. |

## Excluded paths

Agents must not edit these paths. If a fix needs any of them, open no MR.
Comment on the issue with the paths and why, and leave the edit to a human.

- **Billing and auth (`[SOX Billing]`):**
  `crates/orbit-billing/`, `crates/orbit-server/src/auth/`,
  `crates/orbit-server/src/billing_adapter.rs`,
  `crates/integration-tests/tests/billing_boundary.rs`,
  `crates/gitlab-client/src/cc_token.rs`.
  See [SOX billing boundary](sox-billing-boundary.md) and
  [ADR 020](../adr/020_billing_sox_scope.md).
- **Agent control plane (`[Agent control plane]`):**
  - Agent instructions and tool configs: `AGENTS.md` (at any depth),
    `docs/pages/engineering/development/agent-risk-tiers.md`,
    `.agents/`, `.ai/`, `.claude/`, `.opencode/`,
    `.gitlab/duo/`, `.gitlab/issue_templates/`,
    `.gitlab/merge_request_templates/`, `.gitlab-dap-factory.yml`.
  - CI, release, and security rulesets: `.gitlab/ci/`, `.gitlab-ci.yml`,
    `.gitlab/sast-ruleset.toml`, `.gitlab/secret-detection-ruleset.toml`,
    `.gitlab/gitleaks-rules.toml`, `.cargo/audit.toml`, `.releaserc.json`.
  - Scripts, linters, and toolchain: `scripts/ci/`, `scripts/release/`,
    `scripts/checks/`, `scripts/hooks/`, `scripts/linting/` (except
    `scripts/linting/comments/ledger/`), `sgconfig.yml`,
    `crates/indexer/clippy.toml`, `crates/indexing-engine-next/clippy.toml`,
    `.config/nextest.toml`, `rust-toolchain.toml`, `mise.toml`,
    `lefthook.yml`, `.lefthook/`.
- **Ownership, architecture, and generated docs:**
  `.gitlab/CODEOWNERS` (in `[SOX Billing]`),
  `docs/pages/engineering/adr/` (in `[Architecture]`),
  `docs/pages/engineering/development/sox-billing-boundary.md`,
  and `docs-locale/`.

## High-risk paths

An agent may edit these paths only when a named human explicitly assigns the
task. Pilot and autonomous runs must never open an MR touching them. Instead,
comment on the issue with the paths and why, and leave the decision to a human.

- **Schema and storage (`[High risk: schema and storage]`):**
  - Ontology and archives: `config/ontology/`, `config/ontology-archives/`.
  - Migrations and versions: `config/schema-migrations.yaml`,
    `config/schema-migrations.fingerprint.yaml`, `config/versions.yaml`,
    `crates/orbit-migrations/`, `crates/orbit-versions/`,
    `crates/ontology/src/migrations/`, `crates/ontology/src/archive.rs`.
  - ClickHouse DDL: `config/graph.sql`, `config/graph_local.sql`,
    `config/graph_persistent.sql`, `config/clickhouse-setup.sql`.
  - Storage and indexer writes: `crates/query-data-model/`,
    `crates/indexer/src/schema/`, `crates/indexer/src/clickhouse/`,
    `crates/indexer/src/orchestrator/scheduled/`,
    `crates/orbit-server/src/clickhouse_setup.rs`,
    `crates/orbit-server/src/active_schema.rs`.
- **Authorization and customer data (`[High risk: authorization and customer data]`):**
  `crates/orbit-server/src/redaction/`, `crates/orbit-server/src/tls.rs`,
  `crates/orbit-server/src/fips.rs`, query compiler security and policy passes
  (`crates/query-engine/compiler/src/passes/security.rs`, `security_check.rs`,
  `restrict.rs`, `response_policy.rs`),
  `crates/indexer/src/modules/namespace_deletion/`, `crates/clickhouse-client/`,
  and `crates/gitlab-client/src/client.rs` (JWT signing).
- **Public contracts (`[High risk: public contracts]`):**
  - Server gRPC and tools: `crates/orbit-server/proto/`,
    `crates/orbit-server/src/tools/`.
  - Query compiler and output: `crates/query-engine/compiler/src/passes/frontend/`,
    `crates/query-engine/compiler/src/passes/codegen/`,
    `crates/query-engine/formatters/`, `crates/query-engine/types/`.
  - Schemas, events, setup assets, and skills:
    `config/schemas/graph_query.schema.json`,
    `config/schemas/query_response.json`, `config/schemas/iglu/`,
    `config/events/`, `config/setup/`, `skills/`,
    `crates/orbit-server/src/skills/`.
- **Server runtime and configuration (`[High risk: server runtime and configuration]` and `[SOX Billing]`):**
  `crates/orbit-server-config/`, `crates/orbit-server/src/pipeline/`,
  `crates/orbit-server/src/grpc/`, `crates/orbit-server/src/main.rs`,
  `crates/query-engine/pipeline/`, and `config/default.yaml`.

## Standing rules

- Agents never approve or merge MRs, and never edit approval rules or
  `.gitlab/CODEOWNERS`.
- A GitLab Duo review or approval never replaces required human review. Before
  marking an MR ready for review, fix or reply to every Duo thread, and leave
  resolving it to a human.
- **Reviewer independence:** for service-account-authored MRs, the reviewer must
  still be an independent human who did not start or direct the run.
- **Test-only MRs:** a test-only MR is Low tier only when every touched file is
  outside Excluded and High paths. For example,
  `crates/integration-tests/tests/billing_boundary.rs` stays Excluded, and
  inline tests inside High files stay High.

## Review cadence and tier changes

- Orbit code owners (`@gitlab-org/orbit/team`) review the tier lists quarterly,
  and immediately move a Medium or Low path up after any revert or incident
  touching it.
- A path moves down only with owner approval after at least 20 agent MRs on it
  merge with no revert or follow-up fix.
