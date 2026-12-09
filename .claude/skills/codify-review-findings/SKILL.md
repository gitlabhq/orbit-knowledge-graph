---
name: codify-review-findings
description: >-
  Distill review findings, stepback refactors, and recurring Rust bugs in
  crates/indexing-engine-next into deterministic clippy, ast-grep, or
  architecture rules and concise crate AGENTS.md patterns after an MR or
  implementation run. Use after a human review, agent review, or stepback
  refactor on indexing-engine-next so the same finding does not repeat.
version: 1.0.0
---

# Codify review findings

Turn each real design or review finding into a permanent, low-cost guardrail.
Prefer deterministic checks over prose so agents fail fast locally before pushing.

## When to run

Run after any of these events:
1. A stepback refactor removed a structural seam or adapter leak.
2. A human or agent MR review caught a real bug or anti-pattern.
3. A test or production fault exposed a missing contract invariant.

## Steps

### 1. Harvest findings

Collect the real fixes from the run:
- Read `git diff <base>...HEAD`, MR discussion notes, or the agent review report.
- Drop one-off typos, style nits, or single-site logic bugs that do not generalize.
- Group what remains into concrete failure modes, such as wall clocks in `engine/`, stateful adapter locks, `try_join_all` on batch settlement, or cross-layer imports.

### 2. Classify each failure mode on the enforcement ladder

Pick the highest rung that fits without false positives:

| Rung | Mechanism | Use when |
| --- | --- | --- |
| 1 | Compiler, types, or `clippy` | Parse-time types, visibility, or crate-level `clippy` lints (`FromStr`, `NonZeroDuration`, `too_many_lines`) can eliminate the invalid state. Agents propose `clippy.toml` edits on the issue (Excluded path). |
| 2 | Deterministic `ast-grep` rule | The violation has a clear syntax signature (forbidden import, banned API, wrong mutex, vague name, deep nesting, term leak). Propose new rules under `scripts/linting/indexing-engine-next/rules/` (Excluded path) with tests in `rule-tests/` on the issue for a human to land. |
| 3 | Architecture or contract test | The invariant is structural or behavioral across adapters (exhaustive module registry, `AGENTS.md` line cap, moved-task publish, shutdown mid-linger, poison header termination). Add it to `tests/architecture.rs` or `tests/nats_containers/contracts.rs`. |
| 4 | Crate `AGENTS.md` or `.gitlab/duo/mr-review-instructions.yaml` | The rule needs design judgment that static checks cannot express (tests that still pass when behavior breaks, guards hiding faults, keeping ports thin). Both paths are Excluded: agents propose the edit on the issue instead of editing them directly. |

### 3. Apply and verify

1. **Wire every new check locally first:**
   - Never add a CI-only rule that surprises agents after pushing. Wire new checks into `mise run engine:verify` and `lefthook.yml` so they run from turn 0 (agents propose `mise.toml` and `lefthook.yml` updates on the issue, since both are Excluded).
2. **Guard against lint distortion:**
   - Confirm the new check catches the original failing snippet before committing.
   - Confirm it does not distort clean code into worse abstractions (for example, macro-expanded complexity counts forcing flat `tokio::select!` loops into boolean helper plumbing). If a rule makes clean code uglier, narrow or replace the rule instead of twisting the code.
3. **Keep `AGENTS.md` minimal and sync Duo review rules:**
   - Never edit `AGENTS.md` (or a `README.md`) to document a feature, symbol list, or design choice; edit it only when a hard rule of working on the crate changed.
   - Keep each bullet to 2 to 4 short sentences (under 25 words per sentence) and stay within the 60-line cap.
   - When a finding graduates to Rung 1, 2, or 3, delete redundant prose from `AGENTS.md` and keep `.gitlab/duo/mr-review-instructions.yaml` focused on what linters cannot catch. Agents propose edits to both Excluded files on the issue rather than editing them directly.
4. **Run the full local gate:**
   - Run `mise run engine:verify` and confirm `ast-grep`, `prose_lint.py`, `clippy`, and `tests/architecture.rs` all pass.

### 4. Report the delta

Summarize in three lines:
- What failure mode was codified.
- Which rung it landed on and the file path.
- What command proved it catches the failure without distorting clean code.
