---
name: codify-review-findings
description: >-
  Distill review findings, stepback refactors, and recurring Rust bugs into
  deterministic clippy, ast-grep, or architecture rules and concise crate
  AGENTS.md patterns after an MR or implementation run. Use after a human
  review, agent review, or stepback refactor so the same finding does not
  repeat.
version: 1.0.0
---

# Codify review findings

Turn each real design or review finding into a permanent, low-cost guardrail.
Prefer deterministic checks over prose so agents fail fast without burning context.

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
| 1 | Compiler, types, or `clippy` | Parse-time types, visibility, or crate-level `clippy` lints (`FromStr`, `NonZeroDuration`, `too_many_lines`) can eliminate the invalid state. |
| 2 | Deterministic `ast-grep` rule | The violation has a clear syntax signature (forbidden import, banned API, wrong mutex, vague name, term leak). Add it under `scripts/linting/indexing-engine-next/rules/` with tests in `rule-tests/`. |
| 3 | Architecture or contract test | The invariant is structural or behavioral across adapters (exhaustive module registry, `AGENTS.md` line cap, moved-task publish, shutdown mid-linger, poison header termination). Add it to `tests/architecture.rs` or `tests/nats_containers/contracts.rs`. |
| 4 | Crate `AGENTS.md` pattern | The rule needs design judgment that static checks cannot express (pull state machines over generic callbacks, keeping ports thin). |

### 3. Apply and verify

1. For an `ast-grep` rule:
   - Write the rule YAML and its `valid` and `invalid` cases in `rule-tests/`.
   - Run `mise run lint:logs` (or `mise run lint:engine`) to confirm every rule test passes and the codebase is clean.
2. For an `AGENTS.md` update:
   - Keep each rule to 2 to 4 short sentences (under 25 words per sentence) and stay within the 60-line cap.
   - Condense or merge as the file grows, and delete prose once a Rung 1 or Rung 2 check replaces it.
   - Run `mise run engine:verify` to confirm `prose_lint.py` and `tests/architecture.rs` pass.
3. Confirm the new check catches the original failing snippet before committing.

### 4. Report the delta

Summarize in three lines:
- What failure mode was codified.
- Which rung it landed on and the file path.
- What command proved it catches the failure and passes on current code.
