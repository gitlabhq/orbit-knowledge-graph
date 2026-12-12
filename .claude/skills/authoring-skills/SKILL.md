---
name: authoring-skills
description: Author a new agent skill or improve an existing one - write the SKILL.md frontmatter and description, structure the body, and fix skills that under- or over-trigger. Also covers writing or trimming AGENTS.md / CLAUDE.md project instruction files. Use when asked to create/write a skill, make a SKILL.md, improve/refactor a skill, fix a skill's description, or write, restructure, or shorten an AGENTS.md or CLAUDE.md.
version: 0.10.0
license: MIT
category: Meta / Authoring
compatibility: opencode
metadata:
  audience: skill-authors
  workflow: local
---

# Authoring Skills

Write or improve a skill so it triggers reliably and earns its place in context.
Grounded in Anthropic's skill guidance; the target project's conventions win.
A skill is a **folder**: `SKILL.md` plus optional `references/`, `scripts/`,
`assets/`. For gitlab-org/ai/skills: [references/gitlab-skills-repo.md](references/gitlab-skills-repo.md).

## When to use

- Turning a repeatable workflow, tool/API reference, verification procedure, or
  review checklist into a reusable skill.
- A skill under-triggers or over-triggers — usually a `description` problem.
- A `SKILL.md` has grown unwieldy and needs splitting into `references/`.
- Writing or trimming an `AGENTS.md` / `CLAUDE.md`: the same principles apply
  with a different cost model; see
  [references/instruction-files.md](references/instruction-files.md).

Not for one-offs (write a note) or things the model already does well.

## Step 0 — Is a skill the right vessel?

1. **One job?** Split skills that straddle categories
   ([references/skill-types.md](references/skill-types.md) has the taxonomy).
2. **Does it push the model off its defaults?** If not, write nothing.
3. **Needed in every session?** Put repo conventions in `AGENTS.md` /
   `CLAUDE.md` instead ([references/instruction-files.md](references/instruction-files.md)).

## Step 1 — Write the description first (the discovery trigger)

The agent scans every skill's `description` to decide "is there a skill for this
request?" It is **not a summary — it is a description of *when to trigger*.**
Open with what the skill does in the verbs users type, then `Use when…` with the
situations; add a "do not use for…" boundary if a sibling could match. Hard
limits (length, point of view, characters) and worked before/after examples:
[references/descriptions.md](references/descriptions.md).

## Step 2 — Choose the body shape

Pick the smallest archetype that fits; grow it later:

| Archetype | Use for | Example (gitlab-org/ai/skills) |
|---|---|---|
| **Inline technique** (<80 lines) | One self-contained procedure | `write-large-file` |
| **Phase / reference-table workflow** | Multi-step process, each step with depth | `gitlab-babysit-mr` |
| **Deep reference + guardrails** | Tool/API with many footguns | `glab` |

Match instruction tightness to fragility: exact commands for fragile steps,
heuristics where many approaches work
([degrees of freedom](references/body-patterns.md)).

## Step 3 — Write the body

1. Open with one or two sentences on what the skill does and assumes.
2. **Lead with the gotchas** — what the agent gets wrong by default. Prefer
   concrete "X is actually Y" facts over generic advice.
3. **Don't railroad.** Give facts and constraints, not a rigid transcript, unless
   order matters (destructive/safety steps).
4. **Be concrete and decisive.** One default plus an escape hatch, not a menu;
   input/output examples; one term per concept; critical rules near the top;
   checkable wording instead of "validate properly". Details:
   [references/body-patterns.md](references/body-patterns.md).
5. **Store scripts; let the agent compose.** Ship helpers for boilerplate, say
   whether to *run* or *read* each one, list dependencies, use paths relative to
   the skill root. Script design and Linux/macOS portability (bash 3.2, BSD tools):
   [references/scripts.md](references/scripts.md).
6. Many discrete do/don't facts? End with an **Agent Guidelines** list.
7. **Touches GitLab?** Read [references/gitlab-access.md](references/gitlab-access.md)
   and add its `## GitLab access` section; write GitLab steps as outcomes.
8. **End with `## Contributing Improvements`** for any skill in a repo (omit
   only for personal/local ones): [template](references/contributing-improvements.md).
   In gitlab-org/ai/skills, `validate_content_quality.py` warns when it is missing.

## Step 4 — Progressive disclosure: inline vs bundled

Keep `SKILL.md` to always-needed essentials. Budgets: root `AGENTS.md` ~100–150,
nested ~200, `SKILL.md` 150 (target 100), `references/*.md` ~300; enforce with a
failing check plus a ratchet file ([example](references/gitlab-skills-repo.md)).
Over budget: trim first, then split. Push depth into on-demand files:

- **`references/<topic>.md`** when a section serves only a sub-case or the body
  nears the length budget. Heading useful only to some invocations → reference;
  every time → inline.
- **`scripts/`** for deterministic steps; **`assets/`** for output templates.
- Link every reference directly from `SKILL.md`; layout rules (one level deep,
  contents lists, file naming) are in
  [references/body-patterns.md](references/body-patterns.md#file-layout).

## Step 5 — Frontmatter

Required: `name` (kebab-case, equals the directory name), `description`. Many
projects also require `version`, `license`; follow the target project
(gitlab-org/ai/skills: `references/gitlab-skills-repo.md`). Optional:
`compatibility`, `metadata.*`. Details: [references/frontmatter.md](references/frontmatter.md);
skeleton: [assets/SKILL.template.md](assets/SKILL.template.md).

## Step 6 — Verify before shipping

Test the skill, not just the text, with any harness or by hand
([references/testing.md](references/testing.md): metrics, symptom-to-fix table).

1. **Trigger test:** prompts that should fire it (obvious *and* paraphrased) and
   prompts that should not; predict from the `description` alone, adjust.
2. **Cold-read test:** could an agent with no prior context follow the body
   without guessing at paths or commands? Resolve every relative path.
3. **Real-task test:** run representative tasks with and without the skill;
   write only what closes the observed gap; fix what the agent actually got wrong.
4. **Contributing Improvements:** present and names the right source repo (Step 3).

## Improving an existing skill

Diagnose the symptom, make the smallest fix, and capture the failure as a
gotcha so it can't recur:

- **Under-triggers** → add the literal trigger phrases to the description.
- **Over-triggers** → add a "do not use for…" boundary.
- **Fires but underperforms** → missing gotcha or railroading; if rules are
  ignored, move them up, make them checkable, or enforce with a script.
- **Too long** → trim, then move sub-case sections into `references/`.
- **Touches GitLab** → follow [references/gitlab-access.md](references/gitlab-access.md)
  (add its `## GitLab access` section; convert only steps you touch).

## Anti-patterns

- **Stating the obvious** — restating model defaults costs context, adds nothing.
- **Straddling categories** — one skill, one job.
- **Description-as-summary** — omits trigger words; the skill never fires.
- **Railroading** — a rigid transcript breaks when reality differs.
- **Boilerplate in prose** — ship a script. **Premature `references/`** — split
  only when big enough.
- **Time-sensitive prose** — keep the current method; collapse legacy behaviour.
- **Environment specifics** (paths, IDs) baked in — use config and ask once.

## Contributing Improvements

Maintained in [`gitlab-org/ai/skills`](https://gitlab.com/gitlab-org/ai/skills).
If guidance here is **inaccurate or outdated**, confirm with the user, then open
a focused MR there (one fix per MR).
