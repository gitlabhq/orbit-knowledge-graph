# docs-write and docs-review flows

Two GitLab Duo custom flows for this project's user docs.
How they work and how they were tested: [docs-write flow](../../../../docs/pages/engineering/development/docs-write-flow.md).
Plan: [#1494](https://gitlab.com/gitlab-org/orbit/knowledge-graph/-/work_items/1494).

- `docs-write.yml` drafts a docs MR for a feature MR, fixes failed docs jobs and review threads, and hands it off.
- `docs-review.yml` reviews a docs MR head and posts threads. It never pushes.

Both fetch their logic at runtime from the `docs-write` and `docs-review` skills in
[`team/skills`](https://gitlab.com/gitlab-org/orbit/team/skills).
The YAML here is the reviewable copy; the AI Catalog item is what runs.
After a change here, update the catalog item from the file, then this table.

## Settings

| Setting | Value |
|---|---|
| `SKILLS_REF` (both) | `7ebff51c286cf0775cf550d5940476a1e17e5e24`, `team/skills` MR 55 (`docs/MEMORY.md` and `lints.json`) |
| `MODE` (both) | `full`. `shadow` logs the decision and writes nothing. |
| `FLOW_USER` (docs-write) | `44621578`, `ai-docs-write-gitlab-org_510eee` |
| `REVIEW_USER` (docs-write) | `45034278`, `ai-docs-review-gitlab-org` |
| `DOCS_REVIEWERS` (docs-write) | `23501095`, the user ID of `z_painter`, the technical writer added as reviewer at handoff |
| `FLOW_USER` (docs-review) | `45034278`, `ai-docs-review-gitlab-org` |
| `WRITE_USER` (docs-review) | `ai-docs-write-gitlab-org_510eee` |
| `MIN_IMPORTANCE` (docs-review) | `4`: post importance 4 and 5, and blockers |
| `REVIEW_PATHS` (docs-review) | `docs/docs-gitlab-com/,docs/navigation.yaml`. Add `docs/pages/engineering/` for a light review of engineering pages: claims against the code, links and anchors, and missing runbook steps only. |
| Catalog item `docs-write` | 1020976, private. Triggers: **Mention**, and **Merge request** created and marked ready. |
| Catalog item `docs-review` | 1021372, private. Triggers: **Mention** and **Assign reviewer**. |

Both service accounts need the Reporter role in `team/skills`, or every run ends in setup.
`FLOW_USER` names the account because, under composite identity, `GET /user` returns the person who started the run.

## How a chain runs

1. A feature MR is created or marked ready, or a person mentions `@ai-docs-write-gitlab-org_510eee` on it.
1. docs-write runs a script gate. Most MRs end here, with no model call.
1. Otherwise a writer agent writes the change, `check.py` gates it, and the flow pushes a draft docs MR labeled `~"docs-factory"`.
1. docs-write mentions docs-review in one note per pushed head, and the run ends.
   A flow's mention starts the other flow as a child workflow (`ai_flow_trigger_chaining`).
   GitLab drops a reviewer request that a flow makes (seen in the first live run), and starts no flow for a pipeline from a flow's push, so docs-write mentions docs-review.
1. docs-review waits up to 840 seconds for the pipeline, then posts findings as threads and one summary,
   or, on a failed docs job, one note that asks docs-write to fix CI. Either way it mentions docs-write.
1. docs-write fixes the failed docs job or the trusted threads in one fix cycle, pushes, and mentions docs-review again.
   At most three fix cycles per docs MR, which fits the GitLab chain depth limit of 10.
1. When CI is green, the head has a review, and only decision threads or threads the flow does not take are open,
   docs-write marks the MR ready, assigns the feature MR author, adds them and `DOCS_REVIEWERS` as reviewers, and posts a handoff note.
   A person always merges.

## Guardrails

- Every agent has a shell with the run's `GITLAB_TOKEN`, which has the scope of the person who started the run.
- Scripts, not prompts, enforce the docs-only push, thread intake from trusted authors, and that the flow never resolves a **Needs reviewer decision** thread.
- docs-review discards any edit before it posts, and neutralizes finding text.
- Both flows end in setup on fork MRs and on MRs with `~"docs-factory::skip"`.
- Never add `.docs-write/` to `.gitignore`: the flows' `read_file` steps read route files there.
- Residual risk: a prompt injection in a diff, the code, or a trusted thread could make an agent use the token before a check runs.

## Drift and merge order

- **Drift:** with the docs-write **Pipeline** trigger on, a green pipeline on a feature MR with a docs MR
  checks whether the feature MR head moved since the last docs update. On drift, the writer updates the docs MR
  with new commits and posts one drift note per head. After the feature MR merges, it posts that the docs match.
- **Merge order:** `docs-write-merge-order-check` fails on a docs MR while any feature MR it covers is unmerged,
  so docs never merge before the code. Retry the job after the feature MR merges.
  Both flows treat this one failure as expected. They match the job by name, so don't rename it.

## Validate

From a `team/skills` checkout, with PyYAML and `jsonschema` (without `jsonschema`, the schema check is skipped):

```shell
python3 skills/docs-write/scripts/validate_flow.py \
  <orbit>/.gitlab/duo/catalog/flows/docs-write.yml \
  <orbit>/.gitlab/duo/catalog/flows/docs-review.yml
```

It checks the 40 KiB catalog limit, the schema, routes, and toolsets.

## Triggers to add later

Both flows are set up in this project. To set one up again, for example after it was disabled,
follow the [earlier setup steps](https://gitlab.com/gitlab-org/orbit/knowledge-graph/-/blob/a371e3914843/.gitlab/duo/catalog/flows/README.md#set-up).

Add each in a reviewed MR here first, then update the trigger rows in the settings table:

- **Pipeline** for docs-review, to review docs MRs that people push.
- **Pipeline** for docs-write, to update docs when a feature MR changes or merges (drift).

## Trigger filters

Filters for the live trigger and the ones to add later (`eventTypes`: 3 is Pipeline, 6 is Merge request, 4 is Marked ready, which takes no filter):

| Trigger | Filter |
|---|---|
| docs-write **Pipeline** | `object_attributes.status` in `success`; `object_attributes.source` in `merge_request_event`, `push` |
| docs-review **Pipeline** | `object_attributes.status` in `success`, `failed`; `object_attributes.source` in `merge_request_event` |
| docs-write **Merge request**, live | `action` in `created` |

- Flow sessions run as pipelines. The source rule keeps their pipelines out, and branch pipelines have no MR to review.
- docs-review needs `failed`: a docs MR fails on the merge-order job until its feature MRs merge.
- Add a **Pipeline** trigger only while `SKILLS_REF` points at skills that read pipeline goals, as `7ebff51c` does. Older skills fail on every pipeline.
- Each run costs about 100 seconds of runner time, even when the gate ends it.
- On **Merge request** events, the docs MR the flow opens starts it again. The gate ends that run: it skips drafts, `docs-write/` branches, MRs with the docs-write marker, `~documentation`, and `~"docs-factory::skip"`. A draft feature MR runs when it is marked ready.
- A mention right after a feature MR is created can race the automatic run. That wastes one writer call but opens no second docs MR.

## Turn it off

- Turn off a trigger in **AI** > **Automations**.
  Disabling a flow in **AI** > **Flows** also deletes its service account and triggers.
- Turn off both flows together. docs-write hands off only after a docs-review summary, so with docs-review off its docs MRs stay in draft.
- To skip one MR, add `~"docs-factory::skip"`.
