# Orbit-next branch rebuild

Orbit-next runs only images built from the protected `orbit-next` branch
(ADR 026). Its web servers hold production secrets, so every change on the
branch has the review it would need to merge to `main`.

A scheduled job, `orbit-next-rebuild`, runs `rebuild.sh`:

1. Create the branch fresh from the current `main`.
1. Merge each open merge request that targets `main`, has the `orbit-next`
   label, and shows as approved: every required approval, code owners
   included, with at least one approver other than the author. It merges the
   approved commit: the commit that was current from the first to the last
   approval. Commits added after the approvals wait until the merge request
   is approved again. A merge request with a push between its approvals is
   left out.
1. Leave out a merge request that conflicts, and comment on it once per
   commit.
1. Leave out a second merge request that changes the schema, and comment on
   it. A merge request changes the schema when it changes the `schema` version
   in `config/versions.yaml` or the generated `config/graph.sql` or
   `config/graph_persistent.sql`. The schema merge request already on the
   branch keeps its place.
1. Leave out a schema commit whose schema version orbit-next already ran with
   other tables, and comment on it. Orbit-next migrates forward only, so a
   table change needs a new version. The `Orbit-Next-Schemas` trailer records
   each version orbit-next ran and its tables. When the schema merge request
   already on the branch gets such a commit, it stays at the commit it had.
1. Force-push the result to `orbit-next`, with trailers that record the `main`
   commit, the merge requests, the schema merge request, and the schema
   versions orbit-next ran.

The job pushes when the merge requests or their approved commits change. When
only `main` moved, it waits until the last build is
`ORBIT_NEXT_MAIN_INTERVAL_HOURS` old.

A push to `orbit-next` starts a pipeline only while the branch is protected.
That pipeline builds and signs `gkg:orbit-next-<commit>`, with billing
enforcement on and `GKG_VERSION` set to the same `orbit-next-<commit>`, so each
image has its own NATS streams and consumers.

Orbit-next runs merge requests that have not merged, so its image builds read
only the registry build cache that `main` and release builds share. They get no
sccache bucket key and push no registry cache (`SHARED_CACHE_WRITE=false`).

## Setup

1. Create the `orbit-next` label.
1. Protect the `orbit-next` branch: allow only the automation bot to push and
   merge, and allow force push.
1. Add a protected container tag rule for `orbit-next-*`.
1. Create a pipeline schedule on the default branch, every 30 minutes, with the
   variable `SCHEDULE_ONLY=orbit-next-rebuild`.

To rehearse without changes, add `DRY_RUN=true` to the schedule and run it.
The job log lists every decision.

## Variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `ORBIT_NEXT_BRANCH` | `orbit-next` | Branch to rebuild and build images from. |
| `ORBIT_NEXT_LABEL` | `orbit-next` | Label that puts a merge request on orbit-next. |
| `ORBIT_NEXT_MAIN_INTERVAL_HOURS` | `4` | Least time between builds when only `main` moved. |
| `DRY_RUN` | `false` in the job | `true` logs the decisions without commenting or pushing. |

## Tests

`mise run test:scripts` runs `rebuild_test.sh`, which rebuilds a local
repository against a stubbed `glab` and checks the branch, its trailers, and
the comments.
