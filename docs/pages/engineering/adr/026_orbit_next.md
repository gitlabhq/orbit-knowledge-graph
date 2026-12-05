---
title: "Orbit ADR 026: An orbit-next stage on production data"
creation-date: "2026-12-01"
authors: [ "@veberechi" ]
toc_hide: true
---

## Status

Proposed.

This ADR builds on [ADR 025](025_orbit_gateway.md), which put the Orbit Gateway in front of the Orbit web servers.
It adds the first routing decision the Gateway makes.

## Date

2026-12-01

## Context

Some Orbit changes can only be judged on production data:

- Schema changes, which change the graph tables and need a rebuild.
- Indexer changes, whose effect depends on the shape and size of real namespaces.
- Query changes, whose speed depends on the size of the graph.

Staging has little data and almost no traffic.
Today the first time such a change meets production data is when it ships to every GitLab.com user.

A feature flag does not cover these changes.
A flag can switch behavior inside one version, but a schema change is a new version: the binary carries one schema version, and the dispatcher migrates the graph database to it on startup.
Running two schema versions against one graph database would mean the production indexer runs the change.

Testing on production data needs a second Orbit deployment with its own graph database, and a way to send chosen users to it.
Before ADR 025, only a change in the GitLab monolith could choose which Orbit server gets a request.
The Orbit Gateway now owns that choice.

## Decision

**We run an orbit-next stage: a second Orbit deployment that indexes the production datalake into its own graph database.
The Orbit Gateway sends requests from GitLab team members to orbit-next, and every other request to production.**

Orbit-next is not the GitLab.com canary stage, which serves Rails; see "Route through the GitLab.com canary stage" below.

### Overview

```mermaid
flowchart LR
    accTitle: The orbit-next stage
    accDescr: Rails signs a token for each request. The Orbit Gateway reads the team-member claim without checking the signature and sends team members to orbit-next and everyone else to stable. Each stage checks the token and has its own graph database on its own ClickHouse service, its own NATS, and its own object storage prefix. Orbit-next's NATS mirrors Siphon's stream from stable's NATS. Both stages read the shared datalake, Gitaly, and the Rails internal API, and send billing events to the shared collector.
    R[GitLab Rails] -->|token| G[Orbit Gateway]
    G -->|other users| SW
    G -->|team members| CW
    subgraph Stable
        SW[Web servers] --> SCH[(Graph database)]
        SI[Indexers and dispatcher] --> SCH
        SI --> SKV[(NATS)]
        SI --> SOS[(Object storage prefix)]
    end
    subgraph Orbit-next
        CW[Web servers] --> CCH[(Graph database)]
        CI[Indexers and dispatcher] --> CCH
        CI --> CKV[(NATS)]
        CI --> COS[(Object storage prefix)]
    end
    DL[(Datalake)] --> SI
    DL -->|capped| CI
    GIT[(Gitaly and Rails internal API)] --> SI
    GIT -->|allowlist only| CI
    SKV -->|Siphon stream (mirror)| CKV
    SW --> B[Billing collector]
    CW --> B
```

### What orbit-next is

Orbit-next is a full Orbit deployment in the existing Orbit clusters, staging and then production, not a separate environment:

- Its own web servers, indexers, and dispatcher.
- Its own graph database, on its own ClickHouse service, so rebuilds and orbit-next queries cannot take ClickHouse CPU or memory from production.
  On first start, the dispatcher finds no schema version and builds the graph from the production datalake, like a fresh install.
- Its own node pool, so a slow or runaway orbit-next cannot take CPU or memory from production pods.
- Its own Argo CD application (`services/gkg-orbit-next`) and Helm release, with its own chart version, values, and image tag.
  A failed orbit-next sync or an orbit-next configuration change touches only orbit-next resources, and orbit-next can run a chart version whose workloads differ from production's.

It reads the same production datalake as production, and a copy of Siphon's change stream.
It has its own NATS, and writes only to its own graph database, its own NATS and its own object storage prefix.

### Routing

The Gateway reads the claims in the token that Rails signs for each request.
A request goes to the orbit-next pool when its claims match the routing rule, and every other request goes to production.
The rule can match:

- Chosen users, by user ID.
- Chosen groups, by root namespace ID, for example `gitlab-org`.
- GitLab team members, by the team-member claim.
- Later, chosen organizations, by organization ID.

A narrow rule keeps a risky change, such as an indexing test at scale, away from most team members.

The Gateway routes on the claims but does not authorize on them.
It decodes the token payload without checking the signature, so the Gateway never holds the token key.
Orbit-next web servers check the token like production does, so a forged or wrong claim can at most send a request to the wrong stage, and cannot widen access.

The routing rule lives in the Gateway configuration in the Orbit deployment values.
Turning orbit-next off for everyone is one configuration change, and needs no Rails change.

Billing and quota checks run for orbit-next requests as they do in production.

### What orbit-next runs

Orbit-next runs only images built from protected branches.
Orbit-next web servers hold production secrets: the token key, the GitLab internal API signing key, and on GitLab.com the CustomersDot admin token for the quota check.
The token is signed with a shared key (HS256), so code that can check a token can also sign one.
An unreviewed image with that key could sign a token for any user, and with the other two could call the Rails internal API as Orbit and query CustomersDot as an admin.

Checking tokens with a public key instead of a shared key ([#181](https://gitlab.com/gitlab-org/orbit/knowledge-graph/-/issues/181)) takes the token key off the web servers, but not the other secrets, so orbit-next still runs only reviewed images.

Orbit-next uses production's billing and quota configuration, and its images are built with billing enforcement on (`ORBIT_BILLING_ENFORCED=true`), like release images.
The rebuild job, and the Gateway routing values that decide which stage serves a request, join the SOX section of the code owners file and the ADR 020 hook-point table.

### How changes reach orbit-next

An orbit-next merge request, one that carries the orbit-next label, runs on orbit-next before it merges to `main`.
It must first have every approval that merging it to `main` would need: the required approvals, plus each code owner section it touches, SOX billing included.
In GitLab terms, the merge request shows as approved; only the merge itself is left.
Orbit-next holds the production token key and uses production billing, so code on it gets the same review as code in production.
If an orbit-next merge request is approved, it goes on orbit-next at the commit that was approved.
Later commits wait until it is approved again.

Each orbit-next build runs in CI:

1. Create the `orbit-next` branch fresh from the current `main`, replacing the previous one; `main` is never merged into it.
2. Merge each approved orbit-next merge request into that branch, at its approved commit.
   A merge request that conflicts is left out, and CI comments on it.
3. Force-push the branch to `orbit-next`, a protected branch that only the CI bot can push to.
4. Build an image from `orbit-next` and push it to the existing `gkg` image repository, tagged `orbit-next-<commit>`.

CI runs a build when the set of approved orbit-next merge requests or their approved commits change, and at most every few hours for new commits on `main`.
Orbit-next is protected by project settings, not by the CI file: only the CI bot can push the `orbit-next` branch, the bot's token comes from Vault only for protected-branch pipelines, `orbit-next-*` image tags are protected in the registry, and a deploy is a reviewed merge request to argocd-apps that pins the image digest.

Orbit-next build job sets the release name to its image tag, `orbit-next-<commit>`, through the same build argument the release images use (`GKG_VERSION` today; `ORBIT_VERSION` once the `GKG_` prefixes are renamed).
NATS streams and consumers are named by release, and two images with the same release would share them and split the work.

When a change has proven itself on orbit-next, it merges to `main` like any other merge request.
Nothing on orbit-next reaches `main` on its own.

A merge request also leaves orbit-next when:

- it merges to `main`, so the next build already has it from `main`;
- its label is removed or it is closed.

### Deploying orbit-next

A build only produces an image.
Orbit-next runs as its own Argo CD application, `services/gkg-orbit-next`, in the same environment and cluster as production.
Its image tag is bumped by a merge request, as production's is, so the team chooses when orbit-next changes.

When a deploy brings in a merge request whose schema changed, orbit-next graph database and NATS state are reset, and orbit-next rebuilds from the datalake.
This indexes the whole allowlist again, code included, and takes hours.
Routing to orbit-next is off until the rebuild completes, as in the first production build, because after a reset the dispatcher marks the new version active at once and the web servers would serve empty or partial tables.
Routing is turned off with a switch in the Gateway's routing values.
The bump merge request says when a deploy resets orbit-next.
At most one orbit-next merge request that changes the schema is on orbit-next at a time.

### What orbit-next indexes

Orbit-next indexes an allowlist of root namespaces, for both SDLC and code: `gitlab-org` and `gitlab-com`, where most team members work.

Without an allowlist, orbit-next would index every enabled namespace on GitLab.com.
Its code backfill would fetch every repository again from production Gitaly, and each rebuild would take hours.
Team members routed to orbit-next get complete answers inside the allowlist, and empty answers outside it.

### NATS

Orbit-next runs its own NATS cluster, so none of its streams, consumers or key-value buckets can share a name with production's.
Orbit needs no code change for this: orbit-next only sets a different `nats.url`.

Siphon publishes only to production's NATS, so orbit-next gets Siphon's events through a JetStream mirror:

1. Production's NATS keeps a second stream, `siphon_orbit_next_feed`, that mirrors `siphon_stream_main_db` and allows at most four consumers.
2. Orbit-next's NATS connects to production's as a leafnode, with its own user and client certificate.
3. Orbit-next's `siphon_stream_main_db` mirrors `siphon_orbit_next_feed` over that link.

Both subjects Orbit reads from Siphon, code indexing tasks and enabled namespaces, are in that one stream, so one mirror covers both.

Orbit-next's leafnode user may only create consumers on `siphon_orbit_next_feed` and receive what the mirror needs.
It must never get `CONSUMER.CREATE` on a stream production reads: NATS uses the same request to update an existing consumer by name, so orbit-next could rewrite production's consumers.
That is why orbit-next mirrors a separate feed and not Siphon's stream directly.

If the link goes down, production is unaffected and orbit-next catches up from the mirror when it returns.
A proof of concept with production and orbit-next dispatchers checked all of this, including the consumer-rewrite case, which it reproduced with an unrestricted user.

### Isolation from production

| Shared resource | Isolation |
| --------------- | --------- |
| Graph database | A separate ClickHouse service |
| NATS streams, consumers and key-value buckets | A separate NATS cluster; Siphon's stream reaches it through a mirror over a restricted leafnode |
| Object storage for code indexing | A separate prefix |
| Datalake | Shared and read-only; orbit-next's indexing concurrency is capped |
| Gitaly | Shared; limited by the namespace allowlist |
| Rails internal API | Shared, with the same signing key on the indexers and web servers; limited by the namespace allowlist |
| Alerts | Kept, at a severity that does not page |
| Product analytics | Off |
| Billing events | Shared collector, one event per request, so nothing is counted twice |
| Metrics and logs | Kept, with an orbit-next label, so dashboards can tell the stages apart |

### Prerequisites

Each is a separate change, made before orbit-next runs:

- **A NATS cluster for orbit-next**, sized for the allowlist.
- **Changes to production's NATS**, owned by Platform Insights (`services/nats/env/orbit-prd` in argocd-apps):
  - a leafnode listener with TLS;
  - a user for orbit-next's client certificate, limited to creating consumers on `siphon_orbit_next_feed`;
  - the `siphon_orbit_next_feed` stream;
  - a network policy that lets orbit-next's NATS reach the leafnode port.
- **A Vault binding** that gives the CI bot's token only to protected-branch pipelines.
- **A protected container tag rule** for `orbit-next-*` image tags.
- **A namespace allowlist** that replaces the enabled-namespace set everywhere the indexer reads it: dispatch, the migration completion gate, graph stats, and freshness.
  If only dispatch used it, a forward migration on orbit-next would wait forever for namespaces it never indexes.
  Empty means every enabled namespace, as today.
  Orbit-next refuses to start with an empty allowlist, so a lost or mis-templated value cannot make it index every namespace.
- **Claim routing in the Gateway**, with a pool per deployment, matching user, root namespace and team-member claims from the token payload without verifying it.

### Rollout

1. Run orbit-next in the staging Orbit cluster first, with staging's datalake.
2. Run it in production with routing off, until its first build completes.
3. Turn routing on for chosen Orbit team members, then for all GitLab team members.

## Benefits of this approach

- Schema, indexer, and query changes meet production data before they reach customers.
- Only GitLab team members see an orbit-next problem, and turning it off is one configuration change.
- A bad orbit-next change cannot corrupt production state: the graph database, NATS and object storage are separate, and orbit-next's only access to production's NATS is a mirror that cannot change it.
- No monolith change is needed.
- One Gateway serves both stages, so orbit-next adds no new entry point.

## Consequences

- Orbit-next is a second production-sized workload for the allowlisted namespaces: ClickHouse storage, indexer compute, and a node pool.
- Every orbit-next deploy that resets the schema reads the datalake and fetches code for the allowlist again.
  Schema-changing merge requests should be close to final before they get the orbit-next label.
- Team members on orbit-next see a different Orbit from customers, including bugs from changes under test.
- Team members get empty results for namespaces outside the allowlist, such as customer groups, while routing is on.
  A team member who needs those results must be taken off orbit-next.
- Team members go back to production for the hours each orbit-next reset takes.
- Orbit-next branch rebuild is new CI to own, plus a cleanup policy for `orbit-next-*` image tags.
- Orbit-next web servers hold production secrets, so orbit-next can only ever run reviewed code.
- Orbit-next's NATS is another cluster to run, and production's NATS keeps a second copy of Siphon's stream.

## Why not the alternatives

### Share production's NATS

Orbit-next would use production's NATS with per-deployment names for every bucket, and for every stream that is not named by release.
This needs no new cluster, but isolation depends on every name, now and in future code, going through the same naming helper; one fixed name and the two stages share state again.
It also leaves orbit-next with production's NATS permissions, which today allow every user to publish and subscribe to everything.

### Feature flags on the production deployment

A flag can switch logic inside one version.
It cannot run a second schema version, and the production indexer would run the change.

### Write to two graph databases from one indexer

Checkpoints, the schema version, and the dispatcher are all per graph database, and the binary carries one schema version.
Failure handling between the two writes is unclear.

### Route to the migrating version inside Orbit

During a migration, the active and the migrating version sit side by side ([ADR 017](017_clone_based_non_blocking_migrations.md)), and the web server could send chosen users to the migrating one.
It needs the change already merged and released, it does not cover changes without a schema change, and the change runs on the production indexer.
A preview of the migrating version before promotion is still a useful later addition.

### Run merge request images

Merge request images are built from unreviewed code, and orbit-next holds production secrets.

### Route through the GitLab.com canary stage

Rails on the GitLab.com canary stage, which team members reach through `next.gitlab.com`, could point at a second Gateway in front of orbit-next.
Team members could then compare orbit-next and production answers by switching stages.
The Rails canary stage also serves a share of customer traffic, so the second Gateway would still need claim routing to keep customers on production.
That is a second Gateway and a Rails deployment change for the same result.

### Mirror production traffic to orbit-next

Redaction answers travel inside the query stream, so a mirrored copy cannot complete a query.
Mirroring would also count billing and analytics twice.
It becomes possible when authorization moves to a service-neutral internal API ([#1495](https://gitlab.com/gitlab-org/orbit/knowledge-graph/-/issues/1495)), as a check that existing queries still work.

## Open questions

- How team members who work outside the allowlist, such as in support, opt out of orbit-next.

## Related issues

| Issue | Relation |
| ----- | -------- |
| [#181](https://gitlab.com/gitlab-org/orbit/knowledge-graph/-/issues/181) | Check tokens with a public key, which takes the shared token key off the web servers |
| [#1495](https://gitlab.com/gitlab-org/orbit/knowledge-graph/-/issues/1495) | A service-neutral internal authorization API, which takes redaction out of the query stream and makes mirroring possible |
| [#1498](https://gitlab.com/gitlab-org/orbit/knowledge-graph/-/issues/1498) | Direct client access through the Gateway |

## References

- [ADR 017: Clone-based non-blocking schema migrations](017_clone_based_non_blocking_migrations.md)
- [ADR 020: SOX scoping for billing event emission](020_billing_sox_scope.md)
- [ADR 022: Run Orbit queries in Rails instead of Workhorse](022_queries_in_rails.md)
- [ADR 025: The Orbit Gateway](025_orbit_gateway.md)
- [Rebuild and reindex runbook](../runbooks/manual_rebuild.md)
