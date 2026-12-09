<!--
TEMPLATE CONVENTION: read before filling this out

A person creates this issue. Agents: show the draft and wait for approval
before you create it (see CONTRIBUTING.md, Issue conventions). Put generated
content in the Agent context block at the bottom. The sections above it stay
in the author's own words and stay short.

Each section below is for the *important* content a triager needs: the
problem statement and the shape of the solution.

This project is public. A public issue must not contain customer names,
tenant names, credentials, or other sensitive data. To add them, mark the
issue confidential first, or use an internal note.
-->

### Problem to Solve

<!--
Describe at a high level what the problem is and why it needs to be solved.

Headline first, supporting detail below. Diagrams and key links belong
here. Long narratives belong in the Agent context block.

Keep this description updated with any discussion that takes place so
that reviewers can understand your intent. Keeping the description updated is
especially important if they didn't participate in the discussion.
-->

### Proposed Solution

<!--
Describe at a high level what the proposed solution is and why it is the
best solution. Sketch, diagram, or 3-5 bullets is ideal. Exhaustive
alternatives and full design exploration go in the Agent context block.
-->

### Acceptance Criteria

<!--
List 2-5 checkable outcomes that define done. For Software Factory issues,
finish these before sending the issue with Send to Software Factory; editing
the description after planning invalidates the plan check.
-->

- [ ]

<details>
<summary><b>Agent context</b>: extended analysis, alternatives considered, related-code dumps</summary>

<!--
Agents: put extended reasoning here. Full design exploration, alternatives
considered, related-code dumps, and anything else that would bury the
sections above belongs in this block.
-->

</details>

<!--
LABELS: every Orbit issue is classified on three axes, exactly one
orbit::<area>, one type::, and one priority::. The two standing labels are
applied below. Add the three axis labels with quick actions under this
comment (quick actions inside a comment do not run) or in the UI.

Pick the area from the issue's substance, not its title keywords. When two
areas fit, choose the one where the fix will land.

Areas:
  orbit::query               Query engine, DSL, compiler, pagination, agent query ergonomics
  orbit::graph-completeness  Ontology and data gaps
  orbit::indexing            Code + SDLC indexing pipeline correctness
  orbit::reliability         Reliability and scalability, 5xx defects, incidents
  orbit::security            Security-related Orbit work
  orbit::dx                  CI/e2e, tooling, contributor flow
  orbit::ux                  Product UX surfaces
  orbit::dap-integration     DAP/DWS integration
  orbit::monetization        Monetization engineering and pricing
  orbit::analytics           Telemetry and usage dashboards
  orbit::integrations        External integrations (Jira etc.)
  orbit::code-graph          Code-graph features (code intelligence etc.)
  orbit::local               Local graph: DuckDB indexer, GitLab Orbit CLI (glab orbit)
  orbit::infra               Infrastructure, delivery, and production readiness

Type: type::bug for defects, type::feature for capability gaps (even when
filed as bugs), type::maintenance for refactors, docs, and upkeep. Docs work
also gets ~documentation.

Priority: priority::1 (urgent) through priority::4 (low).

Copy these out of the comment and edit:
/label ~"orbit::query"
/label ~"type::feature"
/label ~"priority::2"
-->

/label ~"group::context-systems" ~"Category:Orbit"

/assign me
