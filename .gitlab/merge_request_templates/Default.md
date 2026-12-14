<!--
TEMPLATE CONVENTION: read before filling this out

The top sections are for a REVIEWER skimming in 30 seconds: what changed, why,
how it was verified. They must read as plain prose.

Put all implementation mechanics in the Agent context block at the bottom,
never above it. This covers function names, type names, constants, encoder
details, wire-format traces, file-by-file walkthroughs, alternatives
considered, full benchmark tables, raw logs, and agent reasoning.

Agents: if you feel the urge to write a wall of text, write it inside the
Agent context block. The top sections stay terse.

This project is public. Do not put customer names, tenant names, incident
details, credentials, or other sensitive data anywhere in this MR.
-->

### What does this MR do and why?

<!--
HARD LIMITS for this section:
  - At most 80 words.
  - At most 3 inline `code` spans.
  - No bare function/type/constant names in prose (no foo_bar, Foo::bar,
    do_thing(), CONST_NAME). If you need them, you are writing for the wrong
    section. Move it to Agent context.

Write 2-3 plain sentences: the operator/user-visible effect, and why. State the
symptom that motivated it, not the code path that implements it. Keep this
updated as discussion happens.

Example of the RIGHT level:
  "Indexing froze when a large batch produced an over-long request URL that the
   HTTP layer rejected. This guards the URL length at the single point every
   datalake lookup passes through, so an oversized batch is split instead of
   wedging the pipeline."
-->

### Related Issues

<!--
Does this MR close or contribute to any issues/epics? `Closes #N` or
`Relates to #N`. Omit if trivial.
-->

### Testing

<!--
List only manual or extra checks CI does not run. Skip tests, linters, and
pass counts from CI. When there is nothing else to show, write `Covered by CI`.
Full test transcripts and exploratory notes go in the Agent context block.

If the change alters what a user sees (CLI output, skill text, MCP tool
descriptions, rendered docs), paste the before and after output here.
A screenshot works too.

If the change alters what Orbit stores or returns, paste one short code
block of real before and after rows from a tiny fixture. Stored data means
indexed rows, edges, properties, and schema. Returned data means query and
tool output. Never invent rows or paste production data. Skip the block
when no data changes (docs, CI, pure refactors).
-->

### Performance Analysis

<!--
The headline result and any regression risk. Full flamegraphs, profiler
output, and benchmark tables go in the Agent context block. Link to them or
summarize them here.
-->

- [ ] This merge request does not introduce any performance regression. If a performance regression is expected, explain why.

<details>
<summary><b>Agent context</b>: long-form analysis, file-by-file walkthroughs, profiler output, alternatives considered</summary>

<!--
Agents: put extended reasoning here. File-by-file walkthroughs, full
benchmark tables, raw profiler output, dataflow narratives, alternatives
considered, and anything else that would bury the sections above belongs in
this block.
-->

%{all_commits}

</details>

/label ~"group::context-systems" ~"Category:Orbit"

/assign me
<!--
LABELS: every Orbit MR carries exactly one type label. type::feature is for
a new capability, type::bug for a defect fix, type::maintenance for refactors,
docs, dependencies, and upkeep. Add it under this comment (quick actions
inside a comment do not run):
/label ~"type::feature"
/label ~"type::bug"
/label ~"type::maintenance"

Also add the matching orbit::<area> label when the area is obvious. The 14
areas are listed in the Default issue template. Add ~documentation
on docs MRs. For example:
/label ~"orbit::indexing"

Set the milestone to the current release, e.g.:
/milestone %<current-release>

/request_review @jgdoyon1 @michaelangeloio @michaelusa @bohdanpk @dgruzd @aalgutifan
-->
