# GitLab access in skills

For any skill that reads or writes GitLab (MRs, issues, pipelines, files,
search). The skill supports both paths: GitLab MCP server tools when they are
available, `glab` with the `glab` skill when they are not.

## Describe outcomes, not calls

Write each GitLab step as what the agent needs, not as a tool call. The agent
maps it to an MCP tool or to `glab` at run time, so the skill works in both
setups and does not go stale when tool names or arguments change.

- Good: "Read the MR's unresolved threads, with the file and line of each."
- Bad: "Call `get_merge_request` with `include: [\"discussions\"]`."
- Bad: "Run `glab api projects/:id/merge_requests/:iid/discussions`."

Keep a non-obvious trap as a gotcha about the outcome ("draft notes are
visible only to their author"), not as a fixed command. Helper scripts are
code and keep calling `glab`. A tool-reference skill, such as `glab`, documents
the commands themselves, keeps them, and does not get a `## GitLab access`
section.

**Workarounds.** When neither an MCP tool nor a `glab` subcommand does an
operation, a `glab api` call is fine. Label it as a workaround and say what
it replaces, so it can be dropped once a tool exists:

```markdown
- <operation>: workaround, no MCP tool or `glab` subcommand does this yet:
  `glab api <path>`.
```

## Section to put in the skill

```markdown
## GitLab access

Use GitLab MCP server tools for GitLab reads and writes when they are
available; check whether they are available to you before choosing a path.
Use `glab` when they are not, when no MCP tool does the operation, or when an
MCP call fails. Name each fallback to `glab`, and why, in the summary. For
`glab`, use the `glab` skill (installed, or built into glab:
`glab skills get glab`). MCP writes act at once: keep the same confirmation
steps as for `glab` writes.

When MCP tools are available but none does an operation, report the gap on
https://gitlab.com/gitlab-org/gitlab/-/work_items/630189, once per gap per run.
Ask the user first, +1 an existing comment on the same gap instead of posting
a duplicate, and leave out private names and content: the issue is public.
A new comment names the operation, the `glab` call used instead (with
placeholders for project paths and IDs), and the skill that needed it.
```
