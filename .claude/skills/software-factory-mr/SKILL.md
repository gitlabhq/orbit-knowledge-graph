---
name: software-factory-mr
description: "Review a software factory (SF) merge request and drive it to mergeable through Duo Developer: read what Duo Developer and GitLab Duo did, ask Duo Developer for fixes in a way it acts on, and judge each round from the new head and its pipeline. Use when an MR has the built-with-sf label or commits and notes from duo-developer-gitlab-org, or when asked to review an SF MR, iterate or go back and forth with Duo Developer, ping Duo Developer, or get a Duo Developer MR merge-ready. Not for MRs written by people or other agents, and not for answering GitLab Duo Code Review threads on your own MR."
version: 1.0.0
license: MIT
---

# Software factory MRs

In the software factory (SF) flow, Duo Developer (the `duo-developer-gitlab-org` bot) writes and pushes the change, GitLab Duo (`GitLabDuo`) reviews it, and Duo Developer runs fixes for Duo's threads and for failed pipelines by itself. A person does the final review and merges. This skill is for that final reviewer, or an agent working for them: you review and ask, Duo Developer changes the code.

**Recognise one:** the MR has the `built-with-sf` label, or commits and notes from `duo-developer-gitlab-org`. The MR author is often the person who started the flow, not the bot.

## Gotchas

- **Internal notes and threads are invisible to Duo Developer.** A mention of `@duo-developer-gitlab-org` in an internal note, or in a reply inside an internal thread, gets no reaction. Put findings in public inline diff threads, and the mention in one public main-thread note per round. This is observed behaviour; recheck it if Duo Developer starts reacting to internal notes.
- **Mention it once per round.** Each mention can start a run, and two runs can push to the same branch at once. One note that covers the whole round makes parallel fix runs less likely.
- **Do not push to the branch.** Duo Developer owns it. Ask for the change instead.
- **Its reply is a claim, not a result.** "I pushed the fix" often ends with "I haven't seen the pipeline finish". Judge the round from the new head commit and a finished pipeline on that head.
- **`[skip ci]` in the title means no pipeline, ever,** so the MR can never show green: merge request pipelines run on a merge commit whose message carries the title, and a squash merge would also skip the target branch's pipeline. Ask Duo Developer to drop it in your first round's note, so every later head gets a pipeline to judge it by. A title edit alone starts no pipeline, and Duo Developer cannot always start one itself: if the next head has none, start one where you may, or say so on the MR.
- **"Ready for the final review" is GitLab Duo's verdict, not yours.** Duo Developer posts it when `GitLabDuo` approves, often while the pipeline is still running, and it says nothing about a red one. Review the diff and check the pipeline yourself.
- **After a red pipeline Duo Developer usually starts a fix run by itself.** It fixes only the failures the MR causes and explains the rest in a note. Wait for that run's result, then check its explanation against the job logs before you accept "unrelated to this MR". Confirmed unrelated failures still need a green rerun (see Mergeable when).
- **Wait out a running run.** A "Duo Developer has started" note with no result yet means a run is in progress. Asking for more mid-run invites a second, parallel run.

## A review round

1. Read the current state: the head commit, the pipeline on that head, GitLab Duo's open threads, and Duo Developer's latest notes. If a Duo Developer run is in progress, wait for its result before you post anything.
2. Review the diff (first round) or the delta since the head you last reviewed. Check that any target-branch merge Duo Developer made to resolve conflicts kept both sides.
3. Post each finding as a public inline diff note on its line, marked blocking or not (for example Conventional Comments: `issue (blocking):`, `suggestion (non-blocking):`).
4. Post one public main-thread note that mentions `@duo-developer-gitlab-org` once, lists in a few lines what to fix and what is optional, points at the inline notes, and asks it to drop `[skip ci]` if the title still has it.
5. When its push and reply arrive, resolve your threads it fixed and start again at step 1 on the new head.

Your team's conventions still apply: keep an agent-disclaimer line on agent-written notes if your team uses one.

**Batching with a draft review:** pending (draft) comments reach nobody, Duo Developer included, until the review is submitted, and only their author can see them. Staging the round as a draft review lets a person read it before it goes out; submit it in one go so the mention and the inline notes arrive together.

### Example main-thread note

```markdown
@duo-developer-gitlab-org please address the review comments on this MR:

- Blocking: the `route()` change breaks blob searches (inline note on `remote.rs`).
- Non-blocking: two test suggestions; take them or reply with why not.

Please also drop `[skip ci]` from the title so a pipeline runs.
```

## Mergeable when

- You approved the diff at the current head, not an earlier one.
- A pipeline on that head finished green. A red pipeline is not mergeable, even when you confirmed from the job logs that its failures are unrelated to the MR: retry those jobs, or rerun once the target branch is fixed. Any exception is the maintainers' call under the project's rules.
- GitLab Duo's threads at that head are resolved or answered.
- The title has no `[skip ci]` and the MR is not a draft.

Merging follows the project's normal rules; this skill never merges.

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

## Contributing Improvements

This skill is maintained in [`gitlab-org/orbit/team/skills`](https://gitlab.com/gitlab-org/orbit/team/skills). If you discover that any
guidance here is **inaccurate or outdated** (e.g. a command that no longer
works, a wrong flag, an incorrect API behavior), confirm with the user and open
an MR against that repository with the fix. Keep changes focused — one fix per
MR.
