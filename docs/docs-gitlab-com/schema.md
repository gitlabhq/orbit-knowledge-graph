---
stage: Orbit
group: Context Systems
info: To determine the technical writer assigned to the Stage/Group associated with this page, see https://handbook.gitlab.com/handbook/product/ux/technical-writing/#assignments
description: See which GitLab data and code GitLab Orbit indexes.
title: GitLab Orbit indexed data
---

{{< details >}}

- Tier: [Premium, Ultimate](https://docs.gitlab.com/subscriptions/gitlab_orbit_credit_usage/#trials-and-purchases)
- Offering: GitLab.com, GitLab Self-Managed, GitLab Dedicated

{{< /details >}}

GitLab Orbit indexes two kinds of data into one graph:

- Software development lifecycle (SDLC) objects from GitLab, such as groups, projects, users,
  merge requests, pipelines, work items, and security findings
- Source code on the default branch of each project, such as files, directories, definitions, imports, and calls

Binary files get only a `File` node, with no definitions.
GitLab Orbit does not index other branches.
The [local graph](cli.md#local-graph) on your machine holds only code.

The graph links these objects.
For example, a merge request belongs to a project, runs a pipeline, and fixes a vulnerability.
A file is on a branch of the project and defines a definition.

![Project hub graph. A merge request, a pipeline, a vulnerability, and a branch link to the project. A file on the branch defines a definition.](img/orbit-graph-hub-light-v19_6.svg)
{.orbit-graph-figure .orbit-graph-light}

![Project hub graph. A merge request, a pipeline, a vulnerability, and a branch link to the project. A file on the branch defines a definition.](img/orbit-graph-hub-dark-v19_6.svg)
{.orbit-graph-figure .orbit-graph-dark}

<style>
.docs-content .orbit-graph-figure {
  max-width: 42.5rem;
  margin: 0 auto var(--gl-spacing-scale-7);
}
.docs-content .orbit-graph-figure img {
  display: block;
  width: 100%;
  height: auto;
  padding: 0;
  border: 0;
  border-radius: 0;
}
.docs-content .orbit-graph-dark { display: none; }
.gl-dark .docs-content .orbit-graph-light { display: none; }
.gl-dark .docs-content .orbit-graph-dark { display: block; }
</style>

## Get the live schema

The node types, properties, and relationships change between releases.
To see the current schema, use one of these methods:

- In GitLab, in the top bar, select **Search or go to** > **Your work** > **GitLab Orbit**, then select the **Schema** tab.
  On GitLab.com, go to [`https://gitlab.com/dashboard/orbit/schema`](https://gitlab.com/dashboard/orbit/schema).
  For more information, see [GitLab Orbit dashboard](dashboard.md).
- In a terminal, run `glab orbit schema`. To show the properties and relationships of node types,
  add their names, for example `glab orbit schema MergeRequest Project`.
- In the GraphQL API, query `Query.orbit.schema`. For more information, see [`OrbitSchema`](https://docs.gitlab.com/api/graphql/reference/objects/#orbitschema).
- In a query, for example in the **Query editor** tab of the [GitLab Orbit dashboard](dashboard.md) or with `glab orbit query`, run `CALL db.schema()`.

## Supported languages

Each language gets files, directories, and definitions.
Most languages also get imports and cross-file calls.

| Language | File extensions | Limits |
|----------|-----------------|--------|
| Bash/Shell | `.sh`, `.bash`, `.zsh` | Function definitions and `source` or `.` imports only. No cross-file calls. |
| C | `.c`, `.h` | None |
| C++ | `.cpp`, `.cc`, `.cxx`, `.hpp`, `.hh`, `.hxx` | None |
| C# | `.cs` | None |
| Dockerfile | `Dockerfile`, `Containerfile`, `Dockerfile.*`, `Containerfile.*`, `*.dockerfile`, `*.containerfile` | Stages, `ARG` and `ENV` variables, and base images, with references inside one file. File names are case-insensitive. A name whose extension belongs to another language or marks a template or backup, such as `.md`, `.yml`, `.erb`, or `.bak`, is not a Dockerfile. No `EXPOSE`, `ENTRYPOINT`, or `CMD`. No cross-file references. |
| Elixir | `.ex`, `.exs` | None |
| Go | `.go` | None |
| HCL (Terraform) | `.tf`, `.tfvars` | None |
| Java | `.java` | No overload disambiguation, override dispatch, or annotation-processor members. For details, see [Java limits](#java-limits). |
| JavaScript | `.js`, `.jsx`, `.mjs`, `.cjs`, `.vue`, `.graphql`, `.gql`, `.json` | None |
| Kotlin | `.kt`, `.kts` | None |
| Lua | `.lua` | Cross-file calls on module tables loaded with `require` only. No cross-file calls to global functions. |
| Markdown | `.md`, `.markdown` | Headings become sections, and front matter becomes a definition. Relative links become imports of the linked file, or of its section when the anchor matches. External links, same-page links, and links to missing files add nothing. No calls. |
| PHP | `.php`, `.phtml`, `.php3`, `.php4`, `.php5`, `.php7`, `.phps` | None |
| Python | `.py` | None |
| Ruby | `.rb`, `.rbw`, `.rake`, `.gemspec` | None |
| Rust | `.rs` | Cross-file `CALLS` and `EXTENDS` relationships. No other reference relationships. |
| Scala | `.scala`, `.sc` | None |
| Swift | `.swift` | No cross-file calls. |
| TypeScript | `.ts`, `.tsx`, `.mts`, `.cts` | None |
| YAML | `.yml`, `.yaml` | Anchors and aliases. Mapping keys become definitions only in GitLab CI, ArgoCD, Helm, and Docker Compose files. No cross-file references. |
| Zig | `.zig` | No cross-file calls. |

Files in other languages still get a `File` node, with no definitions.

### Java limits

These indexing and call-resolution limits apply to both the server and the [local graph](cli.md#local-graph), except where noted:

- Overloaded methods are not disambiguated.
- Calls do not reach overriding methods.
- `new X(...)` links to the class instead of its constructor, and a fully qualified `new a.b.C(...)` produces no `CALLS` relationship.
- Members generated by annotation processors, such as Lombok (`@Builder`, `@Getter`, `@Data`), are not indexed.
- Calls on a value returned by an external generic method (for example, `Mockito.verify(mock).m()` or `doReturn(...).when(mock).m()`), or on a `var` local variable initialized from one, do not resolve.
- On the server, generic supertypes and interface `extends` produce no `EXTENDS` relationship, so calls to methods inherited through them do not resolve. The local graph indexes these relationships and resolves those calls.

## Properties resolved at query time

The graph does not store some properties.
The server fetches them from the repository when your query asks for them.

| Node type | Property | Value |
|-----------|----------|-------|
| `File` | `content` | Full source text of the file |
| `Definition` | `content` | Source text of the definition |
| `MergeRequest` | `diff` | Full unified diff of the merge request |
| `MergeRequestDiff` | `patch` | Full unified patch of the diff version |
| `MergeRequestDiffFile` | `diff` | Patch of one changed file. `null` when `too_large` is `true`. |

Use these properties to read code without a separate call to the GitLab API.

## Identifiers

- Query responses return all entity IDs as strings, even when the stored value is an integer.
  String IDs prevent precision loss in JavaScript clients for values above `Number.MAX_SAFE_INTEGER`.
- On the server, a `Definition` ID is a hash of the project, branch, file path, fully qualified name, and position of the definition.
  The same function in two projects has two different IDs.

## Related topics

- [GitLab Orbit architecture](how-it-works.md)
- [Query language](queries/query-language.md)
- [Security](security.md)
- [GitLab Orbit CLI](cli.md)
- [Prompt examples](prompt-examples.md)
