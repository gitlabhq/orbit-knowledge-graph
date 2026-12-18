# Code Graph Integration Tests

YAML-driven integration tests for the v2 code-graph pipeline. Each fixture defines source files, runs them through the full pipeline (parse, build graph, resolve), and asserts on the results of OpenCypher-like queries.

## Running

```shell
mise test:integration:codegraph
```

## Fixture structure

```yaml
name: Test suite name
pipeline: generic              # optional: "generic" (default) or a named pipeline like "js" / "ruby_prism"
fixtures:
  - path: main.py
    content: |
      from utils import helper
      def run():
          helper()
  - path: utils.py
    content: |
      def helper():
          pass

tests:
  - name: Test name
    severity: error            # "error" (default) or "warning"
    known_gap: "<reason>"     # skip the assertions of a test that hits a known gap
    query: |
      MATCH (caller:Definition)-[:DefinitionToDefinition]->(callee:Definition)
      WHERE caller.name = 'run'
      RETURN caller.fqn AS caller, callee.fqn AS callee
    assert:
      - { row_count: 1 }
      - { row: { caller: "main.run", callee: "utils.helper" } }
```

A fixture `content` can also be a list of parts. Each part is a string or
`{ repeat: N, text: "..." }`, which writes the text N times. In a repeated text,
`{i}` becomes the repetition number from 0, and `{i+1}` becomes the next number.
Use parts for large inputs, such as deep nesting or long chains:

```yaml
  - path: main.js
    content:
      - "function main(c) {\n"
      - { repeat: 10000, text: "if (c) {\n" }
      - "target();\n"
      - { repeat: 10000, text: "}\n" }
      - "}\n"
```

A fixture with `symlink: <target>` instead of `content` is written as a
symbolic link to that target. The `code-graph` runner lists it without parsing,
as the production walk does.

```yaml
  - path: CLAUDE.md
    symlink: AGENTS.md
```

Suites that share the same source tree set `fixture_tree` to a YAML file under
`fixture_trees/`. Inline `fixtures` can add or replace files from that tree.

```yaml
fixture_tree: kotlin_v1
```

A test can also use `queries` for multiple query blocks:

```yaml
  - name: Multi-query test
    queries:
      - query: |
          MATCH (d:Definition) RETURN count(d) AS n
        assert:
          - { count_equals: { field: n, value: 3 } }
      - query: |
          MATCH (f:File) RETURN count(f) AS n
        assert:
          - { count_equals: { field: n, value: 2 } }
```

## Assertion reference

Every assertion is a YAML map. Optional `where` pre-filters rows. Optional `not` inverts the check.

### Row checks

```yaml
- { row: { name: "Foo", fqn: "app.Foo" } }         # at least one row matches all columns
- { not: true, row: { name: "Foo" } }               # no row matches
```

### Row count

```yaml
- { row_count: 3 }                                  # exact row count
- { empty: true }                                    # 0 rows
- { empty: false }                                   # >0 rows
```

### Glob pattern matching

```yaml
- { match: { field: fqn, pattern: "com.example.*" } }       # every row's field matches
- { not: true, match: { field: file, pattern: "main.py" } }  # no row's field matches
```

### Column integrity

```yaml
- { unique: fqn }                                    # no duplicate values in column
- { no_nulls: fqn }                                  # no NULL values in column
- { column_values: { field: name, values: ["a", "b", "c"] } }  # exact set of distinct values
```

### Aggregate checks

```yaml
- { count_equals: { field: n, value: 5 } }           # first row's field == value
- { count_gte: { field: n, value: 3 } }              # first row's field >= value
```

### `where` filter

Pre-filters the result to rows matching all specified column=value pairs before evaluating the assertion. Composes with every assertion type.

```yaml
- { where: { kind: "Defines" }, row_count: 3 }
- { where: { kind: "Calls" }, row: { file: "main.py", def: "UserService" } }
- { where: { kind: "Defines" }, not: true, match: { field: file, pattern: "main.py" } }
```

### `not` negation

Inverts any assertion. The check must fail for the assertion to pass.

```yaml
- { not: true, row: { name: "Foo" } }               # row must NOT exist
- { not: true, match: { field: f, pattern: "*.py" } } # no row may match the glob
```

## Fixture directories

`fixtures/` and `fixtures_incremental/` have one directory for each language, for
example `python/`, `ruby/`, and `typescript/`. Both also have `cross_language/`, `jvm/`,
and framework directories such as `next/`, `react/`, and `vue/`.

Four test targets run the suites and the pipeline checks:

| Target | What it runs |
|---|---|
| `suites` | one test for each YAML file in `fixtures/`, through `code-graph` |
| `incremental_suites` | one test for each YAML file in `fixtures_incremental/`, through `code-graph-incremental` on the indexer worker stack size |
| `cancellation` | a job that runs past its budget cancels the run, and its work stops |
| `dedupe_repeated_edges` | repeated call edges collapse in the graph unless the flag is off |
| `vanished_tree` | a repository tree that disappears does not fail the other files |

A suite that mixes languages declares `pipeline:`. A known gap is a
`known_gap: <reason>` field on the test; the runner skips its assertions, and a
bare `skip: true` fails the suite. The incremental runner still executes the
queries of a skipped test without its assertions, so a query that no longer runs,
or needs a LIMIT, fails the suite while it stays skipped.

`limits: default` indexes a suite with the production budgets of
`config/default.yaml` (incremental runner only; unset or `unlimited` applies no
budget). `skipped:` lists the files those budgets must skip, each as
`{ path: deep.js, label: depth }`; the label names the guard that must fire and
is optional. Without `skipped:` the runner fails when any file is skipped.

## Adding a test

1. Create or edit a YAML file in `fixtures/`
2. Define source files under `fixtures`
3. Write OpenCypher-like queries and assertions under `tests`
4. Run `mise test:integration:codegraph` to verify
