use integration_tests_codegraph::{run_incremental_suite, run_yaml_suite};

fn block(callee: &str, count: usize) -> String {
    format!(
        r#"      - query: |
          MATCH (caller:Definition)-[:CALLS]->(callee:{callee})
          WHERE caller.name = 'caller'
          RETURN callee.name AS callee
        assert:
          - {{ row_count: {count} }}
"#
    )
}

fn rows(count: usize) -> String {
    block("Definition", count)
}

fn broken() -> String {
    block("NoSuchNode", 1)
}

fn suite(blocks: &[String]) -> String {
    let queries = blocks.concat();
    format!(
        r#"name: "known gap"

fixtures:
  - path: app.py
    content: |
      def helper():
          pass

      def caller():
          helper()

tests:
  - name: "caller calls helper"
    known_gap: "the linker misses this call"
    queries:
{queries}"#
    )
}

#[test]
#[should_panic(expected = "passes now")]
fn a_known_gap_that_passes_fails_the_suite() {
    run_incremental_suite(&suite(&[rows(1)]));
}

#[test]
fn a_known_gap_that_still_fails_passes_the_suite() {
    run_incremental_suite(&suite(&[rows(2)]));
}

#[test]
fn a_known_gap_with_one_failing_query_passes_the_suite() {
    run_incremental_suite(&suite(&[rows(1), rows(2)]));
}

#[test]
#[should_panic(expected = "Query execution error")]
fn a_known_gap_with_a_broken_query_fails_the_incremental_suite() {
    run_incremental_suite(&suite(&[rows(1), broken()]));
}

#[test]
fn a_known_gap_with_a_broken_query_passes_the_full_suite() {
    run_yaml_suite(&suite(&[broken()]));
}
