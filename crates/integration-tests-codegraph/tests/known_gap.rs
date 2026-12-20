use integration_tests_codegraph::run_incremental_suite;

fn suite(row_counts: &[usize]) -> String {
    let queries: String = row_counts
        .iter()
        .map(|count| {
            format!(
                r#"      - query: |
          MATCH (caller:Definition)-[:CALLS]->(callee:Definition)
          WHERE caller.name = 'caller'
          RETURN callee.name AS callee
        assert:
          - {{ row_count: {count} }}
"#
            )
        })
        .collect();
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
    run_incremental_suite(&suite(&[1]));
}

#[test]
fn a_known_gap_that_still_fails_passes_the_suite() {
    run_incremental_suite(&suite(&[2]));
}

#[test]
fn a_known_gap_with_one_failing_query_passes_the_suite() {
    run_incremental_suite(&suite(&[1, 2]));
}
