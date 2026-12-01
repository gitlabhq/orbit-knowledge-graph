use std::sync::Arc;

use named_queries::NamedQueries;
use ontology::Ontology;
use playbooks::dsl::{BaseType, parse_type_expr, parse_when_expr};
use playbooks::{
    Playbook, PlaybookSource, RenderedQuery, check_playbook, discover_playbooks, load_embedded,
    parse_cli_inputs, render_playbook, resolve_playbook,
};
use serde_json::{Map, Value, json};

#[test]
fn embedded_playbooks_all_pass_check() {
    let embedded = load_embedded().expect("embedded playbooks load");
    let names: Vec<&str> = embedded.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "change-impact",
            "ci-failure-triage",
            "mr-blast-radius",
            "mr-brief",
            "review-gaps",
            "security-posture",
        ]
    );

    let named_queries = NamedQueries::load_embedded().expect("embedded named queries");
    let ontology = Arc::new(Ontology::load_embedded().expect("embedded ontology"));

    for playbook in &embedded {
        let report = check_playbook(playbook, &named_queries, &ontology);
        assert!(
            report.ok,
            "playbook `{}` failed check: {:?}",
            playbook.name, report.errors
        );
        assert!(!report.steps.is_empty());
    }
}

#[test]
fn pest_dsl_parses_types_ranges_enums_lists_and_when_expressions() {
    let ranged = parse_type_expr("int(1..500) = 50").unwrap();
    assert!(ranged.optional);
    assert_eq!(ranged.default, Some(json!(50)));
    assert_eq!(
        ranged.base,
        BaseType::Int {
            min: Some(1),
            max: Some(500)
        }
    );
    assert!(ranged.base.validate("limit", &json!(1)).is_ok());
    assert!(ranged.base.validate("limit", &json!(0)).is_err());
    assert!(ranged.base.validate("limit", &json!(501)).is_err());

    let enum_t = parse_type_expr("enum(low, medium, high)").unwrap();
    assert!(!enum_t.optional);
    assert!(enum_t.base.validate("sev", &json!("high")).is_ok());
    assert!(enum_t.base.validate("sev", &json!("critical")).is_err());

    let list_t = parse_type_expr("list<int(1..)>?").unwrap();
    assert!(list_t.optional);
    assert!(list_t.base.validate("ids", &json!([1, 2, 3])).is_ok());
    assert!(list_t.base.validate("ids", &json!([1, 0])).is_err());

    let when = parse_when_expr("project_id && (ref || !draft)").unwrap();
    let mut inputs = Map::new();
    inputs.insert("project_id".into(), json!(1));
    inputs.insert("draft".into(), json!(false));
    assert!(when.eval(&inputs));
    inputs.insert("draft".into(), json!(true));
    assert!(!when.eval(&inputs));
    inputs.insert("ref".into(), json!("main"));
    assert!(when.eval(&inputs));
}

#[test]
fn change_impact_renders_optional_steps_conditionally() {
    let embedded = load_embedded().unwrap();
    let playbook = embedded.iter().find(|p| p.name == "change-impact").unwrap();

    let inputs = parse_cli_inputs(
        playbook,
        &[
            "project_id=77960826".into(),
            "file_path=crates/ontology/src/lib.rs".into(),
        ],
        None,
    )
    .unwrap();
    let rendered = render_playbook(playbook, &inputs).unwrap();
    assert_eq!(rendered.steps.len(), 2);
    assert_eq!(rendered.skipped_steps, vec!["references", "callees"]);
    assert!(
        rendered
            .prompt
            .as_deref()
            .unwrap()
            .contains("crates/ontology/src/lib.rs")
    );

    let with_def = parse_cli_inputs(
        playbook,
        &[
            "project_id=77960826".into(),
            "file_path=crates/ontology/src/lib.rs".into(),
            "definition_id=42".into(),
        ],
        None,
    )
    .unwrap();
    let rendered_full = render_playbook(playbook, &with_def).unwrap();
    assert_eq!(rendered_full.steps.len(), 4);
    assert!(rendered_full.skipped_steps.is_empty());

    let refs_step = rendered_full
        .steps
        .iter()
        .find(|s| s.id == "references")
        .unwrap();
    match &refs_step.query {
        RenderedQuery::Named { name, parameters } => {
            assert_eq!(name, "definition_references");
            assert_eq!(parameters.get("node_id"), Some(&json!("42")));
        }
        other => panic!("expected named query, got {other:?}"),
    }
}

#[test]
fn mr_brief_renders_array_param_and_inline_gql() {
    let embedded = load_embedded().unwrap();
    let playbook = embedded.iter().find(|p| p.name == "mr-brief").unwrap();

    let inputs = parse_cli_inputs(
        playbook,
        &["mr_id=505063837".into(), "username=aalgutifan".into()],
        None,
    )
    .unwrap();
    let rendered = render_playbook(playbook, &inputs).unwrap();
    assert_eq!(rendered.steps.len(), 4);

    let expand = rendered.steps.iter().find(|s| s.id == "expand_mr").unwrap();
    match &expand.query {
        RenderedQuery::Named { name, parameters } => {
            assert_eq!(name, "expand_merge_request");
            assert_eq!(parameters.get("node_ids"), Some(&json!([505063837])));
            assert_eq!(parameters.get("limit"), Some(&json!(50)));
        }
        other => panic!("expected named query, got {other:?}"),
    }

    let queue = rendered
        .steps
        .iter()
        .find(|s| s.id == "review_queue")
        .unwrap();
    match &queue.query {
        RenderedQuery::Gql { query } => {
            assert!(query.contains("\"aalgutifan\""));
            assert!(query.contains("LIMIT 50"));
        }
        other => panic!("expected gql query, got {other:?}"),
    }
}

#[test]
fn check_catches_bad_gql_unknown_named_query_and_bad_params() {
    let named_queries = NamedQueries::load_embedded().unwrap();
    let ontology = Arc::new(Ontology::load_embedded().unwrap());

    let bad_yaml = r#"
name: broken-playbook
version: 0.1.0
description: Intentionally broken playbook for check diagnostics
inputs:
  project_id:
    type: int(1..)
    example: 1
queries:
  - id: bad_named
    named: does_not_exist
  - id: bad_params
    named: file_definitions
    parameters:
      project_id: "not-an-int"
      file_path: "a.rs"
  - id: bad_gql
    gql: |
      MATCH (x:NonExistentEntity)
      WHERE x.id = $project_id
      RETURN x
      LIMIT 5
"#;
    let playbook = Playbook::from_yaml("broken-playbook.yaml", bad_yaml).unwrap();
    let report = check_playbook(&playbook, &named_queries, &ontology);
    assert!(!report.ok);
    assert_eq!(report.errors.len(), 3, "errors: {:?}", report.errors);
    assert!(report.errors.iter().any(|e| e.contains("bad_named")));
    assert!(report.errors.iter().any(|e| e.contains("bad_params")));
    assert!(report.errors.iter().any(|e| e.contains("bad_gql")));
}

#[test]
fn discovery_supports_repo_playbooks_and_team_forks() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("customer-repo");
    let nested = repo.join("src/nested");
    let playbooks_dir = repo.join(".orbit/playbooks");
    std::fs::create_dir_all(&nested).unwrap();
    std::fs::create_dir_all(&playbooks_dir).unwrap();
    std::fs::create_dir_all(repo.join(".git")).unwrap();

    std::fs::write(
        playbooks_dir.join("mr-brief.yaml"),
        r#"
name: mr-brief
version: 0.2.0
description: Team fork of mr-brief with custom prompt
queries:
  - id: my_mrs
    named: my_mrs_with_pipelines
prompt: Custom team brief prompt
"#,
    )
    .unwrap();

    std::fs::write(
        playbooks_dir.join("team-custom.yaml"),
        r#"
name: team-custom
version: 1.0.0
description: Customer-authored playbook loaded from repo
inputs:
  username:
    type: string(1..)
    example: aalgutifan
queries:
  - id: authored
    gql: |
      MATCH (u:User)-[:AUTHORED]->(mr:MergeRequest)
      WHERE u.username = $username
      RETURN u.username, mr.iid, mr.title
      LIMIT 10
"#,
    )
    .unwrap();

    let catalog = discover_playbooks(&nested, None).unwrap();
    let mr_brief = catalog
        .iter()
        .find(|d| d.playbook.name == "mr-brief")
        .unwrap();
    assert_eq!(mr_brief.playbook.version, "0.2.0");
    assert_eq!(mr_brief.source.label(), "team");

    let custom = resolve_playbook("team-custom", &nested, None).unwrap();
    assert_eq!(custom.source.label(), "team");

    let explicit = resolve_playbook(
        playbooks_dir.join("team-custom.yaml").to_str().unwrap(),
        tmp.path(),
        None,
    )
    .unwrap();
    assert!(matches!(explicit.source, PlaybookSource::File { .. }));

    let ci_triage = resolve_playbook("ci-failure-triage", &nested, None).unwrap();
    assert_eq!(ci_triage.source, PlaybookSource::Gitlab);
}

#[test]
fn dsl_catches_typos_preserves_quoted_dollars_and_escapes_control_chars() {
    let bad_prompt = r#"
name: typo-prompt
version: 0.1.0
description: Prompt references typo input
inputs:
  project_id:
    type: int(1..)
    example: 1
queries:
  - id: my_mrs
    named: my_mrs_with_pipelines
prompt: "Project $project_typo"
"#;
    let err = Playbook::from_yaml("typo-prompt.yaml", bad_prompt)
        .expect_err("typo in prompt must fail at parse/validate time");
    assert!(err.to_string().contains("undeclared input `project_typo`"));

    let gql_pb = Playbook::from_yaml(
        "esc.yaml",
        r#"
name: esc
version: 0.1.0
description: Escapes special strings and ignores dollar inside GQL literals
inputs:
  name:
    type: string
    example: test
queries:
  - id: find_user
    gql: |
      MATCH (u:User)
      WHERE u.username = $name AND u.state = "$literal_not_var"
      RETURN u.username
      LIMIT 5
"#,
    )
    .unwrap();
    let mut supplied = Map::new();
    supplied.insert(
        "name".into(),
        Value::String("line1\n\"quoted\"\tline2".into()),
    );
    let rendered = render_playbook(&gql_pb, &supplied).unwrap();
    match &rendered.steps[0].query {
        RenderedQuery::Gql { query } => {
            assert!(
                query.contains(r#""line1\n\"quoted\"\tline2""#),
                "got: {query}"
            );
            assert!(query.contains("\"$literal_not_var\""), "got: {query}");
        }
        other => panic!("expected gql, got {other:?}"),
    }
}

#[test]
fn review_regressions_hold_in_dsl_check_and_discovery() {
    let named_queries = NamedQueries::load_embedded().unwrap();
    let ontology = Arc::new(Ontology::load_embedded().unwrap());

    let gated_bad = r#"
name: gated-bad
version: 0.1.0
description: Steps gated by false/empty examples must still be checked
inputs:
  flag:
    type: bool = false
    example: false
  ids:
    type: list<int(1..)>?
    example: []
queries:
  - id: good
    named: my_mrs_with_pipelines
  - id: bad_when_false
    when: flag
    named: totally_nonexistent_query
  - id: bad_gql_when_empty
    when: ids
    gql: "MATCH (x:TotallyFakeEntity) WHERE x.id = 1 RETURN x LIMIT 1"
"#;
    let pb = Playbook::from_yaml("gated-bad.yaml", gated_bad).unwrap();
    let report = check_playbook(&pb, &named_queries, &ontology);
    assert!(!report.ok);
    assert_eq!(report.steps.len(), 3);
    assert!(report.errors.iter().any(|e| e.contains("bad_when_false")));
    assert!(
        report
            .errors
            .iter()
            .any(|e| e.contains("bad_gql_when_empty"))
    );

    for bad_template in [
        "Hello $userName!",
        "Bad brace ${user | string}",
        "Unclosed ${user",
        "Upper $User",
    ] {
        let yaml = format!(
            "name: bad-prompt\nversion: 0.1.0\ndescription: bad\ninputs:\n  user:\n    type: string\n    example: alice\nqueries:\n  - id: q\n    named: my_mrs_with_pipelines\nprompt: \"{bad_template}\"\n"
        );
        assert!(
            Playbook::from_yaml("bad-prompt.yaml", &yaml).is_err(),
            "expected prompt `{bad_template}` to fail validation"
        );
    }

    for bad_gql in [
        "MATCH (u:User) WHERE u.username = ${user | notacast} RETURN u LIMIT 1",
        "MATCH (u:User) WHERE u.username = $userName RETURN u LIMIT 1",
        "MATCH (u:User) WHERE u.username = ${unclosed RETURN u LIMIT 1",
    ] {
        let yaml = format!(
            "name: bad-gql\nversion: 0.1.0\ndescription: bad\ninputs:\n  user:\n    type: string\n    example: alice\nqueries:\n  - id: q\n    gql: |\n      {bad_gql}\n"
        );
        assert!(
            Playbook::from_yaml("bad-gql.yaml", &yaml).is_err(),
            "expected gql `{bad_gql}` to fail validation"
        );
    }

    let spaced_var = r#"
name: spaced
version: 0.1.0
description: Spaced bare var and ident cast in named params must fail
inputs:
  project_id:
    type: int(1..)
    example: 1
queries:
  - id: q
    named: file_definitions
    parameters:
      project_id: "$ project_id"
      file_path: "a.rs"
"#;
    assert!(Playbook::from_yaml("spaced.yaml", spaced_var).is_err());

    let ident_in_named = r#"
name: bad-cast
version: 0.1.0
description: ident cast in named params must fail structurally
inputs:
  project_id:
    type: int(1..)
    example: 1
queries:
  - id: q
    named: file_definitions
    parameters:
      project_id: $project_id | ident
      file_path: "a.rs"
"#;
    assert!(Playbook::from_yaml("bad-cast.yaml", ident_in_named).is_err());

    let abs_out = r#"
name: abs-out
version: 0.1.0
description: Absolute output path must fail
queries:
  - id: q
    named: my_mrs_with_pipelines
output:
  target: file
  path: /tmp/evil.txt
"#;
    assert!(Playbook::from_yaml("abs-out.yaml", abs_out).is_err());

    let multiline_when = r#"
name: multi-when
version: 0.1.0
description: Multiline when and negative int cast and tab in gql braced var
inputs:
  a:
    type: bool = true
    example: true
  b:
    type: bool = true
    example: true
  offset:
    type: int(-10..10) = -1
    example: -1
queries:
  - id: q
    when: |
      a &&
      b
    gql: "MATCH (u:User) WHERE u.id = ${offset\t| int} RETURN u LIMIT 1"
"#;
    let mp = Playbook::from_yaml("multi-when.yaml", multiline_when).unwrap();
    let mut null_supplied = Map::new();
    null_supplied.insert("offset".into(), Value::Null);
    let rendered = render_playbook(&mp, &null_supplied).unwrap();
    assert_eq!(rendered.inputs.get("offset"), Some(&json!(-1)));
    assert_eq!(rendered.steps.len(), 1);
    match &rendered.steps[0].query {
        RenderedQuery::Gql { query } => assert!(query.contains("u.id = -1")),
        other => panic!("expected gql, got {other:?}"),
    }

    let tmp = tempfile::tempdir().unwrap();
    let user_dir = tmp.path().join("user_playbooks");
    let repo_dir = tmp.path().join("repo");
    let repo_pbs = repo_dir.join(".orbit/playbooks");
    std::fs::create_dir_all(&user_dir).unwrap();
    std::fs::create_dir_all(&repo_pbs).unwrap();
    std::fs::create_dir_all(repo_dir.join(".git")).unwrap();
    std::fs::create_dir_all(repo_pbs.join("subdir.yaml")).unwrap();

    std::fs::write(
        user_dir.join("user-only.yaml"),
        "name: user-only\nversion: 0.1.0\ndescription: User playbook\nqueries:\n  - id: q\n    named: my_mrs_with_pipelines\n",
    )
    .unwrap();
    std::fs::write(repo_pbs.join("broken.yaml"), "not: [valid").unwrap();
    std::fs::write(
        repo_pbs.join("dup.yaml"),
        "name: dup\nversion: 1.0.0\ndescription: First dup\nqueries:\n  - id: q\n    named: my_mrs_with_pipelines\n",
    )
    .unwrap();
    std::fs::write(
        repo_pbs.join("dup.yml"),
        "name: dup\nversion: 2.0.0\ndescription: Second dup\nqueries:\n  - id: q\n    named: my_mrs_with_pipelines\n",
    )
    .unwrap();

    let report = playbooks::discover_playbooks_tolerant(&repo_dir, Some(&user_dir)).unwrap();
    assert!(
        report
            .playbooks
            .iter()
            .any(|p| p.playbook.name == "user-only" && p.source.label() == "user")
    );
    assert!(
        report
            .errors
            .iter()
            .any(|e| e.message.contains("duplicate playbook"))
    );
    assert!(
        report
            .errors
            .iter()
            .any(|e| e.path.ends_with("broken.yaml"))
    );
}
