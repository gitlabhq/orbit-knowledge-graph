use std::sync::Arc;

use named_queries::NamedQueries;
use ontology::Ontology;
use playbooks::dsl::{BaseType, eval_when, parse_type_expr};
use playbooks::{
    Playbook, PlaybookSource, RenderedQuery, check_playbook, discover_playbooks, extract_step_vars,
    load_embedded, parse_cli_inputs, render_playbook, render_step_live, resolve_playbook,
};
use serde_json::{Map, Value, json};

fn pb_yaml(name: &str, body: &str) -> String {
    format!("name: {name}\nversion: 0.1.0\ndescription: Test {name}\n{body}")
}

#[test]
fn embedded_playbooks_all_pass_check() {
    let embedded = load_embedded().unwrap();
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
    let named = NamedQueries::load_embedded().unwrap();
    let ontology = Arc::new(Ontology::load_embedded().unwrap());
    for pb in &embedded {
        let report = check_playbook(pb, &named, &ontology);
        assert!(report.ok, "`{}` failed: {:?}", pb.name, report.errors);
        assert!(!report.steps.is_empty());
    }
}

#[test]
fn pest_dsl_types_when_and_bare_yaml_inputs_work() {
    let ranged = parse_type_expr("int(1..500) = 50").unwrap();
    assert!(ranged.optional && ranged.default == Some(json!(50)));
    assert_eq!(
        ranged.base,
        BaseType::Int {
            min: Some(1),
            max: Some(500)
        }
    );
    assert!(ranged.base.validate("limit", &json!(1)).is_ok());
    assert!(ranged.base.validate("limit", &json!(0)).is_err());

    let enum_t = parse_type_expr("enum(low, medium, high)").unwrap();
    assert!(!enum_t.optional && enum_t.base.validate("sev", &json!("high")).is_ok());
    assert!(enum_t.base.validate("sev", &json!("critical")).is_err());

    let list_t = parse_type_expr("list<int(1..)>?").unwrap();
    assert!(list_t.optional && list_t.base.validate("ids", &json!([1, 2])).is_ok());
    assert!(list_t.base.validate("ids", &json!([1, 0])).is_err());

    let mut m = Map::from_iter([
        ("project_id".into(), json!(1)),
        ("draft".into(), json!(false)),
    ]);
    let decl = |k: &str| matches!(k, "project_id" | "ref" | "draft");
    assert!(eval_when("project_id && (ref || !draft)", &m, decl).unwrap());
    m.insert("draft".into(), json!(true));
    assert!(!eval_when("project_id && (ref || !draft)", &m, decl).unwrap());
    m.insert("ref".into(), json!("main"));
    assert!(eval_when("project_id && (ref || !draft)", &m, decl).unwrap());

    let pinned = Playbook::from_yaml(
        "pinned.yaml",
        &pb_yaml("pinned", "inputs:\n  project_id: 77960826\n  limit: 10\nqueries:\n  - id: q\n    gql: MATCH (p:Project) WHERE p.id = $project_id RETURN p.id LIMIT $limit\n"),
    )
    .unwrap();
    let r = render_playbook(&pinned, &Map::new(), true).unwrap();
    assert_eq!(r.inputs["project_id"], json!(77960826));
    assert!(
        matches!(&r.steps[0].query, RenderedQuery::Gql { query } if query.contains("77960826") && query.contains("LIMIT 10"))
    );
    let overridden = parse_cli_inputs(&pinned, &["limit=5".into()]).unwrap();
    assert_eq!(
        render_playbook(&pinned, &overridden, true).unwrap().inputs["limit"],
        json!(5)
    );
}

#[test]
fn render_conditional_steps_casts_and_escaping() {
    let embedded = load_embedded().unwrap();
    let ci = embedded.iter().find(|p| p.name == "change-impact").unwrap();
    let base = parse_cli_inputs(
        ci,
        &["project_id=77960826".into(), "file_path=src/lib.rs".into()],
    )
    .unwrap();
    let r = render_playbook(ci, &base, true).unwrap();
    assert_eq!(r.steps.len(), 2);
    assert_eq!(r.skipped_steps, vec!["references", "callees"]);

    let full = parse_cli_inputs(
        ci,
        &[
            "project_id=77960826".into(),
            "file_path=src/lib.rs".into(),
            "definition_id=42".into(),
        ],
    )
    .unwrap();
    let rf = render_playbook(ci, &full, true).unwrap();
    assert_eq!(rf.steps.len(), 4);
    assert!(matches!(
        &rf.steps.iter().find(|s| s.id == "references").unwrap().query,
        RenderedQuery::Named { name, parameters } if name == "definition_references" && parameters.get("node_id") == Some(&json!("42"))
    ));

    let esc = Playbook::from_yaml(
        "esc.yaml",
        &pb_yaml("esc", "inputs:\n  name:\n    type: string\n    example: test\n  offset:\n    type: int(-10..10) = -1\n    example: -1\nqueries:\n  - id: q\n    when: |\n      name &&\n      offset\n    gql: MATCH (u:User) WHERE u.username = $name AND u.state = \"$lit\" AND u.id = ${offset\t| int} RETURN u LIMIT 1\n"),
    )
    .unwrap();
    let sup = Map::from_iter([
        ("name".into(), Value::String("a\n\"q\"\tb".into())),
        ("offset".into(), Value::Null),
    ]);
    let re = render_playbook(&esc, &sup, true).unwrap();
    assert_eq!(re.inputs["offset"], json!(-1));
    assert!(matches!(
        &re.steps[0].query,
        RenderedQuery::Gql { query } if query.contains(r#""a\n\"q\"\tb""#) && query.contains("\"$lit\"") && query.contains("u.id = -1")
    ));

    let blast = embedded
        .iter()
        .find(|p| p.name == "mr-blast-radius")
        .unwrap();
    let mut vars = Map::from_iter([
        ("mr_id".into(), json!(579210811)),
        ("limit".into(), json!(50)),
    ]);
    let changed_step = blast
        .queries
        .iter()
        .find(|s| s.id == "changed_files")
        .unwrap();
    let callers_step = blast
        .queries
        .iter()
        .find(|s| s.id == "touched_callers")
        .unwrap();
    assert!(
        render_step_live(blast, callers_step, &vars, true)
            .unwrap()
            .is_none()
    );
    extract_step_vars(
        changed_step,
        &json!({
            "result": {
                "nodes": [
                    {"type": "MergeRequest", "id": "579210811", "project_id": 77960826},
                    {"type": "MergeRequestDiffFile", "old_path": "crates/orbit-cli/src/main.rs"},
                    {"type": "MergeRequestDiffFile", "old_path": "crates/orbit-cli/src/remote/client.rs"}
                ]
            }
        }),
        &mut vars,
    );
    let rendered_callers = render_step_live(blast, callers_step, &vars, true)
        .unwrap()
        .unwrap();
    assert!(matches!(
        &rendered_callers.query,
        RenderedQuery::Gql { query }
            if query.contains("f.project_id = 77960826")
                && query.contains(r#"f.path IN ["crates/orbit-cli/src/main.rs","crates/orbit-cli/src/remote/client.rs"]"#)
    ));
}

#[test]
fn check_and_validation_catch_errors_and_malformed_templates() {
    let named = NamedQueries::load_embedded().unwrap();
    let ontology = Arc::new(Ontology::load_embedded().unwrap());
    let bad = Playbook::from_yaml(
        "broken.yaml",
        &pb_yaml("broken", "inputs:\n  flag:\n    type: bool = false\n    example: false\n  project_id: 1\nqueries:\n  - id: bad_named\n    when: flag\n    named: does_not_exist\n  - id: bad_params\n    named: file_definitions\n    parameters:\n      project_id: not-an-int\n      file_path: a.rs\n  - id: bad_gql\n    when: flag\n    gql: MATCH (x:FakeNode) WHERE x.id = $project_id RETURN x LIMIT 1\n"),
    )
    .unwrap();
    let report = check_playbook(&bad, &named, &ontology);
    assert!(!report.ok && report.errors.len() == 3);
    for id in ["bad_named", "bad_params", "bad_gql"] {
        assert!(report.errors.iter().any(|e| e.contains(id)));
    }

    for bad_prompt in ["$typo", "$userName", "${user | string}", "${user", "$User"] {
        let y = pb_yaml(
            "p",
            &format!(
                "inputs:\n  user: alice\nqueries:\n  - id: q\n    named: my_mrs_with_pipelines\nprompt: \"{bad_prompt}\"\n"
            ),
        );
        assert!(Playbook::from_yaml("p.yaml", &y).is_err());
    }
    for bad_gql in ["${user | nope}", "$userName", "${unclosed"] {
        let y = pb_yaml(
            "g",
            &format!(
                "inputs:\n  user: alice\nqueries:\n  - id: q\n    gql: \"MATCH (u:User) WHERE u.username = {bad_gql} RETURN u LIMIT 1\"\n"
            ),
        );
        assert!(Playbook::from_yaml("g.yaml", &y).is_err());
    }
    assert!(Playbook::from_yaml("x.yaml", &pb_yaml("x", "queries:\n  - id: q\n    named: my_mrs_with_pipelines\noutput:\n  target: file\n  path: /tmp/evil.txt\n")).is_err());
}

#[test]
fn discovery_precedence_duplicates_and_errors() {
    let tmp = tempfile::tempdir().unwrap();
    let (user_dir, repo) = (tmp.path().join("user"), tmp.path().join("repo"));
    let (nested, repo_pbs) = (repo.join("a/b"), repo.join(".orbit/playbooks"));
    for d in [
        &user_dir,
        &nested,
        &repo_pbs,
        &repo.join(".git"),
        &repo_pbs.join("dir.yaml"),
    ] {
        std::fs::create_dir_all(d).unwrap();
    }
    let min = |name: &str, ver: &str| {
        format!(
            "name: {name}\nversion: {ver}\ndescription: {name}\nqueries:\n  - id: q\n    named: my_mrs_with_pipelines\n"
        )
    };
    std::fs::write(user_dir.join("user-only.yaml"), min("user-only", "0.1.0")).unwrap();
    std::fs::write(repo_pbs.join("mr-brief.yaml"), min("mr-brief", "0.2.0")).unwrap();
    std::fs::write(repo_pbs.join("broken.yaml"), "bad: [").unwrap();
    std::fs::write(repo_pbs.join("dup.yaml"), min("dup", "1.0.0")).unwrap();
    std::fs::write(repo_pbs.join("dup.yml"), min("dup", "2.0.0")).unwrap();

    let report = discover_playbooks(&nested, Some(&user_dir)).unwrap();
    assert!(
        report
            .playbooks
            .iter()
            .any(|p| p.playbook.name == "mr-brief"
                && p.playbook.version == "0.2.0"
                && p.source.label() == "team")
    );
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
            .any(|(_, msg)| msg.contains("duplicate playbook"))
    );
    assert!(
        report
            .errors
            .iter()
            .any(|(path, _)| path.ends_with("broken.yaml"))
    );

    let explicit = resolve_playbook(
        user_dir.join("user-only.yaml").to_str().unwrap(),
        tmp.path(),
        &repo,
        None,
    )
    .unwrap();
    assert!(matches!(explicit.source, PlaybookSource::File { .. }));
    assert_eq!(
        resolve_playbook("ci-failure-triage", &nested, &nested, None)
            .unwrap()
            .source,
        PlaybookSource::Gitlab
    );
}
