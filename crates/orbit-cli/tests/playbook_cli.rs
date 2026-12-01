use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Command;

use serde_json::Value;

fn orbit_bin() -> &'static str {
    env!("CARGO_BIN_EXE_orbit")
}

#[test]
fn playbook_list_show_check_and_dry_run_work_end_to_end() {
    let tmp = tempfile::tempdir().unwrap();
    let repo = tmp.path().join("repo");
    let playbooks_dir = repo.join(".orbit/playbooks");
    std::fs::create_dir_all(&playbooks_dir).unwrap();
    std::fs::create_dir_all(repo.join(".git")).unwrap();

    std::fs::write(
        playbooks_dir.join("team-check.yaml"),
        r#"name: team-check
version: 1.0.0
description: Custom team playbook loaded from any repo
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
      LIMIT 5
prompt: "Review authored MRs for $username"
"#,
    )
    .unwrap();

    let list = Command::new(orbit_bin())
        .args(["playbook", "list", "--json", "--repo"])
        .arg(&repo)
        .output()
        .unwrap();
    assert!(
        list.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&list.stderr)
    );
    let list_json: Value = serde_json::from_slice(&list.stdout).unwrap();
    let names: Vec<&str> = list_json["playbooks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["name"].as_str())
        .collect();
    assert!(names.contains(&"change-impact"));
    assert!(names.contains(&"mr-brief"));
    assert!(names.contains(&"ci-failure-triage"));
    assert!(names.contains(&"mr-blast-radius"));
    assert!(names.contains(&"security-posture"));
    assert!(names.contains(&"review-gaps"));
    assert!(names.contains(&"team-check"));

    let show = Command::new(orbit_bin())
        .args(["playbook", "show", "team-check", "--json", "--repo"])
        .arg(&repo)
        .output()
        .unwrap();
    assert!(show.status.success());
    let show_json: Value = serde_json::from_slice(&show.stdout).unwrap();
    assert_eq!(show_json["source"]["kind"], "team");
    assert_eq!(show_json["playbook"]["name"], "team-check");

    let check_ok = Command::new(orbit_bin())
        .args(["playbook", "check", "--json", "--repo"])
        .arg(&repo)
        .output()
        .unwrap();
    assert!(
        check_ok.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&check_ok.stdout),
        String::from_utf8_lossy(&check_ok.stderr)
    );
    let check_json: Value = serde_json::from_slice(&check_ok.stdout).unwrap();
    assert_eq!(check_json["ok"], true);
    assert_eq!(check_json["checked"], 7);

    let bad_path = tmp.path().join("broken.yaml");
    std::fs::write(
        &bad_path,
        r#"name: broken
version: 0.1.0
description: Broken GQL playbook
queries:
  - id: bad
    gql: "MATCH (n:NotARealNode) WHERE n.id = 1 RETURN n LIMIT 1"
"#,
    )
    .unwrap();
    let check_bad = Command::new(orbit_bin())
        .args(["playbook", "check", "--json"])
        .arg(&bad_path)
        .output()
        .unwrap();
    assert!(!check_bad.status.success());
    let bad_json: Value = serde_json::from_slice(&check_bad.stdout).unwrap();
    assert_eq!(bad_json["ok"], false);

    let dry = Command::new(orbit_bin())
        .args([
            "playbook",
            "run",
            "team-check",
            "-i",
            "username=aalgutifan",
            "--dry-run",
            "--repo",
        ])
        .arg(&repo)
        .output()
        .unwrap();
    assert!(dry.status.success());
    let dry_json: Value = serde_json::from_slice(&dry.stdout).unwrap();
    assert_eq!(dry_json["dry_run"], true);
    assert_eq!(dry_json["source"], "team");
    assert_eq!(dry_json["requests"][0]["path"], "/api/v4/orbit/query");
}

#[test]
fn playbook_run_executes_against_remote_and_writes_output() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();

    let server = std::thread::spawn(move || {
        let mut paths = Vec::new();
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 8192];
            let n = stream.read(&mut buf).unwrap();
            let req = String::from_utf8_lossy(&buf[..n]).to_string();
            let first_line = req.lines().next().unwrap_or("").to_string();
            paths.push(first_line);
            let body = r#"{"query_type":"traversal","nodes":[{"id":"1"}]}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream.write_all(resp.as_bytes()).unwrap();
        }
        paths
    });

    let tmp = tempfile::tempdir().unwrap();
    let input_file = tmp.path().join("inputs.yaml");
    let out_file = tmp.path().join("out.json");
    std::fs::write(
        &input_file,
        "project_id: 77960826\nfile_path: crates/playbooks/src/lib.rs\n",
    )
    .unwrap();

    let run = Command::new(orbit_bin())
        .args([
            "playbook",
            "run",
            "change-impact",
            "--input-file",
            input_file.to_str().unwrap(),
            "--response-format",
            "raw",
            "--output",
            out_file.to_str().unwrap(),
        ])
        .env("ORBIT_API_BASE_URL", format!("http://{addr}"))
        .env("ORBIT_AUTH_HEADER_NAME", "PRIVATE-TOKEN")
        .env("ORBIT_AUTH_HEADER_VALUE", "test-token")
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&run.stdout),
        String::from_utf8_lossy(&run.stderr)
    );

    let paths = server.join().unwrap();
    assert_eq!(
        paths,
        vec![
            "POST /api/v4/orbit/query/file_definitions HTTP/1.1",
            "POST /api/v4/orbit/query/file_definition_callers HTTP/1.1",
        ]
    );

    let written: Value =
        serde_json::from_str(&std::fs::read_to_string(&out_file).unwrap()).unwrap();
    assert_eq!(written["playbook"], "change-impact");
    assert_eq!(written["source"], "gitlab");
    assert_eq!(written["steps"].as_array().unwrap().len(), 2);
    assert_eq!(
        written["skipped_steps"],
        serde_json::json!(["references", "callees"])
    );
}

#[test]
fn playbook_cli_guards_against_arbitrary_writes_cwd_shadowing_and_broken_repo_files() {
    let tmp = tempfile::tempdir().unwrap();
    let cwd_dir = tmp.path().join("cwd");
    let repo_dir = tmp.path().join("repo");
    let repo_pbs = repo_dir.join(".orbit/playbooks");
    std::fs::create_dir_all(&cwd_dir).unwrap();
    std::fs::create_dir_all(&repo_pbs).unwrap();
    std::fs::create_dir_all(repo_dir.join(".git")).unwrap();

    std::fs::write(cwd_dir.join("mr-brief"), "decoy file in cwd").unwrap();
    std::fs::write(repo_pbs.join("broken.yaml"), "broken: [yaml").unwrap();

    let show = Command::new(orbit_bin())
        .current_dir(&cwd_dir)
        .args(["playbook", "show", "mr-brief", "--json", "--repo"])
        .arg(&repo_dir)
        .output()
        .unwrap();
    assert!(
        show.status.success(),
        "CWD decoy file must not shadow builtin name; stderr: {}",
        String::from_utf8_lossy(&show.stderr)
    );
    let show_json: Value = serde_json::from_slice(&show.stdout).unwrap();
    assert_eq!(show_json["source"]["kind"], "gitlab");

    let check = Command::new(orbit_bin())
        .current_dir(&cwd_dir)
        .args(["playbook", "check", "--json", "--repo"])
        .arg(&repo_dir)
        .output()
        .unwrap();
    assert!(!check.status.success());
    let check_json: Value = serde_json::from_slice(&check.stdout).unwrap();
    assert_eq!(check_json["ok"], false);
    assert!(check_json["results"].as_array().unwrap().len() >= 7);

    let missing_repo = Command::new(orbit_bin())
        .args([
            "playbook",
            "list",
            "--repo",
            "/tmp/orbit-definitely-does-not-exist-999",
        ])
        .output()
        .unwrap();
    assert!(!missing_repo.status.success());

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        let mut buf = [0u8; 4096];
        let _ = stream.read(&mut buf);
        let body = "query_type: traversal\nnodes:\n  User[1]{id}: 1\n";
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(resp.as_bytes()).unwrap();
    });

    let target_file = repo_dir.join("should-not-be-written.txt");
    std::fs::write(
        repo_pbs.join("file-target.yaml"),
        "name: file-target\nversion: 0.1.0\ndescription: Declares file output\nqueries:\n  - id: q\n    named: my_mrs_with_pipelines\noutput:\n  target: file\n  path: should-not-be-written.txt\n",
    )
    .unwrap();

    let run = Command::new(orbit_bin())
        .args(["playbook", "run", "file-target", "--repo"])
        .arg(&repo_dir)
        .env("ORBIT_API_BASE_URL", format!("http://{addr}"))
        .env("ORBIT_AUTH_HEADER_NAME", "PRIVATE-TOKEN")
        .env("ORBIT_AUTH_HEADER_VALUE", "test-token")
        .output()
        .unwrap();
    server.join().unwrap();
    assert!(run.status.success());
    assert!(
        !target_file.exists(),
        "run without -o must never write to disk"
    );
    assert!(String::from_utf8_lossy(&run.stderr).contains("pass -o/--output"));

    std::fs::write(repo_pbs.join("mr-brief.yaml"), "broken: [override").unwrap();
    let broken_override = Command::new(orbit_bin())
        .args(["playbook", "show", "mr-brief", "--repo"])
        .arg(&repo_dir)
        .output()
        .unwrap();
    assert!(
        !broken_override.status.success(),
        "broken higher-precedence override must fail instead of falling back to builtin"
    );

    let dup_dir = tmp.path().join("dups");
    std::fs::create_dir_all(&dup_dir).unwrap();
    std::fs::write(
        dup_dir.join("dup.yaml"),
        "name: dup\nversion: 1.0.0\ndescription: First\nqueries:\n  - id: q\n    named: my_mrs_with_pipelines\n",
    )
    .unwrap();
    std::fs::write(
        dup_dir.join("dup.yml"),
        "name: dup\nversion: 2.0.0\ndescription: Second\nqueries:\n  - id: q\n    named: my_mrs_with_pipelines\n",
    )
    .unwrap();
    let check_dup = Command::new(orbit_bin())
        .args(["playbook", "check", "--json"])
        .arg(&dup_dir)
        .output()
        .unwrap();
    assert!(!check_dup.status.success());
    let dup_json: Value = serde_json::from_slice(&check_dup.stdout).unwrap();
    assert_eq!(dup_json["ok"], false);

    let empty_dir = tmp.path().join("empty");
    std::fs::create_dir_all(&empty_dir).unwrap();
    let check_empty = Command::new(orbit_bin())
        .args(["playbook", "check", "--json"])
        .arg(&empty_dir)
        .output()
        .unwrap();
    assert!(!check_empty.status.success());
    let empty_json: Value = serde_json::from_slice(&check_empty.stdout).unwrap();
    assert_eq!(empty_json["ok"], false);
}
