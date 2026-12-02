use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::Command;
use std::time::{Duration, Instant};

use serde_json::Value;

const ACCEPT_TIMEOUT: Duration = Duration::from_secs(10);

fn orbit() -> Command {
    Command::new(env!("CARGO_BIN_EXE_orbit"))
}

fn accept_within(listener: &TcpListener, timeout: Duration) -> TcpStream {
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + timeout;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                return stream;
            }
            Err(err) if err.kind() == ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "timed out waiting for mock HTTP connection"
                );
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(err) => panic!("mock accept failed: {err}"),
        }
    }
}

fn spawn_mock(n: usize, body: &'static str) -> (String, std::thread::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = std::thread::spawn(move || {
        (0..n)
            .map(|_| {
                let mut s = accept_within(&listener, ACCEPT_TIMEOUT);
                let mut buf = [0u8; 8192];
                let len = s.read(&mut buf).unwrap();
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                s.write_all(resp.as_bytes()).unwrap();
                String::from_utf8_lossy(&buf[..len]).into_owned()
            })
            .collect()
    });
    (format!("http://{addr}"), handle)
}

#[test]
fn playbook_cli_commands_and_safety_guards() {
    let tmp = tempfile::tempdir().unwrap();
    let (cwd, repo) = (tmp.path().join("cwd"), tmp.path().join("repo"));
    let pbs = repo.join(".orbit/playbooks");
    for d in [&cwd, &pbs, &repo.join(".git")] {
        std::fs::create_dir_all(d).unwrap();
    }

    std::fs::write(
        pbs.join("team-check.yaml"),
        "name: team-check\nversion: 1.0.0\ndescription: Team playbook with YAML-pinned input\ninputs:\n  username: aalgutifan\nqueries:\n  - id: authored\n    gql: MATCH (u:User)-[:AUTHORED]->(mr:MergeRequest) WHERE u.username = $username RETURN u.username, mr.iid LIMIT 5\nprompt: Review MRs for $username\n",
    )
    .unwrap();

    let list = orbit()
        .args(["playbook", "list", "--json", "--repo"])
        .arg(&repo)
        .output()
        .unwrap();
    assert!(list.status.success());
    let list_json: Value = serde_json::from_slice(&list.stdout).unwrap();
    let names: Vec<&str> = list_json["playbooks"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|p| p["playbook"]["name"].as_str())
        .collect();
    for expected in [
        "change-impact",
        "ci-failure-triage",
        "mr-blast-radius",
        "mr-brief",
        "review-gaps",
        "security-posture",
        "team-check",
    ] {
        assert!(names.contains(&expected), "missing {expected}");
    }

    let check = orbit()
        .args(["playbook", "check", "--json", "--repo"])
        .arg(&repo)
        .output()
        .unwrap();
    assert!(check.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&check.stdout).unwrap()["checked"],
        7
    );

    let dry = orbit()
        .args(["playbook", "run", "team-check", "--dry-run", "--repo"])
        .arg(&repo)
        .output()
        .unwrap();
    assert!(dry.status.success());
    let dry_json: Value = serde_json::from_slice(&dry.stdout).unwrap();
    assert_eq!(dry_json["inputs"]["username"], "aalgutifan");
    assert_eq!(dry_json["requests"][0]["path"], "/api/v4/orbit/query");

    let (base_url, server) = spawn_mock(2, r#"{"query_type":"traversal","nodes":[{"id":"1"}]}"#);
    let out_file = tmp.path().join("out.json");
    let run = orbit()
        .args([
            "playbook",
            "run",
            "change-impact",
            "-i",
            "project_id=77960826",
            "-i",
            "file_path=src/lib.rs",
            "--response-format",
            "raw",
            "-o",
            out_file.to_str().unwrap(),
        ])
        .env("ORBIT_API_BASE_URL", &base_url)
        .env("ORBIT_AUTH_HEADER_NAME", "PRIVATE-TOKEN")
        .env("ORBIT_AUTH_HEADER_VALUE", "test-token")
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&run.stderr)
    );
    let reqs = server.join().unwrap();
    assert!(reqs[0].starts_with("POST /api/v4/orbit/query/file_definitions "));
    assert!(
        reqs[0]
            .to_ascii_lowercase()
            .contains("x-orbit-playbook: change-impact")
    );
    assert!(reqs[1].starts_with("POST /api/v4/orbit/query/file_definition_callers "));
    let written: Value =
        serde_json::from_str(&std::fs::read_to_string(&out_file).unwrap()).unwrap();
    assert_eq!(written["steps"].as_array().unwrap().len(), 2);

    std::fs::write(cwd.join("mr-brief"), "decoy").unwrap();
    let show = orbit()
        .current_dir(&cwd)
        .args(["playbook", "show", "mr-brief", "--json", "--repo"])
        .arg(&repo)
        .output()
        .unwrap();
    assert!(show.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&show.stdout).unwrap()["source"]["kind"],
        "gitlab"
    );

    let target = repo.join("no-write.txt");
    std::fs::write(pbs.join("file-target.yaml"), "name: file-target\nversion: 0.1.0\ndescription: File target\nqueries:\n  - id: q\n    named: my_mrs_with_pipelines\noutput:\n  target: file\n  path: no-write.txt\n").unwrap();
    let (base2, s2) = spawn_mock(1, "query_type: traversal\n");
    let run2 = orbit()
        .args(["playbook", "run", "file-target", "--repo"])
        .arg(&repo)
        .env("ORBIT_API_BASE_URL", &base2)
        .env("ORBIT_AUTH_HEADER_NAME", "PRIVATE-TOKEN")
        .env("ORBIT_AUTH_HEADER_VALUE", "t")
        .output()
        .unwrap();
    assert!(
        run2.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&run2.stderr)
    );
    s2.join().unwrap();
    assert!(!target.exists());

    std::fs::write(pbs.join("mr-brief.yaml"), "broken: [override").unwrap();
    assert!(
        !orbit()
            .args(["playbook", "show", "mr-brief", "--repo"])
            .arg(&repo)
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        !orbit()
            .args(["playbook", "check", "--json", "--repo"])
            .arg(&repo)
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(
        !orbit()
            .args(["playbook", "list", "--repo", "/tmp/orbit-missing-999"])
            .output()
            .unwrap()
            .status
            .success()
    );
}
