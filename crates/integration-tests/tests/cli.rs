use std::path::Path;

#[test]
fn yaml_cli_cases() {
    integration_testkit::cli::run_dir(&Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/cli"));
}
