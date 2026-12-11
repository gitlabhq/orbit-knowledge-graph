use std::io::Write;
use std::path::Path;

use flate2::Compression;
use flate2::write::GzEncoder;
use orbit_utils::archive::extract_tar_gz;
use orbit_utils::fs_walk::{Decision, FileInventoryEntry, FileLabel, FileStreamHooks, StreamError};

struct ParseAll;
impl FileStreamHooks for ParseAll {}

struct TestFilter;
impl FileStreamHooks for TestFilter {
    fn on_header(&mut self, f: &FileInventoryEntry) -> Option<(Decision, FileLabel)> {
        (Path::new(&f.path).extension().and_then(|e| e.to_str()) == Some("png"))
            .then_some((Decision::ListOnly, FileLabel::default()))
    }
    fn on_content(&mut self, _f: &FileInventoryEntry, content: &[u8]) -> (Decision, FileLabel) {
        if content.contains(&0) {
            (Decision::ListOnly, FileLabel::default())
        } else {
            (Decision::Parse, FileLabel::default())
        }
    }
}

enum Entry<'a> {
    File(&'a str, &'a [u8]),
    Symlink(&'a str, &'a str),
    Dir(&'a str),
}

fn build_archive(entries: &[Entry]) -> Vec<u8> {
    let mut tb = tar::Builder::new(Vec::new());
    for entry in entries {
        match entry {
            Entry::File(path, content) => {
                let mut h = tar::Header::new_gnu();
                h.set_size(content.len() as u64);
                h.set_mode(0o644);
                h.set_cksum();
                tb.append_data(&mut h, path, *content).unwrap();
            }
            Entry::Symlink(path, target) => {
                let mut h = tar::Header::new_gnu();
                h.set_entry_type(tar::EntryType::Symlink);
                h.set_size(0);
                h.set_mode(0o777);
                if target.is_empty() {
                    h.set_path(path).unwrap();
                    h.set_cksum();
                    tb.append(&h, std::io::empty()).unwrap();
                } else {
                    h.set_cksum();
                    tb.append_link(&mut h, *path, *target).unwrap();
                }
            }
            Entry::Dir(path) => {
                let mut h = tar::Header::new_gnu();
                h.set_entry_type(tar::EntryType::Directory);
                h.set_size(0);
                h.set_mode(0o755);
                h.set_cksum();
                tb.append_data(&mut h, path, std::io::empty()).unwrap();
            }
        }
    }
    let tar_bytes = tb.into_inner().unwrap();
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    enc.write_all(&tar_bytes).unwrap();
    enc.finish().unwrap()
}

fn paths(inv: &[FileInventoryEntry]) -> Vec<&str> {
    inv.iter().map(|e| e.path.as_str()).collect()
}

#[test]
fn extracts_and_strips_archive_root() {
    let dir = tempfile::tempdir().unwrap();
    let data = build_archive(&[
        Entry::File("project-main/src/main.rs", b"fn main() {}"),
        Entry::File("project-main/src/lib.rs", b"pub mod lib;"),
    ]);
    extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("src/main.rs")).unwrap(),
        "fn main() {}"
    );
    assert!(!dir.path().join("project-main").exists());
}

#[test]
fn skips_pax_global_and_per_file_headers() {
    let dir = tempfile::tempdir().unwrap();
    let mut tb = tar::Builder::new(Vec::new());
    for (ty, name, body) in [
        (
            tar::EntryType::XGlobalHeader,
            "pax_global_header",
            b"comment=x\n".as_slice(),
        ),
        (
            tar::EntryType::XHeader,
            "PaxHeader/main.rs",
            b"path=project-main/src/main.rs\n",
        ),
    ] {
        let mut h = tar::Header::new_gnu();
        h.set_entry_type(ty);
        h.set_size(body.len() as u64);
        h.set_mode(0o644);
        h.set_cksum();
        tb.append_data(&mut h, name, body).unwrap();
    }
    let content = b"fn main() {}";
    let mut h = tar::Header::new_gnu();
    h.set_size(content.len() as u64);
    h.set_mode(0o644);
    h.set_cksum();
    tb.append_data(&mut h, "project-main/src/main.rs", &content[..])
        .unwrap();
    let tar_bytes = tb.into_inner().unwrap();
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    enc.write_all(&tar_bytes).unwrap();
    let data = enc.finish().unwrap();

    extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("src/main.rs")).unwrap(),
        "fn main() {}"
    );
}

#[test]
fn skips_entry_outside_archive_root_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let data = build_archive(&[
        Entry::File("root-a/file1.rs", b"a"),
        Entry::File("root-b/file2.rs", b"b"),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["file1.rs"]);
    assert!(dir.path().join("file1.rs").exists());
}

#[test]
fn skips_entry_whose_name_is_too_long_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let long_name = "z".repeat(500);
    let data = build_archive(&[
        Entry::File("project-main/src/main.rs", b"fn main() {}"),
        Entry::File(&format!("project-main/{long_name}.rs"), b"unwritable"),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["src/main.rs"]);
    assert!(dir.path().join("src/main.rs").exists());
}

#[test]
fn skips_entry_whose_directory_name_is_too_long_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let long_dir = "z".repeat(500);
    let data = build_archive(&[
        Entry::File("project-main/src/main.rs", b"fn main() {}"),
        Entry::File(&format!("project-main/{long_dir}/f.rs"), b"unwritable"),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["src/main.rs"]);
    assert!(dir.path().join("src/main.rs").exists());
}

#[test]
fn rejects_path_traversal() {
    let dir = tempfile::tempdir().unwrap();
    let mut tb = tar::Builder::new(Vec::new());
    let content = b"malicious";
    let mut h = tar::Header::new_gnu();
    h.set_size(content.len() as u64);
    h.set_mode(0o644);
    h.set_entry_type(tar::EntryType::Regular);
    let path = "root/../../escape.txt";
    let raw = h.as_mut_bytes();
    raw[..path.len()].copy_from_slice(path.as_bytes());
    h.set_cksum();
    tb.append(&h, std::io::Cursor::new(content)).unwrap();
    let tar_bytes = tb.into_inner().unwrap();
    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    enc.write_all(&tar_bytes).unwrap();
    let data = enc.finish().unwrap();

    let err = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap_err();
    assert!(err.to_string().contains("path traversal"), "got: {err}");
}

#[test]
fn skips_symlink_escaping_target_directory() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let data = build_archive(&[
        Entry::File("root/legit.txt", b"hello"),
        Entry::Symlink("root/escape", outside.path().to_str().unwrap()),
    ]);
    extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("legit.txt")).unwrap(),
        "hello"
    );
    assert!(!dir.path().join("escape").exists());
}

#[test]
fn removes_skipped_symlinks_from_inventory() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let data = build_archive(&[
        Entry::File("root/legit.txt", b"hello"),
        Entry::Symlink("root/escape", outside.path().to_str().unwrap()),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["legit.txt"]);
}

#[test]
fn allows_valid_internal_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let data = build_archive(&[
        Entry::File("root/src/lib.rs", b"real content"),
        Entry::Symlink("root/bin/run", "../src/lib.rs"),
    ]);
    extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(
        std::fs::read_to_string(dir.path().join("bin/run")).unwrap(),
        "real content"
    );
}

#[cfg(unix)]
#[test]
fn skips_symlink_with_empty_target_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let data = build_archive(&[
        Entry::File("project-main/src/main.rs", b"fn main() {}"),
        Entry::Symlink("project-main/empty_link", ""),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["src/main.rs"]);
    assert!(dir.path().join("src/main.rs").exists());
    assert!(dir.path().join("empty_link").symlink_metadata().is_err());
}

#[cfg(unix)]
#[test]
fn skips_symlink_with_target_too_long_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let long_target = "a".repeat(4096);
    let data = build_archive(&[
        Entry::File("project-main/src/main.rs", b"fn main() {}"),
        Entry::Symlink("project-main/long_target_link", &long_target),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["src/main.rs"]);
    assert!(dir.path().join("src/main.rs").exists());
    assert!(
        dir.path()
            .join("long_target_link")
            .symlink_metadata()
            .is_err()
    );
}

#[cfg(unix)]
#[test]
fn skips_symlink_whose_name_is_too_long_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let long_name = "z".repeat(300);
    let data = build_archive(&[
        Entry::File("project-main/src/main.rs", b"fn main() {}"),
        Entry::Symlink(&format!("project-main/{long_name}"), "src/main.rs"),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["src/main.rs"]);
    assert!(dir.path().join("src/main.rs").exists());
}

#[cfg(unix)]
#[test]
fn skips_symlink_whose_directory_name_is_too_long_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let long_dir = "z".repeat(300);
    let data = build_archive(&[
        Entry::File("project-main/src/main.rs", b"fn main() {}"),
        Entry::Symlink(&format!("project-main/{long_dir}/link"), "../src/main.rs"),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["src/main.rs"]);
    assert!(dir.path().join("src/main.rs").exists());
}

#[cfg(unix)]
#[test]
fn skips_symlink_whose_full_path_is_too_long_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let deep_dir = std::iter::repeat_n("d".repeat(200), 22)
        .collect::<Vec<_>>()
        .join("/");
    let data = build_archive(&[
        Entry::File("project-main/src/main.rs", b"fn main() {}"),
        Entry::Symlink(&format!("project-main/{deep_dir}/link"), "src/main.rs"),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["src/main.rs"]);
    assert!(dir.path().join("src/main.rs").exists());
}

#[cfg(unix)]
#[test]
fn skips_duplicate_symlink_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let data = build_archive(&[
        Entry::File("project-main/src/main.rs", b"fn main() {}"),
        Entry::Symlink("project-main/dup_link", "src/main.rs"),
        Entry::Symlink("project-main/dup_link", "src/other.rs"),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["dup_link", "src/main.rs"]);
    assert_eq!(
        std::fs::read_to_string(dir.path().join("dup_link")).unwrap(),
        "fn main() {}"
    );
}

#[cfg(unix)]
#[test]
fn skips_symlink_colliding_with_directory_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let data = build_archive(&[
        Entry::Dir("project-main/sub"),
        Entry::File("project-main/sub/main.rs", b"fn main() {}"),
        Entry::Symlink("project-main/sub", "other"),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["sub/main.rs"]);
    assert!(dir.path().join("sub/main.rs").exists());
}

#[cfg(unix)]
#[test]
fn skips_symlink_colliding_with_file_and_keeps_the_rest() {
    let dir = tempfile::tempdir().unwrap();
    let data = build_archive(&[
        Entry::File("project-main/src/main.rs", b"fn main() {}"),
        Entry::Symlink("project-main/src/main.rs", "other"),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(paths(&inv), vec!["src/main.rs"]);
    assert_eq!(
        std::fs::read_to_string(dir.path().join("src/main.rs")).unwrap(),
        "fn main() {}"
    );
}

#[cfg(unix)]
#[test]
fn rejects_deferred_symlink_traversal_through_escaping_symlink() {
    let dir = tempfile::tempdir().unwrap();
    let outside = tempfile::tempdir().unwrap();
    let data = build_archive(&[
        Entry::Symlink("project-main/escape", outside.path().to_str().unwrap()),
        Entry::Symlink("project-main/escape/sub/link", "target"),
    ]);
    let err = extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap_err();
    match err {
        StreamError::Io(io_err) => {
            assert_eq!(io_err.kind(), std::io::ErrorKind::PermissionDenied);
        }
        other => panic!("expected PermissionDenied Io error, got: {other:?}"),
    }
    assert!(
        !outside.path().join("sub").exists(),
        "must not create directories outside root via deferred symlink"
    );
}

#[test]
fn empty_and_truncated_bodies_are_classified_empty() {
    let dir = tempfile::tempdir().unwrap();
    assert!(matches!(
        extract_tar_gz(&[][..], dir.path(), &mut ParseAll),
        Err(StreamError::Empty)
    ));
    let full = build_archive(&[Entry::File("project-main/src/main.rs", b"fn main() {}")]);
    let truncated = &full[..full.len() / 2];
    assert!(matches!(
        extract_tar_gz(truncated, dir.path(), &mut ParseAll),
        Err(StreamError::Empty)
    ));
}

#[test]
fn list_only_files_are_recorded_but_not_written() {
    let dir = tempfile::tempdir().unwrap();
    let data = build_archive(&[
        Entry::File("project-main/src/main.rs", b"fn main() {}"),
        Entry::File("project-main/assets/logo.png", b"\x89PNGdata"),
        Entry::File("project-main/model/weights.onnx", b"\x00\x01\x02blob"),
    ]);
    let inv = extract_tar_gz(&data[..], dir.path(), &mut TestFilter).unwrap();

    assert_eq!(
        paths(&inv),
        vec!["assets/logo.png", "model/weights.onnx", "src/main.rs"]
    );
    assert_eq!(
        inv.iter()
            .find(|e| e.path == "src/main.rs")
            .unwrap()
            .decision,
        Decision::Parse
    );
    assert_eq!(
        inv.iter()
            .find(|e| e.path == "assets/logo.png")
            .unwrap()
            .decision,
        Decision::ListOnly
    );
    assert_eq!(
        inv.iter()
            .find(|e| e.path == "model/weights.onnx")
            .unwrap()
            .decision,
        Decision::ListOnly
    );
    assert!(dir.path().join("src/main.rs").exists());
    assert!(!dir.path().join("assets/logo.png").exists());
    assert!(!dir.path().join("model/weights.onnx").exists());
}

#[test]
fn text_file_larger_than_sniff_window_is_written_in_full() {
    let dir = tempfile::tempdir().unwrap();
    let body: Vec<u8> = (0..12_000).map(|i| ((i % 254) + 1) as u8).collect();
    let data = build_archive(&[Entry::File("project-main/big.txt", &body)]);
    extract_tar_gz(&data[..], dir.path(), &mut ParseAll).unwrap();
    assert_eq!(std::fs::read(dir.path().join("big.txt")).unwrap(), body);
}

struct MaxSize(u64);
impl FileStreamHooks for MaxSize {
    fn on_header(&mut self, f: &FileInventoryEntry) -> Option<(Decision, FileLabel)> {
        (f.size > self.0).then_some((Decision::ListOnly, FileLabel::default()))
    }
}

#[test]
fn oversize_entry_is_filtered_when_the_size_comes_from_a_pax_record() {
    let dir = tempfile::tempdir().unwrap();
    let body = vec![b'a'; 4096];

    let mut tb = tar::Builder::new(Vec::new());
    let pax = &b"13 size=4096\n"[..];
    let mut ph = tar::Header::new_gnu();
    ph.set_entry_type(tar::EntryType::XHeader);
    ph.set_size(pax.len() as u64);
    ph.set_mode(0o644);
    tb.append_data(&mut ph, "PaxHeaders/size", pax).unwrap();

    let mut h = tar::Header::new_gnu();
    h.set_size(0);
    h.set_mode(0o644);
    tb.append_data(&mut h, "project-main/big.txt", &body[..])
        .unwrap();

    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
    enc.write_all(&tb.into_inner().unwrap()).unwrap();
    let data = enc.finish().unwrap();

    let inv = extract_tar_gz(&data[..], dir.path(), &mut MaxSize(64)).unwrap();

    assert_eq!(paths(&inv), vec!["big.txt"]);
    assert_eq!(inv[0].size, 4096);
    assert_eq!(inv[0].decision, Decision::ListOnly);
    assert!(!dir.path().join("big.txt").exists());
}
