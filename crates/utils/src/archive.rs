use std::ffi::OsString;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use flate2::read::GzDecoder;
use orbit_log_fields::warn;

use crate::fs_walk::{
    Decision, FileInventory, FileInventoryEntry, FileStreamHooks, StreamError, step,
};

struct DeferredSymlink {
    dest: PathBuf,
    target: PathBuf,
    meta: FileInventoryEntry,
}

pub fn extract_tar_gz<R: Read, H: FileStreamHooks>(
    reader: R,
    target_dir: &Path,
    hooks: &mut H,
) -> Result<FileInventory, StreamError> {
    std::fs::create_dir_all(target_dir)?;

    let mut archive = tar::Archive::new(GzDecoder::new(reader));
    let target_canonical = target_dir.canonicalize()?;

    let mut archive_root: Option<OsString> = None;

    // Symlinks are deferred until all regular files and directories exist, so no
    // symlink is on disk during the main loop to redirect a create_dir_all or
    // dest.exists() outside the target.
    let mut deferred_symlinks: Vec<DeferredSymlink> = Vec::new();
    let mut inventory = Vec::new();
    let mut content = Vec::new();

    let mut any_entry_seen = false;
    let entries = archive
        .entries()
        .map_err(|e| StreamError::Io(std::io::Error::other(e)))?;

    for entry in entries {
        let mut entry = match entry {
            Ok(e) => {
                any_entry_seen = true;
                e
            }
            Err(e) if !any_entry_seen && e.kind() == std::io::ErrorKind::UnexpectedEof => {
                warn!(
                    safe(ERROR_TYPE) = "archive_truncated",
                    expanded(ERROR_MESSAGE) = %e,
                    "archive stream truncated before first entry; treating as empty"
                );
                return Err(StreamError::Empty);
            }
            Err(e) => return Err(StreamError::Io(e)),
        };

        let entry_type = entry.header().entry_type();
        if entry_type == tar::EntryType::XGlobalHeader || entry_type == tar::EntryType::XHeader {
            continue;
        }

        let entry_path = entry.path().map_err(std::io::Error::other)?;
        let entry_path_str = entry_path.to_string_lossy();
        if entry_path_str == "/" || entry_path_str == "." || entry_path_str.is_empty() {
            continue;
        }
        let relative_path = entry_path.strip_prefix("/").unwrap_or(&entry_path);
        let relative_path = match strip_archive_root(relative_path, &mut archive_root) {
            Ok(path) => path,
            Err(e) => {
                warn!(
                    expanded(FILE_PATH) = %entry_path_str,
                    safe(ERROR_TYPE) = "outside_archive_root",
                    expanded(ERROR_MESSAGE) = %e,
                    "skipping archive entry outside the archive root"
                );
                continue;
            }
        };
        if relative_path.as_os_str().is_empty() {
            continue;
        }
        if !crate::fs::is_safe_relative_path(&relative_path) {
            return Err(StreamError::Io(std::io::Error::other(format!(
                "path traversal detected: {}",
                relative_path.display()
            ))));
        }
        let dest = target_canonical.join(&relative_path);

        if entry_type == tar::EntryType::Symlink || entry_type == tar::EntryType::Link {
            // A symlink is never a parse candidate — we'd be parsing the link, not
            // source — so the hooks settle it (and record why); we keep only the
            // within-root deferral, which is the source's security mechanism.
            let mut meta = FileInventoryEntry {
                path: relative_path.to_string_lossy().into_owned(),
                size: entry.size(),
                decision: Decision::ListOnly,
                label: Default::default(),
            };
            let (decision, label) = hooks.on_non_regular(&meta);
            meta.decision = decision;
            meta.label = label;
            if meta.decision != Decision::Drop {
                let target = entry
                    .link_name()
                    .map_err(std::io::Error::other)?
                    .map(|cow| cow.into_owned())
                    .unwrap_or_default();
                deferred_symlinks.push(DeferredSymlink { dest, target, meta });
            }
            continue;
        }

        if entry_type == tar::EntryType::Regular {
            let mut meta = FileInventoryEntry {
                path: relative_path.to_string_lossy().into_owned(),
                size: entry.size(),
                decision: Decision::Parse,
                label: Default::default(),
            };
            let (decision, label) = step(hooks, &meta, &mut content, |buf| {
                entry.read_to_end(buf).map(|_| ())
            })?;
            meta.decision = decision;
            meta.label = label;
            match meta.decision {
                Decision::Drop => continue,
                Decision::ListOnly => inventory.push(meta),
                Decision::Parse | Decision::Load => {
                    let written = crate::fs::resolve_dest_within(&target_canonical, &dest)
                        .and_then(std::fs::File::create)
                        .and_then(|mut file| file.write_all(&content));
                    match written {
                        Ok(()) => inventory.push(meta),
                        Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                            return Err(StreamError::Io(e));
                        }
                        Err(e) => {
                            warn!(
                                expanded(FILE_PATH) = %meta.path,
                                safe(ERROR_TYPE) = "archive_entry_write",
                                expanded(ERROR_MESSAGE) = %e,
                                "skipping archive entry that could not be written"
                            );
                            continue;
                        }
                    }
                }
            }
            continue;
        }

        let unpacked = crate::fs::resolve_dest_within(&target_canonical, &dest)
            .and_then(|dest_canonical| entry.unpack(&dest_canonical).map(|_| ()));
        match unpacked {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                return Err(StreamError::Io(e));
            }
            Err(e) => {
                warn!(
                    expanded(FILE_PATH) = %relative_path.display(),
                    safe(ERROR_TYPE) = "archive_entry_unpack",
                    expanded(ERROR_MESSAGE) = %e,
                    "skipping archive entry that could not be unpacked"
                );
                continue;
            }
        }
    }

    for DeferredSymlink { dest, target, meta } in deferred_symlinks {
        let created =
            crate::fs::safe_create_dir_all(&dest, &target_canonical).and_then(|dest_canonical| {
                #[cfg(unix)]
                {
                    std::os::unix::fs::symlink(&target, &dest_canonical)
                }
                #[cfg(not(unix))]
                {
                    let _ = (&target, dest_canonical);
                    Ok(())
                }
            });
        match created {
            Ok(()) => inventory.push(meta),
            Err(e) if e.kind() == std::io::ErrorKind::PermissionDenied => {
                return Err(StreamError::Io(e));
            }
            Err(e) => {
                warn!(
                    expanded(FILE_PATH) = %meta.path,
                    safe(ERROR_TYPE) = "archive_entry_symlink",
                    expanded(ERROR_MESSAGE) = %e,
                    "skipping archive symlink that could not be created"
                );
            }
        }
    }

    let removed_symlinks =
        crate::fs::validate_symlinks(&target_canonical).map_err(std::io::Error::other)?;
    if !removed_symlinks.is_empty() {
        let removed: std::collections::HashSet<String> = removed_symlinks
            .iter()
            .map(|r| r.relative_path.to_string_lossy().into_owned())
            .collect();
        inventory.retain(|entry| !removed.contains(&entry.path));
    }

    Ok(FileInventory::new(inventory))
}

fn strip_archive_root(
    path: &Path,
    detected_root: &mut Option<OsString>,
) -> Result<PathBuf, StreamError> {
    let mut components = path.components();
    let first = match components.next() {
        Some(c) => c.as_os_str().to_os_string(),
        None => return Ok(PathBuf::new()),
    };
    match detected_root {
        None => *detected_root = Some(first),
        Some(expected) if first != *expected => {
            return Err(StreamError::Io(std::io::Error::other(format!(
                "archive entry '{}' is not under the expected root directory '{}'",
                path.display(),
                expected.to_string_lossy()
            ))));
        }
        _ => {}
    }
    Ok(components.as_path().to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fs_walk::FileLabel;
    use flate2::Compression;
    use flate2::write::GzEncoder;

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
}
