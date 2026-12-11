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
