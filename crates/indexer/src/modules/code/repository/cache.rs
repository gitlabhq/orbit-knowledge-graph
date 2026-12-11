use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use async_trait::async_trait;
use code_graph::v2::config::{CodeFilter, detect_language_from_path};
use futures::StreamExt;
use orbit_utils::archive::extract_tar_gz;
use orbit_utils::fs_walk::{FileInventory, StreamError};

use tempfile::TempDir;
use tokio_util::io::{StreamReader, SyncIoBridge};

use super::CancelOnDrop;
use super::service::ByteStream;
use crate::modules::code::metrics::CodeMetrics;

#[derive(Debug, thiserror::Error, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum RepositoryCacheError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("archive extraction failed: {0}")]
    Archive(String),

    #[error("archive contained no entries (empty or truncated stream)")]
    EmptyArchive,

    #[error("repository exceeded the total-bytes cap")]
    RepositoryTooLarge,
}

#[derive(Debug, Clone)]
pub struct CachedRepository {
    dir: Arc<TempDir>,
    pub file_inventory: Arc<FileInventory>,
}

impl CachedRepository {
    pub fn path(&self) -> &Path {
        self.dir.path()
    }
}

#[async_trait]
pub trait RepositoryCache: Send + Sync {
    async fn extract_archive(
        &self,
        archive_stream: ByteStream,
    ) -> Result<CachedRepository, RepositoryCacheError>;
}

const CACHE_DIR_NAME: &str = "gkg-repository-cache";

pub struct LocalRepositoryCache {
    base_dir: PathBuf,
    max_file_size: u64,
    max_total_bytes: u64,
    metrics: CodeMetrics,
}

impl LocalRepositoryCache {
    pub fn new(
        base_dir: PathBuf,
        max_file_size: u64,
        max_total_bytes: u64,
        metrics: CodeMetrics,
    ) -> Self {
        Self {
            base_dir,
            max_file_size,
            max_total_bytes,
            metrics,
        }
    }

    pub fn default_dir() -> PathBuf {
        std::env::temp_dir().join(CACHE_DIR_NAME)
    }

    pub async fn purge_all(&self) -> Result<(), RepositoryCacheError> {
        match tokio::fs::remove_dir_all(&self.base_dir).await {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        tokio::fs::create_dir_all(&self.base_dir).await?;
        Ok(())
    }
}

#[async_trait]
impl RepositoryCache for LocalRepositoryCache {
    async fn extract_archive(
        &self,
        archive_stream: ByteStream,
    ) -> Result<CachedRepository, RepositoryCacheError> {
        let dir = TempDir::new_in(&self.base_dir)?;

        // The detached blocking reader outlives a dropped future; the flag makes its next read fail.
        let cancel = CancelOnDrop::default();
        let cancelled = cancel.flag();
        let reader = StreamReader::new(archive_stream.map(move |r| {
            if cancelled.load(Ordering::Relaxed) {
                return Err(std::io::Error::other("archive extraction cancelled"));
            }
            r.map_err(std::io::Error::other)
        }));
        let handle = tokio::runtime::Handle::current();
        let to_cap = |v: u64| if v == 0 { None } else { Some(v) };
        let mut filter = CodeFilter::new(
            to_cap(self.max_file_size),
            to_cap(self.max_total_bytes),
            detect_language_from_path,
        );
        let span = tracing::Span::current();
        // The blocking task owns the `TempDir` for the duration of extraction and hands it back.
        // If this future is dropped (a wall-clock timeout), the `spawn_blocking` still runs to
        // completion detached and drops the `TempDir` itself, so the extractor never writes into a
        // directory whose cleanup already ran.
        let extracted = tokio::task::spawn_blocking(move || {
            let _entered = span.enter();
            let bridge = SyncIoBridge::new_with_handle(reader, handle);
            let result = extract_tar_gz(bridge, dir.path(), &mut filter).map(|inv| (inv, filter));
            (dir, result)
        })
        .await
        .map_err(|e| RepositoryCacheError::Archive(format!("task join error: {e}")))?;

        let (dir, (file_inventory, filter)) = match extracted {
            (dir, Ok(ok)) => (dir, ok),
            (_dir, Err(e)) => {
                return Err(match e {
                    StreamError::Empty => RepositoryCacheError::EmptyArchive,
                    StreamError::Cap(_) => RepositoryCacheError::RepositoryTooLarge,
                    StreamError::Io(io) => RepositoryCacheError::Archive(io.to_string()),
                });
            }
        };

        for (reason, tally) in filter.skips() {
            self.metrics
                .record_archive_entry_skipped(reason.into(), tally.count, tally.bytes);
        }

        Ok(CachedRepository {
            dir: Arc::new(dir),
            file_inventory: Arc::new(file_inventory),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::modules::code::repository::service::test_utils::build_tar_gz;
    use code_graph::v2::config::SkipReason;
    use tempfile::TempDir;

    fn create_cache() -> (TempDir, LocalRepositoryCache) {
        create_cache_with_size(u64::MAX)
    }

    fn create_cache_with_size(max_file_size: u64) -> (TempDir, LocalRepositoryCache) {
        let temp_dir = TempDir::new().unwrap();
        let cache = LocalRepositoryCache::new(
            temp_dir.path().to_path_buf(),
            max_file_size,
            0,
            CodeMetrics::default(),
        );
        (temp_dir, cache)
    }

    fn create_cache_with_total_cap(max_total_bytes: u64) -> (TempDir, LocalRepositoryCache) {
        let temp_dir = TempDir::new().unwrap();
        let cache = LocalRepositoryCache::new(
            temp_dir.path().to_path_buf(),
            u64::MAX,
            max_total_bytes,
            CodeMetrics::default(),
        );
        (temp_dir, cache)
    }

    fn archive_stream(data: Vec<u8>) -> ByteStream {
        Box::pin(futures::stream::once(async {
            Ok(bytes::Bytes::from(data))
        }))
    }

    #[tokio::test]
    async fn extract_archive_populates_directory() {
        let (_dir, cache) = create_cache();
        let archive = build_tar_gz(&[
            ("project-abc123/src/main.rs", b"fn main() {}"),
            ("project-abc123/src/lib.rs", b"pub mod lib;"),
        ]);

        let path = cache
            .extract_archive(archive_stream(archive))
            .await
            .unwrap();

        let content = tokio::fs::read_to_string(path.path().join("src/main.rs"))
            .await
            .unwrap();
        assert_eq!(content, "fn main() {}");
        let content = tokio::fs::read_to_string(path.path().join("src/lib.rs"))
            .await
            .unwrap();
        assert_eq!(content, "pub mod lib;");
    }

    #[tokio::test]
    async fn concurrent_extractions_of_one_repo_get_isolated_dirs() {
        let (_dir, cache) = create_cache();
        let first_archive = build_tar_gz(&[("project-commit1/old_file.rs", b"old content")]);
        let first = cache
            .extract_archive(archive_stream(first_archive))
            .await
            .unwrap();

        let second_archive = build_tar_gz(&[("project-commit2/new_file.rs", b"new content")]);
        let second = cache
            .extract_archive(archive_stream(second_archive))
            .await
            .unwrap();

        assert_ne!(first.path(), second.path());
        assert!(first.path().join("old_file.rs").exists());
        assert!(!first.path().join("new_file.rs").exists());
        assert!(second.path().join("new_file.rs").exists());
        assert!(!second.path().join("old_file.rs").exists());
    }

    #[tokio::test]
    async fn purge_all_clears_all_cached_repositories() {
        let (dir, cache) = create_cache();
        let archive = build_tar_gz(&[("file.rs", b"content")]);

        let path_1 = cache
            .extract_archive(archive_stream(archive.clone()))
            .await
            .unwrap();
        let path_2 = cache
            .extract_archive(archive_stream(archive))
            .await
            .unwrap();
        assert!(path_1.path().exists());
        assert!(path_2.path().exists());

        cache.purge_all().await.unwrap();

        assert!(!path_1.path().exists());
        assert!(!path_2.path().exists());
        let mut entries = tokio::fs::read_dir(dir.path()).await.unwrap();
        assert!(
            entries.next_entry().await.unwrap().is_none(),
            "scratch base dir must be empty after purge"
        );
    }

    #[tokio::test]
    async fn purge_all_recreates_missing_base_dir() {
        let temp_dir = TempDir::new().unwrap();
        let base = temp_dir.path().join("not-yet-created");
        let cache = LocalRepositoryCache::new(base.clone(), u64::MAX, 0, CodeMetrics::default());

        cache.purge_all().await.unwrap();

        assert!(base.exists());
    }

    #[tokio::test]
    async fn cap_exceeded_leaves_no_partial_extraction_on_disk() {
        let (dir, cache) = create_cache_with_total_cap(8);
        let archive = build_tar_gz(&[
            ("repo-abc/first.rs", b"aaaaaa"),
            ("repo-abc/second.rs", b"bbbbbb"),
        ]);

        let result = cache.extract_archive(archive_stream(archive)).await;

        assert!(matches!(
            result,
            Err(RepositoryCacheError::RepositoryTooLarge)
        ));
        let mut entries = tokio::fs::read_dir(dir.path()).await.unwrap();
        assert!(
            entries.next_entry().await.unwrap().is_none(),
            "a too-large repo must not orphan its extraction dir on disk"
        );
    }

    #[tokio::test]
    async fn extraction_dir_is_removed_when_repository_is_dropped() {
        let (dir, cache) = create_cache();
        let archive = build_tar_gz(&[("file.rs", b"content")]);
        let repo = cache
            .extract_archive(archive_stream(archive))
            .await
            .unwrap();
        let path = repo.path().to_path_buf();
        assert!(path.exists());

        drop(repo);

        assert!(
            !path.exists(),
            "dropping the repository must remove its tree"
        );
        let mut entries = tokio::fs::read_dir(dir.path()).await.unwrap();
        assert!(entries.next_entry().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn concurrent_repositories_are_independent() {
        let (_dir, cache) = create_cache();
        let archive = build_tar_gz(&[("file.rs", b"content")]);

        let path_1 = cache
            .extract_archive(archive_stream(archive.clone()))
            .await
            .unwrap();
        let path_2 = cache
            .extract_archive(archive_stream(archive))
            .await
            .unwrap();

        assert_ne!(path_1.path(), path_2.path());
        assert!(path_1.path().exists());
        assert!(path_2.path().exists());

        drop(path_1);
        assert!(
            path_2.path().exists(),
            "dropping one must not touch the other"
        );
    }

    #[tokio::test]
    async fn extract_archive_reports_empty_archive_for_empty_body() {
        let (_dir, cache) = create_cache();

        let err = cache
            .extract_archive(archive_stream(Vec::new()))
            .await
            .unwrap_err();

        assert!(
            matches!(err, RepositoryCacheError::EmptyArchive),
            "expected EmptyArchive, got {err:?}"
        );
    }

    #[tokio::test]
    async fn extract_archive_reports_empty_archive_for_truncated_gzip() {
        let truncated: Vec<u8> = vec![0x1f, 0x8b, 0x08];

        let (_dir, cache) = create_cache();

        let err = cache
            .extract_archive(archive_stream(truncated))
            .await
            .unwrap_err();

        assert!(
            matches!(err, RepositoryCacheError::EmptyArchive),
            "expected EmptyArchive, got {err:?}"
        );
    }

    #[tokio::test]
    async fn extract_archive_drops_excluded_extensions_and_keeps_resolver_inputs() {
        let (_dir, cache) = create_cache();
        let archive = build_tar_gz(&[
            ("project-abc/src/main.rs", b"fn main() {}"),
            ("project-abc/assets/logo.png", b"\x89PNG\r\n\x1a\nfake"),
            ("project-abc/static/banner.gif", b"GIF89a"),
            ("project-abc/fonts/Inter.woff2", b""),
            ("project-abc/dist/build.zip", b"PK"),
            (
                "project-abc/Cargo.toml",
                b"[workspace]\nmembers = [\"src/foo\"]\n",
            ),
            ("project-abc/Cargo.lock", b"# generated"),
            ("project-abc/package.json", b"{}\n"),
            ("project-abc/tsconfig.json", b"{\"compilerOptions\":{}}\n"),
            ("project-abc/.gitignore", b"target/\n"),
            ("project-abc/README.md", b"# Title"),
        ]);

        let path = cache
            .extract_archive(archive_stream(archive))
            .await
            .unwrap();
        let inventory_paths: Vec<_> = path
            .file_inventory
            .iter()
            .map(|entry| entry.path.as_str())
            .collect();
        assert!(
            inventory_paths.contains(&"assets/logo.png"),
            "filtered files should still be present in archive inventory"
        );
        assert!(
            inventory_paths.contains(&"README.md"),
            "retained non-parsable files should be present in archive inventory"
        );

        assert!(path.path().join("src/main.rs").exists());
        assert!(!path.path().join("assets/logo.png").exists());
        assert!(!path.path().join("static/banner.gif").exists());
        assert!(!path.path().join("fonts/Inter.woff2").exists());
        assert!(!path.path().join("dist/build.zip").exists());
        assert!(path.path().join("Cargo.toml").exists());
        assert!(path.path().join("Cargo.lock").exists());
        assert!(path.path().join("package.json").exists());
        assert!(path.path().join("tsconfig.json").exists());
        assert!(path.path().join(".gitignore").exists());
        assert!(path.path().join("README.md").exists());
    }

    #[tokio::test]
    async fn extract_archive_skips_files_above_max_size() {
        let (_dir, cache) = create_cache_with_size(64);
        let archive = build_tar_gz(&[
            ("project-abc/small.rs", b"fn s() {}"),
            ("project-abc/big.rs", &vec![b'x'; 4096][..]),
        ]);

        let path = cache
            .extract_archive(archive_stream(archive))
            .await
            .unwrap();

        assert!(
            path.file_inventory
                .iter()
                .any(|entry| entry.path == "big.rs"),
            "oversize files should still be present in archive inventory"
        );
        assert!(path.path().join("small.rs").exists());
        assert!(
            !path.path().join("big.rs").exists(),
            "files larger than max_file_size must not be written to disk"
        );
    }

    #[tokio::test]
    async fn extract_archive_records_lfs_pointers_without_writing_them() {
        let (_dir, cache) = create_cache();
        let pointer = b"version https://git-lfs.github.com/spec/v1\n\
            oid sha256:4d7a214614ab2935c943f9e0ff69d22eadbb8f32b1258daaa5e2ca24d17e2393\n\
            size 5242880\n";
        let archive = build_tar_gz(&[
            ("project-abc/src/main.rs", b"fn main() {}"),
            ("project-abc/data/train.csv", pointer),
        ]);

        let path = cache
            .extract_archive(archive_stream(archive))
            .await
            .unwrap();

        assert!(
            path.file_inventory
                .iter()
                .any(|entry| entry.path == "data/train.csv"),
            "LFS pointers should still be present in archive inventory"
        );
        assert_eq!(
            path.file_inventory
                .find("data/train.csv")
                .unwrap()
                .label
                .skip,
            Some(SkipReason::LfsPointer)
        );
        assert!(path.path().join("src/main.rs").exists());
        assert!(!path.path().join("data/train.csv").exists());
    }

    #[tokio::test]
    async fn extract_archive_drops_binary_content_under_size_cap() {
        let (_dir, cache) = create_cache();
        let archive = build_tar_gz(&[
            ("project-abc/src/main.rs", b"fn main() {}"),
            ("project-abc/model/weights.onnx", b"\x00\x01\x02\x00blob"),
        ]);

        let path = cache
            .extract_archive(archive_stream(archive))
            .await
            .unwrap();

        assert!(
            path.file_inventory
                .iter()
                .any(|entry| entry.path == "model/weights.onnx"),
            "binary files should still be present in archive inventory"
        );
        assert!(path.path().join("src/main.rs").exists());
        assert!(
            !path.path().join("model/weights.onnx").exists(),
            "binary content must not be written to disk"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn extract_archive_skips_uncreatable_symlinks_and_keeps_valid_files() {
        use std::io::Write;

        let (_dir, cache) = create_cache();
        let mut tb = tar::Builder::new(Vec::new());

        let content = b"fn main() {}";
        let mut file_hdr = tar::Header::new_gnu();
        file_hdr.set_size(content.len() as u64);
        file_hdr.set_mode(0o644);
        file_hdr.set_cksum();
        tb.append_data(&mut file_hdr, "project-abc/src/main.rs", &content[..])
            .unwrap();

        let mut empty_link = tar::Header::new_gnu();
        empty_link.set_entry_type(tar::EntryType::Symlink);
        empty_link.set_size(0);
        empty_link.set_mode(0o777);
        empty_link.set_path("project-abc/empty_link").unwrap();
        empty_link.set_cksum();
        tb.append(&empty_link, std::io::empty()).unwrap();

        let long_target = "a".repeat(4096);
        let mut long_link = tar::Header::new_gnu();
        long_link.set_entry_type(tar::EntryType::Symlink);
        long_link.set_size(0);
        long_link.set_mode(0o777);
        long_link.set_cksum();
        tb.append_link(&mut long_link, "project-abc/long_link", &long_target)
            .unwrap();

        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        enc.write_all(&tb.into_inner().unwrap()).unwrap();
        let archive = enc.finish().unwrap();

        let repo = cache
            .extract_archive(archive_stream(archive))
            .await
            .unwrap();

        assert_eq!(
            tokio::fs::read_to_string(repo.path().join("src/main.rs"))
                .await
                .unwrap(),
            "fn main() {}"
        );
        assert!(repo.file_inventory.contains("src/main.rs"));
        assert!(!repo.file_inventory.contains("empty_link"));
        assert!(!repo.file_inventory.contains("long_link"));
    }
}
