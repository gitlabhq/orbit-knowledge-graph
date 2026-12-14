use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context as _, Result};
use arrow::record_batch::RecordBatch;
use cgi_next::Engine;
use cgi_next::backend::tables::Tables;
use cgi_next::driver::{self, Report};
use cgi_next::language::Language;
use rustc_hash::FxHashSet;
use tree_vm_next::Session;

use super::input;
use super::output::{self, Exporter, FamilyOutput, Replacement};
use super::{FamilyBars, RepositoryBars};
use crate::database::{GraphWriter, manifest};
use crate::tui;
use crate::workspace::{self, GitInfo};

pub(super) struct Project<'a> {
    pub git: &'a GitInfo,
    pub writer: &'a GraphWriter,
    pub ontology: &'a ontology::Ontology,
    pub manifest_path: &'a Path,
    pub state_dir: PathBuf,
    pub budget_ms: u64,
    pub cancel: &'a Arc<AtomicBool>,
    pub progress: Option<&'a Arc<RepositoryBars>>,
    pub working: workspace::GitChanges,
}

impl Project<'_> {
    /// Indexes the changed files when a snapshot allows it, else every file,
    /// and marks the commit indexed.
    pub(super) fn run(&self, incremental: bool) -> Result<Vec<FamilyOutput>> {
        match incremental {
            true => self
                .index_changed()
                .or_else(|error| match self.cancelled() {
                    true => Err(error),
                    false => {
                        orbit_log_fields::warn!(
                            safe(ERROR_TYPE) = "incremental_index",
                            expanded(ERROR_MESSAGE) = %format_args!("{error:#}"),
                            "incremental index failed; falling back to full index"
                        );
                        self.index_all()
                    }
                }),
            false => self.index_all(),
        }
    }

    /// Indexes every file and rewrites the whole graph. The snapshots go in
    /// place once the rows are written.
    fn index_all(&self) -> Result<Vec<FamilyOutput>> {
        let repository = input::directory(&self.git.repo_path)?;
        let families = input::split(&repository, None);
        let owner = families.values().next().map(|(family, _)| *family);
        let names: Vec<String> = families.keys().map(|name| name.to_string()).collect();
        self.begin_progress(
            families
                .values()
                .map(|(family, paths)| (family.group(), Some(paths.len()))),
        );
        std::fs::create_dir_all(&self.state_dir)?;
        let mut staged = Vec::new();
        let written = self.writer.in_transaction(|| {
            self.writer.clear(self.ontology)?;
            let mut exporter = Exporter::new(self.git, self.writer, self.ontology)?;
            let mut outputs = Vec::new();
            for (family, paths) in families.into_values() {
                if self.cancelled() {
                    return Err(tui::cancelled("Indexing cancelled."));
                }
                let read_at = SystemTime::now();
                let engine = engine(family)?;
                let (session, report) =
                    self.indexing(paths)
                        .reindex(&engine, family, Session::default())?;
                outputs.push(exporter.write(family, &session, &report)?);
                staged.push(Staged::write(
                    &engine,
                    &session,
                    self.snapshot_path(family),
                    read_at,
                )?);
                drop(session);
                drop(report);
            }
            Ok(outputs)
        });
        self.finish(written, staged, &names, owner)
    }

    /// Reads the files changed since the last run and replaces only their
    /// rows, the same way a refresh does.
    fn index_changed(&self) -> Result<Vec<FamilyOutput>> {
        let saved = self.load_state()?;
        let owner = saved.owner.as_deref().and_then(Language::from_group);
        let families = saved
            .families
            .iter()
            .map(|name| {
                Language::from_group(name).with_context(|| {
                    format!(
                        "incremental state names a language family this build does not know: {name}"
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let sessions = Saved::open(&self.state_dir, &families)?;
        let saved_files = sessions.files();
        let changes = self.changes(&saved, owner, &families, &saved_files)?;
        let reader = Reader {
            git: self.git,
            ontology: self.ontology,
            state_dir: &self.state_dir,
            owner,
            families: &families,
            saved_files: &saved_files,
            indexing: &|paths| self.indexing(paths),
        };
        let work = reader.work(changes.changed, changes.removed)?;
        let mut names: Vec<&'static str> = families
            .iter()
            .map(|family| family.group())
            .chain(work.keys().copied())
            .collect();
        names.sort_unstable();
        names.dedup();
        self.begin_progress(names.iter().map(|name| {
            let files = work.get(name).map(|(_, paths, _)| paths.len());
            (*name, files)
        }));
        let refresh = reader.read(sessions, work, &|| self.cancelled())?;
        let written = self
            .writer
            .in_transaction(|| output::apply_refresh(self.writer, self.ontology, &refresh));
        let outputs: Vec<FamilyOutput> = names
            .iter()
            .filter_map(|name| {
                let read = refresh.families.iter().find(|f| f.family.group() == *name);
                match read {
                    Some(family) => Some(family.output.clone()),
                    None => families.iter().find(|f| f.group() == *name).map(|family| {
                        let files = saved_files.get(name).map_or(0, Vec::len);
                        output::family_output(*family, files, &Report::default())
                    }),
                }
            })
            .collect();
        let names: Vec<String> = names.iter().map(|name| name.to_string()).collect();
        let staged = refresh.families.into_iter().map(|family| family.snapshot);
        self.finish(written.map(|()| outputs), staged, &names, owner)
    }

    /// Puts the staged snapshots in place once the rows are written and the
    /// commit is marked indexed; a failure before that drops them.
    fn finish<T>(
        &self,
        written: Result<T>,
        staged: impl IntoIterator<Item = Staged>,
        families: &[String],
        owner: Option<Language>,
    ) -> Result<T> {
        let value = written?;
        self.writer.complete(&self.git.commit_sha)?;
        commit(staged)?;
        self.save_state(families, owner)?;
        Ok(value)
    }

    fn begin_progress<'f>(&self, families: impl Iterator<Item = (&'f str, Option<usize>)>) {
        if let Some(bars) = self.progress {
            bars.begin(&families.collect::<Vec<_>>());
        }
    }

    fn changes(
        &self,
        saved: &manifest::IncrementalState,
        owner: Option<Language>,
        families: &[Language],
        saved_files: &SavedFiles,
    ) -> Result<workspace::GitChanges> {
        let repo = &self.git.repo_path;
        let mut changes = workspace::git_committed_changes(repo, &saved.commit_sha)?;
        let indexed: FxHashSet<&str> = saved_files.values().flatten().map(String::as_str).collect();
        for path in self.working.paths().chain(&saved.dirty_paths) {
            match repo.join(path).is_file() {
                true if !indexed.contains(path.as_str())
                    || self.edited_since_read(path, owner, families) =>
                {
                    changes.changed.push(path.clone())
                }
                true => {}
                false if !saved.dirty_removed.contains(path) => changes.removed.push(path.clone()),
                false => {}
            }
        }
        Ok(changes.settled())
    }

    fn edited_since_read(
        &self,
        path: &str,
        owner: Option<Language>,
        families: &[Language],
    ) -> bool {
        let Some(edited) = modified(&self.git.repo_path.join(path)) else {
            return true;
        };
        let readers = input::readers(path, owner, families);
        readers.is_empty()
            || readers.iter().any(|family| {
                modified(&self.snapshot_path(*family)).is_none_or(|read| edited >= read)
            })
    }

    fn indexing(&self, paths: Vec<String>) -> Indexing {
        let files = paths.len();
        let cancel = self.cancel.clone();
        let (started, budget) = (Instant::now(), Duration::from_millis(self.budget_ms));
        Indexing {
            root: self.git.repo_path.clone(),
            paths,
            cancel: Arc::new(move || cancel.load(Ordering::Relaxed) || started.elapsed() > budget),
            bars: self.progress.map(|bars| bars.family(files)),
        }
    }

    fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }

    fn snapshot_path(&self, family: Language) -> PathBuf {
        snapshot_file(&self.state_dir, family)
    }

    fn save_state(&self, families: &[String], owner: Option<Language>) -> Result<()> {
        manifest::save_incremental_state(
            self.manifest_path,
            self.git.project_id,
            &manifest::IncrementalState {
                commit_sha: self.git.commit_sha.clone(),
                dirty_paths: self.working.paths().cloned().collect(),
                dirty_removed: self.working.removed.clone(),
                families: families.to_vec(),
                owner: owner.map(|lang| lang.group().to_string()),
            },
        )
    }

    fn load_state(&self) -> Result<manifest::IncrementalState> {
        manifest::load_incremental_state(self.manifest_path, self.git.project_id)?.with_context(
            || {
                format!(
                    "no incremental state for {}; run `orbit workspace index` first",
                    self.git.repo_path.display()
                )
            },
        )
    }
}

fn engine(family: Language) -> Result<Engine> {
    Ok(cgi_next::engine(&cgi_next::language::members(family.group())).build()?)
}

fn snapshot_file(state_dir: &Path, family: Language) -> PathBuf {
    state_dir.join(format!("graph.{}.bin", family.group()))
}

fn modified(path: &Path) -> Option<SystemTime> {
    std::fs::metadata(path)
        .and_then(|meta| meta.modified())
        .ok()
}

pub(super) fn changed_since_snapshot(repo: &Path, state_dir: &Path, files: &[&str]) -> Vec<String> {
    files
        .iter()
        .filter(|file| {
            let Some(language) = Language::from_path(file) else {
                return false;
            };
            let snapshot = modified(&snapshot_file(state_dir, language));
            let file = modified(&repo.join(file));
            matches!((file, snapshot), (Some(file), Some(snapshot)) if file > snapshot)
        })
        .map(|file| file.to_string())
        .collect()
}

pub(super) struct Staged {
    staging: PathBuf,
    target: PathBuf,
    read_at: SystemTime,
    committed: bool,
}

impl Staged {
    fn write(
        engine: &Engine,
        session: &Session,
        target: PathBuf,
        read_at: SystemTime,
    ) -> Result<Self> {
        let mut staging_os = target.as_os_str().to_os_string();
        staging_os.push(".staging");
        let staging = PathBuf::from(staging_os);
        engine
            .save_session(session, &staging)
            .with_context(|| format!("failed to stage the snapshot at {}", staging.display()))?;
        Ok(Self {
            staging,
            target,
            read_at,
            committed: false,
        })
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if !self.committed {
            let _ = std::fs::remove_file(&self.staging);
        }
    }
}

pub(super) struct Refreshed {
    pub family: Language,
    pub replacement: Replacement,
    pub output: FamilyOutput,
    pub snapshot: Staged,
}

pub(super) struct Refresh {
    pub families: Vec<Refreshed>,
    pub directories: Option<Vec<(String, RecordBatch)>>,
}

pub(super) fn commit(staged: impl IntoIterator<Item = Staged>) -> Result<()> {
    for mut staged in staged {
        std::fs::rename(&staged.staging, &staged.target).with_context(|| {
            format!("failed to save the snapshot at {}", staged.target.display())
        })?;
        staged.committed = true;
        std::fs::File::options()
            .write(true)
            .open(&staged.target)?
            .set_modified(staged.read_at)?;
    }
    Ok(())
}

/// The working-tree files a refresh must read and remove: edited since
/// their family read them, or not in any snapshot yet, as after a
/// `git mv`; and gone, though a snapshot still holds them.
pub(super) fn refresh_changes(
    repo: &Path,
    state_dir: &Path,
    saved_files: &SavedFiles,
    working: workspace::GitChanges,
    files: Vec<String>,
) -> (Vec<String>, Vec<String>) {
    let indexed: FxHashSet<&str> = saved_files.values().flatten().map(String::as_str).collect();
    let mut candidates: Vec<String> = working.changed.into_iter().chain(files).collect();
    candidates.sort();
    candidates.dedup();
    let candidates: Vec<&str> = candidates.iter().map(String::as_str).collect();
    let mut changed = changed_since_snapshot(repo, state_dir, &candidates);
    changed.extend(
        candidates
            .iter()
            .filter(|path| !indexed.contains(**path) && repo.join(path).is_file())
            .filter(|path| Language::from_path(path).is_some())
            .map(|path| path.to_string()),
    );
    changed.sort();
    changed.dedup();
    let removed = working
        .removed
        .into_iter()
        .filter(|path| indexed.contains(path.as_str()) && !repo.join(path).exists())
        .collect();
    (changed, removed)
}

pub(super) type SavedFiles = BTreeMap<&'static str, Vec<String>>;

struct SavedEntry {
    engine: Engine,
    path: PathBuf,
    exists: bool,
    files: Vec<String>,
}

pub(super) struct Saved(BTreeMap<&'static str, SavedEntry>);

impl Saved {
    pub(super) fn open(state_dir: &Path, families: &[Language]) -> Result<Self> {
        let open = |family: &Language| -> Result<_> {
            let engine = engine(*family)?;
            let path = snapshot_file(state_dir, *family);
            let (exists, files) = match engine.read_session_files(&path) {
                Ok(entries) => (true, entries.into_iter().map(|(name, _)| name).collect()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => (false, Vec::new()),
                Err(error) => {
                    return Err(error)
                        .with_context(|| format!("failed to load {}", path.display()));
                }
            };
            Ok((
                family.group(),
                SavedEntry {
                    engine,
                    path,
                    exists,
                    files,
                },
            ))
        };
        families.iter().map(open).collect::<Result<_>>().map(Self)
    }

    pub(super) fn files(&self) -> SavedFiles {
        (self.0.iter())
            .map(|(family, entry)| (*family, entry.files.clone()))
            .collect()
    }

    fn open_family(&mut self, family: Language) -> Result<(Engine, Session)> {
        let Some(entry) = self.0.remove(family.group()) else {
            return Ok((engine(family)?, Session::default()));
        };
        if !entry.exists {
            return Ok((entry.engine, Session::default()));
        }
        let session = match entry.engine.open_session(&entry.path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Session::default(),
            opened => opened.with_context(|| format!("failed to load {}", entry.path.display()))?,
        };
        Ok((entry.engine, session))
    }
}

/// One family's files to read for indexing, the run's meter, and its progress.
pub(super) struct Indexing {
    pub root: PathBuf,
    pub paths: Vec<String>,
    pub cancel: Arc<dyn Fn() -> bool + Send + Sync>,
    pub bars: Option<FamilyBars>,
}

impl Indexing {
    /// Reindexes `session` over its files that still exist and the paths to read.
    fn reindex(
        self,
        engine: &Engine,
        _family: Language,
        session: Session,
    ) -> Result<(Session, Report)> {
        let mut current: Vec<String> = driver::names(&session)
            .map(str::to_string)
            .chain(self.paths)
            .collect();
        current.sort_unstable();
        current.dedup();
        let repository = input::paths(&self.root, current)?;
        let print = input::print(&self.root)?;
        let indexed = driver::index(engine, session, &repository, &print, self.cancel.as_ref())
            .map_err(|error| match error {
                error @ cgi_next::Error::Reindex { .. } => anyhow::Error::new(error)
                    .context("the saved index is unchanged; run `orbit index` to reindex"),
                error => error.into(),
            })?;
        self.bars.inspect(FamilyBars::done);
        Ok(indexed)
    }
}

type IndexingFor<'a> = dyn Fn(Vec<String>) -> Indexing + 'a;

/// How `orbit index` and a refresh read changed files into the saved graph.
pub(super) struct Reader<'a> {
    pub git: &'a GitInfo,
    pub ontology: &'a ontology::Ontology,
    pub state_dir: &'a Path,
    pub owner: Option<Language>,
    pub families: &'a [Language],
    pub saved_files: &'a SavedFiles,
    pub indexing: &'a IndexingFor<'a>,
}

type FamilyWork = (Language, Vec<String>, Vec<String>);

impl Reader<'_> {
    /// The files each family reads again and drops.
    pub(super) fn work(
        &self,
        changed: Vec<String>,
        removed: Vec<String>,
    ) -> Result<BTreeMap<&'static str, FamilyWork>> {
        let repository = input::paths(&self.git.repo_path, changed)?;
        let mut work: BTreeMap<&'static str, FamilyWork> = BTreeMap::new();
        for (family, paths) in input::split(&repository, self.owner).into_values() {
            work.entry(family.group())
                .or_insert((family, Vec::new(), Vec::new()))
                .1 = paths;
        }
        for (name, paths) in input::split_removed(removed, self.owner, self.families) {
            if let Some(family) = Language::from_group(name) {
                work.entry(name)
                    .or_insert((family, Vec::new(), Vec::new()))
                    .2 = paths;
            }
        }
        Ok(work)
    }

    pub(super) fn read(
        &self,
        mut saved: Saved,
        work: BTreeMap<&'static str, FamilyWork>,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Refresh> {
        if work.is_empty() {
            return Ok(Refresh {
                families: Vec::new(),
                directories: None,
            });
        }
        let tables = Tables::load(self.ontology, &Default::default())?;
        let read_at = SystemTime::now();
        let mut refreshed: Vec<Refreshed> = Vec::new();
        let mut files: BTreeMap<&'static str, Vec<String>> = BTreeMap::new();
        let mut files_changed = false;
        for (family, paths, _) in work.into_values() {
            if cancelled() {
                return Err(tui::cancelled("Indexing cancelled."));
            }
            let (engine, session) = saved.open_family(family)?;
            let (family_refreshed, family_files, changed) =
                self.read_family(family, engine, session, paths, read_at, &tables)?;
            files_changed |= changed;
            files.insert(family.group(), family_files);
            refreshed.push(family_refreshed);
        }
        let directories = match files_changed {
            false => None,
            true => Some(self.directories(files)?),
        };
        Ok(Refresh {
            families: refreshed,
            directories,
        })
    }

    fn read_family(
        &self,
        family: Language,
        engine: Engine,
        session: Session,
        paths: Vec<String>,
        read_at: SystemTime,
        tables: &Tables,
    ) -> Result<(Refreshed, Vec<String>, bool)> {
        let before: FxHashSet<String> = driver::names(&session).map(str::to_string).collect();
        let (session, report) = (self.indexing)(paths).reindex(&engine, family, session)?;
        let now: Vec<String> = driver::names(&session).map(str::to_string).collect();
        let changed = now.len() != before.len() || now.iter().any(|f| !before.contains(f));
        let files: FxHashSet<String> = now.iter().cloned().chain(report.removed.clone()).collect();
        let replacement =
            output::replacement(self.git, self.ontology, tables, &session, &report, &files)?;
        let snapshot = Staged::write(
            &engine,
            &session,
            snapshot_file(self.state_dir, family),
            read_at,
        )?;
        let output = output::family_output(family, now.len(), &report);
        drop(session);
        drop(report);
        let refreshed = Refreshed {
            family,
            replacement,
            output,
            snapshot,
        };
        Ok((refreshed, now, changed))
    }

    /// The directory rows of every family's files: those just read, and the
    /// saved file lists of the rest.
    fn directories(
        &self,
        read: BTreeMap<&'static str, Vec<String>>,
    ) -> Result<Vec<(String, RecordBatch)>> {
        let mut paths: Vec<String> = self
            .saved_files
            .iter()
            .filter(|(family, _)| !read.contains_key(*family))
            .flat_map(|(_, files)| files.iter().cloned())
            .collect();
        paths.extend(read.into_values().flatten());
        paths.sort_unstable();
        paths.dedup();
        let paths: Vec<&str> = paths.iter().map(String::as_str).collect();
        output::directory_rows(self.git, self.ontology, &paths)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::git;

    #[test]
    fn a_failed_complete_leaves_the_snapshots_and_the_incremental_state_where_they_were() {
        let scratch = tempfile::TempDir::new().unwrap();
        let repo = dunce::canonicalize(scratch.path()).unwrap().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init"]);
        std::fs::write(repo.join("main.py"), "def f():\n    pass\n").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-m", "init"]);
        let git_info = workspace::git_info(&repo).unwrap();
        let db = scratch.path().join("graph.duckdb");
        drop(GraphWriter::open_waiting(&db, &git_info, std::time::Duration::ZERO).unwrap());
        let client = duckdb_client::DuckDbClient::open(&db).unwrap();
        client
            .execute(
                "CREATE TABLE meta AS SELECT * FROM _orbit_meta; DROP TABLE _orbit_meta;
                 CREATE TABLE _orbit_meta (key VARCHAR PRIMARY KEY, value VARCHAR NOT NULL,
                     CHECK (key <> 'indexed_commit'));
                 INSERT INTO _orbit_meta SELECT * FROM meta; DROP TABLE meta;",
                &[],
            )
            .unwrap();
        drop(client);
        let writer = GraphWriter::open_waiting(&db, &git_info, std::time::Duration::ZERO).unwrap();
        let manifest_path = scratch.path().join("manifest.duckdb");
        let state_dir = scratch.path().join("state");
        let project = Project {
            git: &git_info,
            writer: &writer,
            ontology: &ontology::Ontology::load_embedded().unwrap(),
            manifest_path: &manifest_path,
            state_dir: state_dir.clone(),
            budget_ms: u64::MAX,
            cancel: &Arc::new(AtomicBool::new(false)),
            progress: None,
            working: workspace::GitChanges::default(),
        };

        assert!(project.run(false).is_err());

        assert!(!snapshot_file(&state_dir, Language::named("python").unwrap()).exists());
        assert!(
            manifest::load_incremental_state(&manifest_path, git_info.project_id)
                .unwrap()
                .is_none()
        );
    }
}
