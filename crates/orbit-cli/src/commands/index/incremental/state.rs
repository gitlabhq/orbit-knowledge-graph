use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use anyhow::{Context as _, Result};
use arrow::record_batch::RecordBatch;
use code_graph_incremental::State;
use code_graph_incremental::driver::Report;
use code_graph_incremental::language::SupportLang;
use rustc_hash::FxHashSet;
use tree_vm::{Config, Engine, Limits};
use tree_vm::{Snapshot, Staged};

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
    pub manifest_path: &'a std::path::Path,
    pub state_dir: PathBuf,
    pub budget_ms: u64,
    pub stats: bool,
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
            let mut exporter = Exporter::new(self.git, self.writer, self.ontology);
            let mut outputs = Vec::new();
            for (family, paths) in families.into_values() {
                if self.cancelled() {
                    return Err(tui::cancelled("Indexing cancelled."));
                }
                let read_at = std::time::SystemTime::now();
                let engine = code_graph_incremental::CodeGraph::engine(family.group())
                    .config(Config::UNLIMITED.with("total_ms", self.budget_ms))
                    .build()?;
                let (state, report) = self.indexing(&engine, paths)?.index(&engine)?;
                let snapshot = self.snapshot_path(family);
                staged.push(stage(&engine, &state, &snapshot, read_at)?);
                outputs.push(exporter.write(family, &engine, &state, &report, self.stats)?);
            }
            Ok(outputs)
        });
        self.finish(written, staged, &names, owner)
    }

    /// Reads the files changed since the last run and replaces only their
    /// rows, the same way a refresh does.
    fn index_changed(&self) -> Result<Vec<FamilyOutput>> {
        let saved = self.load_state()?;
        let owner = saved.owner.as_deref().and_then(SupportLang::from_group);
        let families = saved
            .families
            .iter()
            .map(|name| {
                SupportLang::from_group(name).with_context(|| {
                    format!(
                        "incremental state names a language family this build does not know: {name}"
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let saved_files = saved_files(&self.state_dir, &families);
        let changes = self.changes(&saved, owner, &families, &saved_files)?;
        let reader = Reader {
            git: self.git,
            ontology: self.ontology,
            state_dir: &self.state_dir,
            owner,
            families: &families,
            saved_files: &saved_files,
            stats: self.stats,
            indexing: &|engine, paths| self.indexing(engine, paths),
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
        let refresh = reader.read(work, self.budget_ms, &|| self.cancelled())?;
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
                        output::family_output(*family, files, &Report::default(), false)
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
        staged: impl IntoIterator<Item = Snapshot<Staged>>,
        families: &[String],
        owner: Option<SupportLang>,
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
        owner: Option<SupportLang>,
        families: &[SupportLang],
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
        owner: Option<SupportLang>,
        families: &[SupportLang],
    ) -> bool {
        let modified = |path: &std::path::Path| {
            std::fs::metadata(path)
                .and_then(|meta| meta.modified())
                .ok()
        };
        let Some(edited) = modified(&self.git.repo_path.join(path)) else {
            return true;
        };
        let readers = input::readers(path, owner, families);
        readers.is_empty()
            || readers.iter().any(|family| {
                modified(&self.snapshot_path(*family)).is_none_or(|read| edited >= read)
            })
    }

    fn indexing(&self, engine: &Engine, paths: Vec<String>) -> Result<Indexing> {
        let files = paths.len();
        let cancel = self.cancel.clone();
        Ok(Indexing {
            root: self.git.repo_path.clone(),
            paths,
            run: Limits::of(&engine.config())
                .cancel(Arc::new(move || cancel.load(Ordering::Relaxed))),
            bars: self.progress.map(|bars| bars.family(files)),
        })
    }

    fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
    }

    fn snapshot_path(&self, family: SupportLang) -> PathBuf {
        snapshot_file(&self.state_dir, family)
    }

    fn save_state(&self, families: &[String], owner: Option<SupportLang>) -> Result<()> {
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

fn snapshot_file(state_dir: &std::path::Path, family: SupportLang) -> PathBuf {
    state_dir.join(format!("graph.{}.bin", family.group()))
}

/// Freshness compares a file's mtime with the time its family last read it.
fn set_read_time(snapshot: &std::path::Path, read_at: std::time::SystemTime) -> Result<()> {
    std::fs::File::options()
        .write(true)
        .open(snapshot)?
        .set_modified(read_at)?;
    Ok(())
}

pub(super) fn changed_since_snapshot(
    repo: &std::path::Path,
    state_dir: &std::path::Path,
    files: &[&str],
) -> Vec<String> {
    let modified = |path: &std::path::Path| {
        std::fs::metadata(path)
            .and_then(|meta| meta.modified())
            .ok()
    };
    files
        .iter()
        .filter(|file| {
            let Some(language) = SupportLang::from_path(file) else {
                return false;
            };
            let snapshot = modified(&snapshot_file(state_dir, language));
            let file = modified(&repo.join(file));
            matches!((file, snapshot), (Some(file), Some(snapshot)) if file > snapshot)
        })
        .map(|file| file.to_string())
        .collect()
}

/// A family's new rows, and its snapshot written beside the live one until the rows are applied.
pub(super) struct Refreshed {
    pub family: SupportLang,
    pub replacement: Replacement,
    pub output: FamilyOutput,
    pub snapshot: Snapshot<Staged>,
}

/// What a refresh writes: each family's rows, and the directories again
/// when files came or went.
pub(super) struct Refresh {
    pub families: Vec<Refreshed>,
    pub directories: Option<Vec<(String, RecordBatch)>>,
}

fn pending_file(snapshot: &std::path::Path) -> PathBuf {
    let mut name = snapshot.as_os_str().to_owned();
    name.push(".pending");
    PathBuf::from(name)
}

/// Writes the snapshot of `state` beside the live one at `snapshot`.
fn stage(
    engine: &Engine,
    state: &State,
    snapshot: &std::path::Path,
    read_at: std::time::SystemTime,
) -> Result<Snapshot<Staged>> {
    let staged = state.stage(engine, snapshot, &pending_file(snapshot), None)?;
    set_read_time(staged.staged(), read_at)?;
    Ok(staged)
}

/// Puts each staged snapshot in place. The rename keeps the read time that freshness compares against.
pub(super) fn commit(staged: impl IntoIterator<Item = Snapshot<Staged>>) -> Result<()> {
    for staged in staged {
        let path = staged.staged().display().to_string();
        staged
            .commit()
            .map(drop)
            .with_context(|| format!("failed to save the snapshot staged at {path}"))?;
    }
    Ok(())
}

/// The working-tree files a refresh must read and remove: edited since
/// their family read them, or not in any snapshot yet, as after a
/// `git mv`; and gone, though a snapshot still holds them.
pub(super) fn refresh_changes(
    repo: &std::path::Path,
    state_dir: &std::path::Path,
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
            .filter(|path| SupportLang::from_path(path).is_some())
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

/// Each family's files, as its saved snapshot lists them.
pub(super) type SavedFiles = BTreeMap<&'static str, Vec<String>>;

pub(super) fn saved_files(state_dir: &std::path::Path, families: &[SupportLang]) -> SavedFiles {
    families
        .iter()
        .map(|family| {
            let labels = State::labels(&snapshot_file(state_dir, *family)).unwrap_or_default();
            (family.group(), labels)
        })
        .collect()
}

/// One family's files to read for indexing, the run's deadline, and its progress.
pub(super) struct Indexing {
    pub root: PathBuf,
    pub paths: Vec<String>,
    pub run: Limits,
    pub bars: Option<FamilyBars>,
}

impl Indexing {
    fn index(self, engine: &Engine) -> Result<(State, Report)> {
        let (state, report, _) = self.reindex(engine, State::default())?;
        Ok((state, report))
    }

    /// Reindexes `state` over its files that still exist and the paths to
    /// read; the files that left it come back too.
    fn reindex(self, engine: &Engine, state: State) -> Result<(State, Report, Vec<String>)> {
        let mut current: Vec<String> = state
            .session
            .tree_labels()
            .map(str::to_string)
            .chain(self.paths)
            .collect();
        current.sort_unstable();
        current.dedup();
        let entries = input::fingerprints(&self.root, &current)?;
        let root = &self.root;
        let (state, report) = state
            .reindex(
                engine,
                &entries,
                |changed| {
                    input::paths(root, changed.to_vec())
                        .map(code_graph_incremental::driver::Files::new)
                        .map_err(Indexed::Open)
                },
                &self.run,
            )
            .map_err(|error| match error {
                Indexed::Open(error) => error,
                Indexed::Engine(error @ code_graph_incremental::Error::Reindex { .. }) => {
                    anyhow::Error::new(error)
                        .context("the saved index is unchanged; run `orbit index` to reindex")
                }
                Indexed::Engine(error) => error.into(),
            })?;
        let removed = report.removed.clone();
        self.bars.inspect(FamilyBars::done);
        Ok((state, report, removed))
    }
}

enum Indexed {
    Open(anyhow::Error),
    Engine(code_graph_incremental::Error),
}

impl From<code_graph_incremental::Error> for Indexed {
    fn from(error: code_graph_incremental::Error) -> Self {
        Self::Engine(error)
    }
}

type IndexingFor<'a> = dyn Fn(&Engine, Vec<String>) -> Result<Indexing> + 'a;

/// How `orbit index` and a refresh read changed files into the saved graph.
pub(super) struct Reader<'a> {
    pub git: &'a GitInfo,
    pub ontology: &'a ontology::Ontology,
    pub state_dir: &'a std::path::Path,
    pub owner: Option<SupportLang>,
    pub families: &'a [SupportLang],
    pub saved_files: &'a SavedFiles,
    pub stats: bool,
    pub indexing: &'a IndexingFor<'a>,
}

type FamilyWork = (SupportLang, Vec<String>, Vec<String>);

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
            if let Some(family) = SupportLang::from_group(name) {
                work.entry(name)
                    .or_insert((family, Vec::new(), Vec::new()))
                    .2 = paths;
            }
        }
        Ok(work)
    }

    /// Reads each family's files, builds their new rows, and stages each
    /// snapshot beside the live one. Nothing is in place until the rows are
    /// written and [`commit`] runs.
    pub(super) fn read(
        &self,
        work: BTreeMap<&'static str, FamilyWork>,
        budget_ms: u64,
        cancelled: &dyn Fn() -> bool,
    ) -> Result<Refresh> {
        let read_at = std::time::SystemTime::now();
        let mut refreshed: Vec<Refreshed> = Vec::new();
        let mut labels: BTreeMap<&'static str, Vec<String>> = BTreeMap::new();
        let mut labels_changed = false;
        for (family, paths, _) in work.into_values() {
            let read = match cancelled() {
                true => Err(tui::cancelled("Indexing cancelled.")),
                false => self.read_family(family, paths, budget_ms, read_at),
            };
            let (family_refreshed, family_labels, changed) = read?;
            labels_changed |= changed;
            labels.insert(family.group(), family_labels);
            refreshed.push(family_refreshed);
        }
        let directories = match labels_changed {
            false => None,
            true => Some(self.directories(labels)?),
        };
        Ok(Refresh {
            families: refreshed,
            directories,
        })
    }

    /// Reads `paths` into one family and drops its files that are gone. A family the
    /// snapshots do not have yet is indexed whole. Returns the family's files
    /// now, and whether the set of them changed.
    fn read_family(
        &self,
        family: SupportLang,
        paths: Vec<String>,
        budget_ms: u64,
        read_at: std::time::SystemTime,
    ) -> Result<(Refreshed, Vec<String>, bool)> {
        let snapshot = snapshot_file(self.state_dir, family);
        let config = Config::UNLIMITED.with("total_ms", budget_ms);
        let (engine, state) = match self.families.contains(&family) {
            true => State::load(&snapshot, family, config)
                .with_context(|| format!("failed to load {}", snapshot.display()))?,
            false => {
                let engine = code_graph_incremental::CodeGraph::engine(family.group())
                    .config(config)
                    .build()?;
                let state = State::default();
                (engine, state)
            }
        };
        let before = state.session.len();
        let known: FxHashSet<&str> = state.session.tree_labels().collect();
        let added = paths.iter().any(|path| !known.contains(path.as_str()));
        drop(known);
        let (state, report, removed) = (self.indexing)(&engine, paths)?.reindex(&engine, state)?;
        let labels: Vec<String> = state.session.tree_labels().map(str::to_string).collect();
        // Every phase after the per-file ones runs on every tree, so any file's rows can change.
        let files: FxHashSet<String> = labels.iter().cloned().chain(removed).collect();
        let replacement =
            output::replacement(self.git, self.ontology, &engine, &state, &report, &files)?;
        let refreshed = Refreshed {
            family,
            replacement,
            output: output::family_output(family, state.session.len(), &report, self.stats),
            snapshot: stage(&engine, &state, &snapshot, read_at)?,
        };
        Ok((refreshed, labels, added || state.session.len() != before))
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
            stats: false,
            cancel: &Arc::new(AtomicBool::new(false)),
            progress: None,
            working: workspace::GitChanges::default(),
        };

        assert!(project.run(false).is_err());

        assert!(!snapshot_file(&state_dir, SupportLang::Python).exists());
        assert!(
            manifest::load_incremental_state(&manifest_path, git_info.project_id)
                .unwrap()
                .is_none()
        );
    }
}
