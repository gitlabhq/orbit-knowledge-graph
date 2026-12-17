use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context as _, Result};
use arrow::record_batch::RecordBatch;
use cgi_next::CompiledPlan;
use cgi_next::backend::tables::Tables;
use cgi_next::frontend::{SyncReport, sync_vfs};
use cgi_next::language::Language;
use cgi_next::profile::ProfileWriter;
use orbit_utils::vfs::Vfs;
use rustc_hash::FxHashSet;
use tree_vm_next::vm::run::run_phases;
use tree_vm_next::{Config, Fingerprint, MemoryBudget, Session, Signals};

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
    pub profile: Option<&'a ProfileWriter>,
}

pub(super) fn timed<T>(
    profile: Option<&ProfileWriter>,
    family: Option<&str>,
    stage: &str,
    files: usize,
    f: impl FnOnce() -> T,
) -> T {
    let t = profile.map(|_| Instant::now());
    let out = f();
    if let (Some(p), Some(t)) = (profile, t) {
        p.write_stage(family, stage, t.elapsed().as_nanos() as u64, files, 0);
    }
    out
}

fn with_signals<T>(
    profile: Option<&ProfileWriter>,
    family: &str,
    f: impl FnOnce(&Signals) -> T,
) -> T {
    let (signals, rx) = profile.map_or((Signals::noop(), None), |_| {
        let (s, r) = Signals::profiling();
        (s, Some(r))
    });
    let out = f(&signals);
    drop(signals);
    if let (Some(p), Some(r)) = (profile, rx) {
        p.drain(family, r);
    }
    out
}

impl Project<'_> {
    /// Indexes the changed files when a snapshot allows it, else every file,
    /// and marks the commit indexed.
    pub(super) fn run(&self, incremental: bool) -> Result<Vec<FamilyOutput>> {
        let started = Instant::now();
        let mut mode = if incremental { "incremental" } else { "cold" };
        let outputs = match incremental {
            true => self
                .index_changed()
                .or_else(|error| match self.cancelled() {
                    true => Err(error),
                    false => {
                        mode = "cold";
                        orbit_log_fields::warn!(
                            safe(ERROR_TYPE) = "incremental_index",
                            expanded(ERROR_MESSAGE) = %format_args!("{error:#}"),
                            "incremental index failed; falling back to full index"
                        );
                        self.index_all()
                    }
                }),
            false => self.index_all(),
        }?;
        if let Some(prof) = self.profile {
            let total_ns = started.elapsed().as_nanos() as u64;
            let budget = memory_budget();
            prof.write_stage(None, "total", total_ns, 0, 0);
            prof.write_meta(&serde_json::json!({
                "mode": mode,
                "repo": self.git.repo_path.display().to_string(),
                "commit_sha": self.git.commit_sha,
                "budget_mb": budget.total_bytes / (1024 * 1024),
                "threads": budget.max_threads,
                "total_ns": total_ns,
            }))?;
            prof.flush()?;
            eprintln!("Profile written to {}", prof.dir().display());
        }
        Ok(outputs)
    }

    /// Indexes every file and rewrites the whole graph. The snapshots go in
    /// place once the rows are written.
    fn index_all(&self) -> Result<Vec<FamilyOutput>> {
        let t_scan = self.profile.map(|_| Instant::now());
        let (repo_path, working) = (&self.git.repo_path, &self.working);
        let (repository, print) = std::thread::scope(|scope| {
            let print = scope.spawn(|| input::print(repo_path, working));
            let repository = input::directory(repo_path);
            let print = print
                .join()
                .unwrap_or_else(|_| Err(anyhow::anyhow!("git_index_blobs panicked")));
            (repository, print)
        });
        let repository = repository?;
        let print = print?;
        let families = input::split(&repository, None);
        if let (Some(p), Some(t)) = (self.profile, t_scan) {
            let n = families.values().map(|(_, p)| p.len()).sum();
            p.write_stage(None, "vfs_scan", t.elapsed().as_nanos() as u64, n, 0);
        }
        let owner = families.values().next().map(|(family, _)| *family);
        let names: Vec<String> = families.keys().map(|name| name.to_string()).collect();
        self.begin_progress(
            families
                .values()
                .map(|(family, paths)| (family.group(), Some(paths.len()))),
        );
        let compiled = cgi_next::plan()?;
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
                let staged_snap =
                    Staged::prepare(snapshot_dir(&self.state_dir, family), false, read_at)?;
                let mut session = compiled.open_session(
                    &staged_snap.staging,
                    Config::default(),
                    memory_budget(),
                )?;
                let only: FxHashSet<&str> = paths.iter().map(String::as_str).collect();
                let report = self.indexing(paths.len()).reindex(
                    compiled,
                    family,
                    &mut session,
                    &repository,
                    Some(&only),
                    &print,
                )?;
                outputs.push(exporter.write(family, &session, &report, self.profile)?);
                staged_snap.save(
                    &mut session,
                    compiled.program_hash(),
                    family.group(),
                    paths.len(),
                    self.profile,
                )?;
                drop(session);
                drop(report);
                staged.push(staged_snap);
            }
            Ok(outputs)
        });
        self.finish(written, staged, &names, owner)
    }

    /// Reads the files changed since the last run and replaces only their
    /// rows, the same way a refresh does.
    fn index_changed(&self) -> Result<Vec<FamilyOutput>> {
        let t_scan = self.profile.map(|_| Instant::now());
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
            owner,
            families: &families,
            saved_files: &saved_files,
            working: &self.working,
            indexing: &|files| self.indexing(files),
            profile: self.profile,
        };
        let work = reader.work(changes.changed, changes.removed)?;
        let work_files: usize = work.values().map(|(_, p, r)| p.len() + r.len()).sum();
        if let (Some(p), Some(t)) = (self.profile, t_scan) {
            p.write_stage(
                None,
                "vfs_scan",
                t.elapsed().as_nanos() as u64,
                work_files,
                0,
            );
        }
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
        let written = timed(self.profile, None, "duckdb_insert", work_files, || {
            self.writer
                .in_transaction(|| output::apply_refresh(self.writer, self.ontology, &refresh))
        });
        let outputs: Vec<FamilyOutput> = names
            .iter()
            .filter_map(|name| {
                let read = refresh.families.iter().find(|f| f.family.group() == *name);
                match read {
                    Some(family) => Some(family.output.clone()),
                    None => families.iter().find(|f| f.group() == *name).map(|family| {
                        let files = saved_files.get(name).map_or(0, Vec::len);
                        output::family_output(*family, files, &SyncReport::default())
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
        timed(self.profile, None, "commit", 0, || -> Result<()> {
            self.writer.complete(&self.git.commit_sha)?;
            commit(staged)?;
            self.save_state(families, owner)
        })?;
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
                modified(&snapshot_manifest(&self.state_dir, *family))
                    .is_none_or(|read| edited >= read)
            })
    }

    fn indexing(&self, files: usize) -> Indexing<'_> {
        let cancel = self.cancel.clone();
        let (started, budget) = (Instant::now(), Duration::from_millis(self.budget_ms));
        Indexing {
            cancel: Arc::new(move || cancel.load(Ordering::Relaxed) || started.elapsed() > budget),
            bars: self.progress.map(|bars| bars.family(files)),
            profile: self.profile,
        }
    }

    fn cancelled(&self) -> bool {
        self.cancel.load(Ordering::Relaxed)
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

fn memory_budget() -> MemoryBudget {
    std::env::var("ORBIT_MEMORY_BUDGET_MB")
        .ok()
        .and_then(|val| val.parse::<usize>().ok())
        .filter(|&mb| mb > 0)
        .map_or_else(MemoryBudget::default, |mb| {
            MemoryBudget::from_total_bytes(mb.saturating_mul(1024 * 1024))
        })
}

fn snapshot_dir(state_dir: &Path, family: Language) -> PathBuf {
    state_dir.join(format!("graph.{}", family.group()))
}

fn snapshot_manifest(state_dir: &Path, family: Language) -> PathBuf {
    snapshot_dir(state_dir, family).join("MANIFEST")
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
            let snapshot = modified(&snapshot_manifest(state_dir, language));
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

fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut os = path.as_os_str().to_os_string();
    os.push(suffix);
    PathBuf::from(os)
}

impl Staged {
    fn prepare(target: PathBuf, clone_existing: bool, read_at: SystemTime) -> Result<Self> {
        let staging = suffixed(&target, ".staging");
        if staging.exists() {
            std::fs::remove_dir_all(&staging).with_context(|| {
                format!("failed to clear staging snapshot at {}", staging.display())
            })?;
        }
        std::fs::create_dir_all(&staging).with_context(|| {
            format!("failed to create staging snapshot at {}", staging.display())
        })?;
        if clone_existing && target.join("MANIFEST").is_file() {
            for entry in std::fs::read_dir(&target)? {
                let src = entry?.path();
                let Some(name) = src.file_name() else {
                    continue;
                };
                let dst = staging.join(name);
                if src.extension().and_then(|s| s.to_str()) == Some("sst") {
                    if std::fs::hard_link(&src, &dst).is_err() {
                        std::fs::copy(&src, &dst)?;
                    }
                } else if name == "MANIFEST" {
                    std::fs::copy(&src, &dst)?;
                }
            }
        }
        Ok(Self {
            staging,
            target,
            read_at,
            committed: false,
        })
    }

    fn save(
        &self,
        session: &mut Session,
        program_hash: u64,
        family: &str,
        files: usize,
        profile: Option<&ProfileWriter>,
    ) -> Result<()> {
        timed(profile, Some(family), "sst_save", files, || {
            with_signals(profile, family, |s| {
                session.save_with_signals(program_hash, s)
            })
        })
        .with_context(|| format!("failed to stage the snapshot at {}", self.staging.display()))?;
        if let Some(p) = profile {
            p.write_memory(family, &session.memory_snapshot());
        }
        Ok(())
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if !self.committed {
            let _ = std::fs::remove_dir_all(&self.staging);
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
        let old = suffixed(&staged.target, ".old");
        if old.exists() {
            let _ = std::fs::remove_dir_all(&old);
        }
        let had_target = staged.target.exists();
        if had_target {
            std::fs::rename(&staged.target, &old).with_context(|| {
                format!("failed to rotate snapshot at {}", staged.target.display())
            })?;
        }
        if let Err(err) = std::fs::rename(&staged.staging, &staged.target) {
            if had_target {
                let _ = std::fs::rename(&old, &staged.target);
            }
            return Err(err).with_context(|| {
                format!("failed to save the snapshot at {}", staged.target.display())
            });
        }
        staged.committed = true;
        if had_target {
            let _ = std::fs::remove_dir_all(&old);
        }
        std::fs::File::options()
            .write(true)
            .open(staged.target.join("MANIFEST"))?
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
    working: &workspace::GitChanges,
    files: Vec<String>,
) -> (Vec<String>, Vec<String>) {
    let indexed: FxHashSet<&str> = saved_files.values().flatten().map(String::as_str).collect();
    let mut candidates: Vec<String> = working.changed.iter().cloned().chain(files).collect();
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
        .iter()
        .filter(|path| indexed.contains(path.as_str()) && !repo.join(path).exists())
        .cloned()
        .collect();
    (changed, removed)
}

pub(super) type SavedFiles = BTreeMap<&'static str, Vec<String>>;

struct SavedEntry {
    path: PathBuf,
    exists: bool,
    files: Vec<String>,
}

pub(super) struct Saved {
    state_dir: PathBuf,
    entries: BTreeMap<&'static str, SavedEntry>,
}

impl Saved {
    pub(super) fn open(state_dir: &Path, families: &[Language]) -> Result<Self> {
        let compiled = cgi_next::plan()?;
        let open = |family: &Language| -> Result<_> {
            let path = snapshot_dir(state_dir, *family);
            let (exists, files) = match Session::read_file_list(&path, compiled.program_hash()) {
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
                    path,
                    exists,
                    files,
                },
            ))
        };
        let entries = families.iter().map(open).collect::<Result<_>>()?;
        Ok(Self {
            state_dir: state_dir.to_path_buf(),
            entries,
        })
    }

    pub(super) fn files(&self) -> SavedFiles {
        (self.entries.iter())
            .map(|(family, entry)| (*family, entry.files.clone()))
            .collect()
    }

    fn open_family(
        &mut self,
        compiled: &CompiledPlan,
        family: Language,
        read_at: SystemTime,
    ) -> Result<(Staged, Session)> {
        let (target, exists) = match self.entries.remove(family.group()) {
            Some(entry) => (entry.path, entry.exists),
            None => (snapshot_dir(&self.state_dir, family), false),
        };
        let staged = Staged::prepare(target, exists, read_at)?;
        let session = compiled
            .open_session(&staged.staging, Config::default(), memory_budget())
            .with_context(|| format!("failed to load {}", staged.target.display()))?;
        Ok((staged, session))
    }
}

/// One family's run meter and progress.
pub(super) struct Indexing<'a> {
    pub cancel: Arc<dyn Fn() -> bool + Send + Sync>,
    pub bars: Option<FamilyBars>,
    pub profile: Option<&'a ProfileWriter>,
}

impl Indexing<'_> {
    /// Reindexes `session` over `repository` (optionally limited to `only`).
    fn reindex(
        self,
        compiled: &CompiledPlan,
        family: Language,
        session: &mut Session,
        repository: &Vfs<()>,
        only: Option<&FxHashSet<&str>>,
        print: &dyn Fn(&Vfs<()>, &str) -> Fingerprint,
    ) -> Result<SyncReport> {
        let profile = self.profile;
        let fresh = session.is_empty();
        let group = family.group();
        let enabled = cgi_next::language::members(group);
        let mut run = || -> std::result::Result<SyncReport, cgi_next::Error> {
            let t_sync = profile.map(|_| Instant::now());
            let report = sync_vfs(
                session,
                compiled,
                &enabled,
                repository,
                only,
                print,
                self.cancel.as_ref(),
            )?;
            let alive = session.alive_names().count();
            if let (Some(p), Some(t)) = (profile, t_sync) {
                let skipped = report.failures.iter().filter(|f| f.cut).count();
                p.write_stage(
                    Some(group),
                    "parse_sync",
                    t.elapsed().as_nanos() as u64,
                    alive,
                    skipped,
                );
            }
            timed(profile, Some(group), "run_phases", alive, || {
                with_signals(profile, group, |signals| {
                    for phase_idx in 0..compiled.plan.program.phases.len() {
                        if (self.cancel)() || session.aborted() {
                            return Err(cgi_next::Error::Killed("cancelled".to_owned()));
                        }
                        run_phases(&compiled.plan, phase_idx..phase_idx + 1, session, signals);
                    }
                    Ok(())
                })
            })?;
            if session.aborted() {
                return Err(cgi_next::Error::Killed("cancelled".to_owned()));
            }
            Ok(report)
        };
        let report = run().map_err(|error| match fresh {
            true => anyhow::Error::new(error),
            false => anyhow::Error::new(cgi_next::Error::Reindex {
                cause: Box::new(error),
            })
            .context("the saved index is unchanged; run `orbit index` to reindex"),
        })?;
        self.bars.inspect(FamilyBars::done);
        Ok(report)
    }
}

type IndexingFor<'a> = dyn Fn(usize) -> Indexing<'a> + 'a;

/// How `orbit index` and a refresh read changed files into the saved graph.
pub(super) struct Reader<'a> {
    pub git: &'a GitInfo,
    pub ontology: &'a ontology::Ontology,
    pub owner: Option<Language>,
    pub families: &'a [Language],
    pub saved_files: &'a SavedFiles,
    pub working: &'a workspace::GitChanges,
    pub indexing: &'a IndexingFor<'a>,
    pub profile: Option<&'a ProfileWriter>,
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
        let compiled = cgi_next::plan()?;
        let print = input::print(&self.git.repo_path, self.working)?;
        let tables = Tables::load(self.ontology, &Default::default())?;
        let read_at = SystemTime::now();
        let mut refreshed: Vec<Refreshed> = Vec::new();
        let mut files: BTreeMap<&'static str, Vec<String>> = BTreeMap::new();
        let mut files_changed = false;
        for (family, paths, _) in work.into_values() {
            if cancelled() {
                return Err(tui::cancelled("Indexing cancelled."));
            }
            let opened = saved.open_family(compiled, family, read_at)?;
            let (family_refreshed, family_files, changed) =
                self.read_family(compiled, family, opened, paths, &tables, &print)?;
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
        compiled: &CompiledPlan,
        family: Language,
        (snapshot, mut session): (Staged, Session),
        paths: Vec<String>,
        tables: &Tables,
        print: &dyn Fn(&Vfs<()>, &str) -> Fingerprint,
    ) -> Result<(Refreshed, Vec<String>, bool)> {
        let before: FxHashSet<String> = session.alive_names().map(str::to_string).collect();
        let files = paths.len();
        let mut current: Vec<String> = before.iter().cloned().chain(paths).collect();
        current.sort_unstable();
        current.dedup();
        let repository = input::paths(&self.git.repo_path, current)?;
        let report = (self.indexing)(files).reindex(
            compiled,
            family,
            &mut session,
            &repository,
            None,
            print,
        )?;
        let now: Vec<String> = session.alive_names().map(str::to_string).collect();
        let changed = now.len() != before.len() || now.iter().any(|f| !before.contains(f));
        let touched: FxHashSet<String> =
            now.iter().cloned().chain(report.removed.clone()).collect();
        let replacement = timed(
            self.profile,
            Some(family.group()),
            "export",
            touched.len(),
            || output::replacement(self.git, self.ontology, tables, &session, &touched),
        )?;
        snapshot.save(
            &mut session,
            compiled.program_hash(),
            family.group(),
            now.len(),
            self.profile,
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
            profile: None,
        };

        assert!(project.run(false).is_err());

        assert!(!snapshot_dir(&state_dir, Language::named("python").unwrap()).exists());
        assert!(
            manifest::load_incremental_state(&manifest_path, git_info.project_id)
                .unwrap()
                .is_none()
        );
    }
}
