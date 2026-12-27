use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context as _, Result};
use arrow::record_batch::RecordBatch;
use code_graph_incremental::CompiledPlan;
use code_graph_incremental::backend::tables::Tables;
use code_graph_incremental::frontend::{SyncLimits, SyncReport, sync_vfs};
use code_graph_incremental::language::Language;
use code_graph_incremental::profile::ProfileWriter;
use orbit_utils::vfs::Vfs;
use rustc_hash::{FxHashMap, FxHashSet};
use tree_vm_next::vm::run_phases;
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
    pub working: OnceLock<workspace::GitChanges>,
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
    let Some(p) = profile else {
        return f(&Signals::noop());
    };
    let (signals, rx) = Signals::profiling();
    std::thread::scope(|scope| {
        let drainer = scope.spawn(move || p.drain(family, rx));
        let out = f(&signals);
        drop(signals);
        let _ = drainer.join();
        out
    })
}

fn load_working<'a>(
    cell: &'a OnceLock<workspace::GitChanges>,
    repo: &Path,
) -> Result<&'a workspace::GitChanges> {
    if let Some(working) = cell.get() {
        return Ok(working);
    }
    let working = workspace::git_working_changes(repo)?;
    Ok(cell.get_or_init(|| working))
}

impl Project<'_> {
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

    fn working(&self) -> Result<&workspace::GitChanges> {
        load_working(&self.working, &self.git.repo_path)
    }

    fn index_all(&self) -> Result<Vec<FamilyOutput>> {
        let t_scan = self.profile.map(|_| Instant::now());
        let (repo_path, working_cell) = (&self.git.repo_path, &self.working);
        let (repository, print, compiled) = std::thread::scope(|scope| {
            let print =
                scope.spawn(|| input::print(repo_path, load_working(working_cell, repo_path)?));
            let compiled = scope.spawn(code_graph_incremental::plan);
            let repository = input::directory(repo_path);
            let print = print
                .join()
                .unwrap_or_else(|_| Err(anyhow::anyhow!("git_index_blobs panicked")));
            let compiled = compiled.join().unwrap_or_else(|_| {
                Err(code_graph_incremental::Error::Killed(
                    "plan panicked".to_owned(),
                ))
            });
            (repository, print, compiled)
        });
        let repository = repository?;
        let print = print?;
        let compiled = compiled?;
        let mut counts: BTreeMap<&'static str, usize> = BTreeMap::new();
        let mut total = 0usize;
        for file in repository.files() {
            total += 1;
            let group = Language::from_path(&file.path).map_or("other", Language::group);
            *counts.entry(group).or_default() += 1;
        }
        if let (Some(p), Some(t)) = (self.profile, t_scan) {
            p.write_stage(None, "vfs_scan", t.elapsed().as_nanos() as u64, total, 0);
            p.write_memory_at("all", "vfs_scan", None);
        }
        self.begin_progress(counts.iter().map(|(&group, &n)| (group, Some(n))));
        if self.cancelled() {
            return Err(tui::cancelled("Indexing cancelled."));
        }
        std::fs::create_dir_all(&self.state_dir)?;
        let read_at = SystemTime::now();
        let staged = Staged::prepare(snapshot_dir(&self.state_dir), false, read_at)?;
        let cfg = Config {
            abort: Some(self.cancel.clone()),
            ..Config::default()
        };
        let mut session = compiled.open_session(&staged.staging, cfg, memory_budget())?;
        let report = self
            .indexing(total)
            .reindex(compiled, &mut session, repository, print)?;
        staged.save(&mut session, compiled.program_hash(), total, self.profile)?;
        let (items, store) = session.into_store();
        let written = self.writer.in_transaction(|| {
            self.writer.clear(self.ontology)?;
            Exporter::new(self.git, self.writer, self.ontology)?.write(
                &store,
                &items,
                &report,
                self.profile,
            )
        });
        drop(store);
        drop(items);
        drop(report);
        self.finish(written, Some(staged))
    }

    fn index_changed(&self) -> Result<Vec<FamilyOutput>> {
        let t_scan = self.profile.map(|_| Instant::now());
        let saved = self.load_state()?;
        let saved_files = read_saved_files(&self.state_dir)?;
        let changes = self.changes(&saved, &saved_files)?;
        let work_files = changes.changed.len() + changes.removed.len();
        if let (Some(p), Some(t)) = (self.profile, t_scan) {
            p.write_stage(
                None,
                "vfs_scan",
                t.elapsed().as_nanos() as u64,
                work_files,
                0,
            );
        }
        let mut family_changes: BTreeMap<&'static str, Option<usize>> = BTreeMap::new();
        for path in &saved_files {
            let group = Language::from_path(path).map_or("other", Language::group);
            family_changes.entry(group).or_insert(None);
        }
        for path in changes.changed.iter().chain(&changes.removed) {
            let group = Language::from_path(path).map_or("other", Language::group);
            let slot = family_changes.entry(group).or_insert(Some(0));
            *slot = Some(slot.unwrap_or(0) + 1);
        }
        self.begin_progress(family_changes.into_iter());
        if work_files == 0 {
            let outputs = output::family_outputs_from_names(&saved_files);
            return self.finish(Ok(outputs), None);
        }
        if self.cancelled() {
            return Err(tui::cancelled("Indexing cancelled."));
        }
        let refresh = refresh_session(
            self.git,
            self.ontology,
            &self.state_dir,
            self.working()?,
            changes.changed,
            changes.removed,
            self.indexing(work_files),
            self.profile,
        )?;
        let written = timed(self.profile, None, "duckdb_insert", work_files, || {
            self.writer
                .in_transaction(|| output::apply_refresh(self.writer, self.ontology, &refresh))
        });
        self.finish(written.map(|()| refresh.outputs), refresh.snapshot)
    }

    fn finish<T>(&self, written: Result<T>, staged: Option<Staged>) -> Result<T> {
        let value = written?;
        timed(self.profile, None, "commit", 0, || -> Result<()> {
            self.writer.complete(&self.git.commit_sha)?;
            if let Some(staged) = staged {
                commit(staged)?;
            }
            self.save_state()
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
        saved_files: &[String],
    ) -> Result<workspace::GitChanges> {
        let repo = &self.git.repo_path;
        let mut changes = workspace::git_committed_changes(repo, &saved.commit_sha)?;
        let indexed: FxHashSet<&str> = saved_files.iter().map(String::as_str).collect();
        for path in self.working()?.paths().chain(&saved.dirty_paths) {
            match repo.join(path).is_file() {
                true if !indexed.contains(path.as_str()) || self.edited_since_read(path) => {
                    changes.changed.push(path.clone())
                }
                true => {}
                false if !saved.dirty_removed.contains(path) => changes.removed.push(path.clone()),
                false => {}
            }
        }
        Ok(changes.settled())
    }

    fn edited_since_read(&self, path: &str) -> bool {
        let Some(edited) = modified(&self.git.repo_path.join(path)) else {
            return true;
        };
        modified(&snapshot_manifest(&self.state_dir)).is_none_or(|read| edited >= read)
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

    fn save_state(&self) -> Result<()> {
        let working = self.working()?;
        manifest::save_incremental_state(
            self.manifest_path,
            self.git.project_id,
            &manifest::IncrementalState {
                commit_sha: self.git.commit_sha.clone(),
                dirty_paths: working.paths().cloned().collect(),
                dirty_removed: working.removed.clone(),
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

fn snapshot_dir(state_dir: &Path) -> PathBuf {
    state_dir.join("graph")
}

fn snapshot_manifest(state_dir: &Path) -> PathBuf {
    snapshot_dir(state_dir).join("MANIFEST")
}

fn modified(path: &Path) -> Option<SystemTime> {
    std::fs::metadata(path)
        .and_then(|meta| meta.modified())
        .ok()
}

pub(super) fn changed_since_snapshot(repo: &Path, state_dir: &Path, files: &[&str]) -> Vec<String> {
    let Some(snapshot) = modified(&snapshot_manifest(state_dir)) else {
        return Vec::new();
    };
    files
        .iter()
        .filter(|file| {
            Language::from_path(file).is_some()
                && modified(&repo.join(file)).is_some_and(|file| file > snapshot)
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
                if matches!(
                    src.extension().and_then(|s| s.to_str()),
                    Some("pack" | "sst")
                ) {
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
        files: usize,
        profile: Option<&ProfileWriter>,
    ) -> Result<()> {
        timed(profile, None, "sst_save", files, || {
            with_signals(profile, "all", |s| session.save(program_hash, s))
        })
        .with_context(|| format!("failed to stage the snapshot at {}", self.staging.display()))?;
        if let Some(p) = profile {
            p.write_memory_at("all", "sst_save", Some(&session.memory_snapshot()));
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

pub(super) struct Refresh {
    pub replacement: Option<Replacement>,
    pub directories: Option<Vec<(String, RecordBatch)>>,
    pub outputs: Vec<FamilyOutput>,
    pub snapshot: Option<Staged>,
}

pub(super) fn commit(mut staged: Staged) -> Result<()> {
    let old = suffixed(&staged.target, ".old");
    if old.exists() {
        let _ = std::fs::remove_dir_all(&old);
    }
    let had_target = staged.target.exists();
    if had_target {
        std::fs::rename(&staged.target, &old)
            .with_context(|| format!("failed to rotate snapshot at {}", staged.target.display()))?;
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
    Ok(())
}

pub(super) fn read_saved_files(state_dir: &Path) -> Result<Vec<String>> {
    let compiled = code_graph_incremental::plan()?;
    let path = snapshot_dir(state_dir);
    let entries = Session::read_file_list(&path, compiled.program_hash())
        .with_context(|| format!("failed to load {}", path.display()))?;
    Ok(entries.into_iter().map(|(name, _)| name).collect())
}

pub(super) fn refresh_changes(
    repo: &Path,
    state_dir: &Path,
    saved_files: &[String],
    working: &workspace::GitChanges,
    files: Vec<String>,
) -> (Vec<String>, Vec<String>) {
    let indexed: FxHashSet<&str> = saved_files.iter().map(String::as_str).collect();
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

pub(super) struct Indexing<'a> {
    pub cancel: Arc<dyn Fn() -> bool + Send + Sync>,
    pub bars: Option<FamilyBars>,
    pub profile: Option<&'a ProfileWriter>,
}

impl Indexing<'_> {
    fn reindex<P: Fn(&Vfs<()>, &str) -> Fingerprint>(
        self,
        compiled: &CompiledPlan,
        session: &mut Session,
        repository: Arc<Vfs<()>>,
        print: P,
    ) -> Result<SyncReport> {
        let profile = self.profile;
        let fresh = session.is_empty();
        let run = || -> std::result::Result<SyncReport, code_graph_incremental::Error> {
            let t_sync = profile.map(|_| Instant::now());
            let report = sync_vfs(
                session,
                compiled,
                &[],
                &repository,
                None,
                SyncLimits::default(),
                &print,
                self.cancel.as_ref(),
            )?;
            drop(repository);
            drop(print);
            let alive = session.alive_names().count();
            if let (Some(p), Some(t)) = (profile, t_sync) {
                let skipped = report.failures.iter().filter(|f| f.cut).count();
                p.write_stage(
                    None,
                    "parse_sync",
                    t.elapsed().as_nanos() as u64,
                    alive,
                    skipped,
                );
                p.write_memory_at("all", "parse_sync", Some(&session.memory_snapshot()));
            }
            if (self.cancel)() || session.aborted() {
                return Err(code_graph_incremental::Error::Killed(
                    "cancelled".to_owned(),
                ));
            }
            let prev_abort = session.cfg.abort.replace(Arc::new(AtomicBool::new(false)));
            let abort = session.cfg.abort.clone().expect("abort");
            timed(profile, None, "run_phases", alive, || {
                code_graph_incremental::watch_cancel(&abort, self.cancel.as_ref(), || {
                    with_signals(profile, "all", |signals| {
                        run_phases(
                            &compiled.plan,
                            0..compiled.plan.program.phases.len(),
                            session,
                            signals,
                        );
                    });
                });
            });
            session.cfg.abort = prev_abort;
            if (self.cancel)() || abort.load(Ordering::Relaxed) || session.aborted() {
                return Err(code_graph_incremental::Error::Killed(
                    "cancelled".to_owned(),
                ));
            }
            Ok(report)
        };
        let report = run().map_err(|error| match fresh {
            true => anyhow::Error::new(error),
            false => anyhow::Error::new(code_graph_incremental::Error::Reindex {
                cause: Box::new(error),
            })
            .context("the saved index is unchanged; run `orbit index` to reindex"),
        })?;
        self.bars.inspect(FamilyBars::done);
        Ok(report)
    }
}

fn project_versions(session: &Session, compiled: &CompiledPlan) -> FxHashMap<u32, u32> {
    session
        .items
        .iter()
        .filter(|e| e.alive && e.name.is_empty())
        .map(|e| (compiled.plan.program.scope_group(e.scope), e.version))
        .collect()
}

fn record_groups(
    session: &Session,
    compiled: &CompiledPlan,
    paths: &[String],
    groups: &mut FxHashSet<u32>,
) {
    for path in paths {
        if let Some(id) = session.item_id(path) {
            let entry = &session.items[id as usize];
            if entry.alive && entry.scope != 0 {
                groups.insert(compiled.plan.program.scope_group(entry.scope));
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn refresh_session(
    git: &GitInfo,
    ontology: &ontology::Ontology,
    state_dir: &Path,
    working: &workspace::GitChanges,
    changed: Vec<String>,
    removed: Vec<String>,
    indexing: Indexing<'_>,
    profile: Option<&ProfileWriter>,
) -> Result<Refresh> {
    let compiled = code_graph_incremental::plan()?;
    let print = input::print(&git.repo_path, working)?;
    let tables = Tables::load(ontology, &Default::default())?;
    let read_at = SystemTime::now();
    let target = snapshot_dir(state_dir);
    let staged = Staged::prepare(target.clone(), true, read_at)?;
    let mut session = compiled
        .open_session(&staged.staging, Config::default(), memory_budget())
        .with_context(|| format!("failed to load {}", target.display()))?;
    let before: FxHashSet<String> = session.alive_names().map(str::to_string).collect();
    let pre_projects = project_versions(&session, compiled);
    let mut affected_groups: FxHashSet<u32> = FxHashSet::default();
    record_groups(&session, compiled, &changed, &mut affected_groups);
    record_groups(&session, compiled, &removed, &mut affected_groups);
    let removed_set: FxHashSet<&str> = removed.iter().map(String::as_str).collect();
    let changed_set: FxHashSet<&str> = changed.iter().map(String::as_str).collect();
    let mut current: Vec<String> = before
        .iter()
        .filter(|path| !removed_set.contains(path.as_str()) || changed_set.contains(path.as_str()))
        .cloned()
        .chain(changed.iter().cloned())
        .collect();
    current.sort_unstable();
    current.dedup();
    let repository = input::paths(&git.repo_path, current)?;
    let report = indexing.reindex(compiled, &mut session, repository, print)?;
    record_groups(&session, compiled, &changed, &mut affected_groups);
    let post_projects = project_versions(&session, compiled);
    for (&group, &ver) in &post_projects {
        if pre_projects.get(&group) != Some(&ver) {
            affected_groups.insert(group);
        }
    }
    for (&group, &ver) in &pre_projects {
        if post_projects.get(&group) != Some(&ver) {
            affected_groups.insert(group);
        }
    }
    let now: Vec<String> = session.alive_names().map(str::to_string).collect();
    let files_changed = now.len() != before.len() || now.iter().any(|f| !before.contains(f));
    let mut touched: FxHashSet<String> = changed
        .into_iter()
        .chain(removed)
        .chain(report.removed.iter().cloned())
        .collect();
    if !affected_groups.is_empty() {
        for entry in &session.items {
            if entry.alive
                && !entry.name.is_empty()
                && entry.scope != 0
                && affected_groups.contains(&compiled.plan.program.scope_group(entry.scope))
            {
                touched.insert(entry.name.clone());
            }
        }
    }
    let replacement = if touched.is_empty() {
        None
    } else {
        Some(timed(profile, None, "export", touched.len(), || {
            output::replacement(git, ontology, &tables, &session, &touched)
        })?)
    };
    let directories = if files_changed {
        let paths: Vec<&str> = now.iter().map(String::as_str).collect();
        Some(output::directory_rows(git, ontology, &paths)?)
    } else {
        None
    };
    staged.save(&mut session, compiled.program_hash(), now.len(), profile)?;
    let outputs = output::family_outputs(&session, &report);
    drop(session);
    drop(report);
    Ok(Refresh {
        replacement,
        directories,
        outputs,
        snapshot: Some(staged),
    })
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
            working: OnceLock::from(workspace::GitChanges::default()),
            profile: None,
        };

        assert!(project.run(false).is_err());

        assert!(!snapshot_dir(&state_dir).exists());
        assert!(
            manifest::load_incremental_state(&manifest_path, git_info.project_id)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn incremental_edit_in_one_language_only_replaces_that_language_group() {
        let scratch = tempfile::TempDir::new().unwrap();
        let repo = dunce::canonicalize(scratch.path()).unwrap().join("repo");
        std::fs::create_dir_all(&repo).unwrap();
        git(&repo, &["init"]);
        std::fs::write(repo.join("app.rb"), "def greet\n  1\nend\n").unwrap();
        std::fs::write(repo.join("util.py"), "def helper():\n    return 1\n").unwrap();
        std::fs::write(
            repo.join("web.ts"),
            "export function render() { return 1; }\n",
        )
        .unwrap();
        std::fs::write(repo.join("README.txt"), "hello\n").unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-m", "init"]);

        let git_info = workspace::git_info(&repo).unwrap();
        let db = scratch.path().join("graph.duckdb");
        let manifest_path = scratch.path().join("manifest.duckdb");
        let state_dir = scratch.path().join("state");
        let ontology = ontology::Ontology::load_embedded().unwrap();
        let writer = GraphWriter::open_waiting(&db, &git_info, std::time::Duration::ZERO).unwrap();
        let cancel = Arc::new(AtomicBool::new(false));

        let project = Project {
            git: &git_info,
            writer: &writer,
            ontology: &ontology,
            manifest_path: &manifest_path,
            state_dir: state_dir.clone(),
            budget_ms: u64::MAX,
            cancel: &cancel,
            progress: None,
            working: OnceLock::from(workspace::GitChanges::default()),
            profile: None,
        };
        project.run(false).unwrap();
        assert!(snapshot_dir(&state_dir).join("MANIFEST").is_file());
        assert_eq!(
            writer
                .count("SELECT count(*) FROM gl_definition WHERE name = 'greet'")
                .unwrap(),
            1
        );

        std::fs::write(
            repo.join("app.rb"),
            "def greet\n  2\nend\n\ndef farewell\n  3\nend\n",
        )
        .unwrap();
        git(&repo, &["add", "app.rb"]);
        git(&repo, &["commit", "-m", "update ruby"]);
        let git_info = workspace::git_info(&repo).unwrap();
        let working = workspace::git_working_changes(&repo).unwrap();
        let refresh = refresh_session(
            &git_info,
            &ontology,
            &state_dir,
            &working,
            vec!["app.rb".to_string()],
            Vec::new(),
            Indexing {
                cancel: Arc::new(|| false),
                bars: None,
                profile: None,
            },
            None,
        )
        .unwrap();
        let replaced = refresh.replacement.as_ref().expect("ruby replacement");
        assert!(replaced.files.contains(&"app.rb".to_string()));
        assert!(!replaced.files.contains(&"util.py".to_string()));
        assert!(!replaced.files.contains(&"web.ts".to_string()));
        assert!(!replaced.files.contains(&"README.txt".to_string()));
        writer
            .in_transaction(|| output::apply_refresh(&writer, &ontology, &refresh))
            .unwrap();
        commit(refresh.snapshot.unwrap()).unwrap();
        assert_eq!(
            writer
                .count("SELECT count(*) FROM gl_definition WHERE name = 'farewell'")
                .unwrap(),
            1
        );
        assert_eq!(
            writer
                .count("SELECT count(*) FROM gl_definition WHERE name = 'helper'")
                .unwrap(),
            1
        );
        assert_eq!(
            writer
                .count("SELECT count(*) FROM gl_definition WHERE name = 'render'")
                .unwrap(),
            1
        );

        std::fs::write(repo.join("README.txt"), "updated\n").unwrap();
        let refresh_txt = refresh_session(
            &git_info,
            &ontology,
            &state_dir,
            &working,
            vec!["README.txt".to_string()],
            Vec::new(),
            Indexing {
                cancel: Arc::new(|| false),
                bars: None,
                profile: None,
            },
            None,
        )
        .unwrap();
        let replaced_txt = refresh_txt
            .replacement
            .as_ref()
            .expect("readme replacement");
        assert_eq!(replaced_txt.files, vec!["README.txt".to_string()]);
    }
}
