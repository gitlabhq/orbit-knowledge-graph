use anyhow::Result;
use arrow::array::{BooleanArray, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use code_graph_incremental::backend::tables::{Scope, Tables};
use code_graph_incremental::driver::{self, Report};
use code_graph_incremental::language::Language;
use code_graph_incremental::{Envelope, Scalar};
use orbit_arrow::ArrowUtils;
use rustc_hash::FxHashSet;
use std::sync::Mutex;
use std::time::Duration;

use rustc_hash::FxHashMap;
use tree_vm::{Engine, Event, Observer, Session};

use crate::database::GraphWriter;
use crate::workspace::GitInfo;

#[derive(Clone, serde::Serialize)]
pub(crate) struct FamilyOutput {
    family: String,
    files: usize,
    pub(super) skipped_files: usize,
}

#[derive(Clone, serde::Serialize)]
pub(super) struct SlowFile {
    path: String,
    language: String,
    ms: f64,
}

impl SlowFile {
    pub(super) fn line(&self) -> String {
        format!("{:<10} {:>6.0} ms  {}", self.language, self.ms, self.path)
    }
}

/// Each input's time summed over the scans that walked it.
#[derive(Default)]
pub(super) struct Timings(Mutex<FxHashMap<String, Duration>>);

impl Observer for Timings {
    fn on(&self, _: &str, e: Event<'_>) {
        if let Event::Node { tree, elapsed, .. } = e
            && !tree.is_empty()
        {
            let mut spent = self.0.lock().expect("timings are never poisoned");
            *spent.entry(tree.to_string()).or_default() += elapsed;
        }
    }
}

impl Timings {
    pub(super) fn slowest(&self, count: usize) -> Vec<SlowFile> {
        let spent = self.0.lock().expect("timings are never poisoned");
        let mut files: Vec<(&String, &Duration)> = spent.iter().collect();
        files.sort_by_key(|(_, elapsed)| std::cmp::Reverse(**elapsed));
        (files.into_iter())
            .filter_map(|(path, elapsed)| {
                Some(SlowFile {
                    path: path.clone(),
                    language: Language::from_path(path)?.name().to_owned(),
                    ms: elapsed.as_secs_f64() * 1000.0,
                })
            })
            .take(count)
            .collect()
    }
}

pub(super) struct Exporter<'a> {
    git: &'a GitInfo,
    writer: &'a GraphWriter,
    ontology: &'a ontology::Ontology,
    directories: FxHashSet<i64>,
    files: FxHashSet<i64>,
    containment: FxHashSet<(i64, i64)>,
}

impl<'a> Exporter<'a> {
    pub(super) fn new(
        git: &'a GitInfo,
        writer: &'a GraphWriter,
        ontology: &'a ontology::Ontology,
    ) -> Self {
        Self {
            git,
            writer,
            ontology,
            directories: FxHashSet::default(),
            files: FxHashSet::default(),
            containment: FxHashSet::default(),
        }
    }

    pub(super) fn write(
        &mut self,
        family: Language,
        engine: &Engine,
        state: &Session,
        report: &Report,
    ) -> Result<FamilyOutput> {
        let tables = code_graph_incremental::backend::tables::export(
            engine,
            state,
            report,
            &Tables::load(engine, self.ontology, &Default::default())?,
            &envelope(self.git),
            &Scope::all(),
        )?;
        self.insert(tables)?;
        Ok(family_output(family, driver::names(state).count(), report))
    }

    fn insert(&mut self, tables: Vec<(String, RecordBatch)>) -> Result<()> {
        for (table, batch) in tables {
            let batch = self.unseen(&table, &batch)?;
            self.writer.insert_batch(&table, &batch)?;
        }
        Ok(())
    }

    fn unseen(&mut self, table: &str, batch: &RecordBatch) -> Result<RecordBatch> {
        let keep: Vec<bool> = match table {
            "gl_directory" => {
                let ids = int_column(batch, "id")?;
                (0..batch.num_rows())
                    .map(|row| self.directories.insert(ids.value(row)))
                    .collect()
            }
            "gl_file" => {
                let ids = int_column(batch, "id")?;
                (0..batch.num_rows())
                    .map(|row| self.files.insert(ids.value(row)))
                    .collect()
            }
            "gl_edge" => {
                let sources = int_column(batch, "source_id")?;
                let targets = int_column(batch, "target_id")?;
                let kinds = string_column(batch, "target_kind")?;
                (0..batch.num_rows())
                    .map(|row| {
                        !matches!(kinds.value(row), "Directory" | "File")
                            || self
                                .containment
                                .insert((sources.value(row), targets.value(row)))
                    })
                    .collect()
            }
            _ => return Ok(batch.clone()),
        };
        if keep.iter().all(|keep| *keep) {
            return Ok(batch.clone());
        }
        Ok(arrow::compute::filter_record_batch(
            batch,
            &BooleanArray::from(keep),
        )?)
    }
}

pub(super) fn family_output(family: Language, files: usize, report: &Report) -> FamilyOutput {
    FamilyOutput {
        family: family.group().to_string(),
        files,
        skipped_files: report.failures.iter().filter(|f| f.stop.is_some()).count(),
    }
}

fn int_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array> {
    ArrowUtils::get_column_by_name(batch, name)
        .ok_or_else(|| anyhow::anyhow!("export batch has no Int64 column {name}"))
}

fn string_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a StringArray> {
    ArrowUtils::get_column_by_name(batch, name)
        .ok_or_else(|| anyhow::anyhow!("export batch has no Utf8 column {name}"))
}

pub(super) struct Replacement {
    edge_table: String,
    files: Vec<String>,
    rows: Vec<(String, RecordBatch)>,
    edges: Vec<RecordBatch>,
}

pub(super) fn replacement(
    git: &GitInfo,
    ontology: &ontology::Ontology,
    engine: &Engine,
    state: &Session,
    report: &Report,
    files: &FxHashSet<String>,
) -> Result<Replacement> {
    let envelope = envelope(git);
    let tables = Tables::load(engine, ontology, &Default::default())?;
    let edge_table = ontology
        .local_edge_table_name()
        .ok_or_else(|| anyhow::anyhow!("local_db.edge_table.name must be configured"))?;
    let directories = ontology
        .get_node("Directory")
        .map(|node| node.destination_table.as_str());
    let mut rows = Vec::new();
    let mut edges = Vec::new();
    let only: FxHashSet<String> = driver::names(state)
        .filter(|label| files.contains(*label))
        .map(str::to_string)
        .collect();
    let scope = Scope {
        include_directories: false,
        owns_file: &|_| true,
        only: Some(&only),
    };
    for (table, batch) in code_graph_incremental::backend::tables::export(
        engine, state, report, &tables, &envelope, &scope,
    )? {
        if table == edge_table {
            edges.push(batch);
            continue;
        }
        if Some(table.as_str()) == directories {
            continue;
        }
        let Some(column) = ["file_path", "path"]
            .into_iter()
            .find(|name| batch.schema().column_with_name(name).is_some())
        else {
            continue;
        };
        let paths = string_column(&batch, column)?;
        let keep: BooleanArray = (0..batch.num_rows())
            .map(|row| Some(files.contains(paths.value(row))))
            .collect();
        rows.push((table, arrow::compute::filter_record_batch(&batch, &keep)?));
    }
    let mut ids = FxHashSet::default();
    for (_, batch) in &rows {
        ids.extend(int_column(batch, "id")?.values().iter().copied());
    }
    let edges = edges
        .into_iter()
        .map(|batch| {
            let sources = int_column(&batch, "source_id")?;
            let targets = int_column(&batch, "target_id")?;
            let keep: BooleanArray = (0..batch.num_rows())
                .map(|row| {
                    Some(ids.contains(&sources.value(row)) || ids.contains(&targets.value(row)))
                })
                .collect();
            Ok(arrow::compute::filter_record_batch(&batch, &keep)?)
        })
        .collect::<Result<_>>()?;
    Ok(Replacement {
        edge_table: edge_table.to_string(),
        files: files.iter().cloned().collect(),
        rows,
        edges,
    })
}

fn envelope(git: &GitInfo) -> Envelope<'_> {
    Envelope::new([
        ("project_id", Scalar::Int(git.project_id)),
        ("branch", Scalar::Str(&git.branch)),
        ("commit_sha", Scalar::Str(&git.commit_sha)),
    ])
}

/// The directories that hold `paths`, and the edges between them.
pub(super) fn directory_rows(
    git: &GitInfo,
    ontology: &ontology::Ontology,
    paths: &[&str],
) -> Result<Vec<(String, RecordBatch)>> {
    Ok(code_graph_incremental::backend::tables::export_directories(
        paths,
        ontology,
        &envelope(git),
    )?)
}

/// Writes what a refresh read: each family's rows, then every directory
/// again when files came or went.
pub(super) fn apply_refresh(
    writer: &GraphWriter,
    ontology: &ontology::Ontology,
    refresh: &super::state::Refresh,
) -> Result<()> {
    for replacement in refresh.families.iter().map(|family| &family.replacement) {
        apply(writer, ontology, replacement)?;
    }
    if let Some(rows) = &refresh.directories {
        writer.delete_directories(ontology)?;
        for (table, batch) in rows {
            writer.insert_batch(table, batch)?;
        }
    }
    Ok(())
}

fn apply(
    writer: &GraphWriter,
    ontology: &ontology::Ontology,
    replacement: &Replacement,
) -> Result<()> {
    writer.delete_files(ontology, &replacement.files)?;
    for (table, batch) in &replacement.rows {
        writer.insert_batch(table, batch)?;
    }
    for batch in &replacement.edges {
        writer.insert_batch(&replacement.edge_table, batch)?;
    }
    Ok(())
}
