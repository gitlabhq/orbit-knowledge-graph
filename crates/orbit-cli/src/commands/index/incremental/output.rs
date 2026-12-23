use std::collections::BTreeMap;

use anyhow::Result;
use arrow::array::{BooleanArray, Int64Array};
use arrow::record_batch::RecordBatch;
use code_graph_incremental::backend::tables::{Scope, Tables};
use code_graph_incremental::frontend::SyncReport;
use code_graph_incremental::language::Language;
use code_graph_incremental::profile::ProfileWriter;
use code_graph_incremental::{Envelope, Scalar};
use orbit_arrow::ArrowUtils;
use rustc_hash::FxHashSet;

use tree_vm_next::{Session, SstStore, TreeMeta};

use crate::database::GraphWriter;
use crate::workspace::GitInfo;

#[derive(Clone, serde::Serialize)]
pub(crate) struct FamilyOutput {
    family: String,
    files: usize,
    pub(super) skipped_files: usize,
}

pub(super) struct Exporter<'a> {
    git: &'a GitInfo,
    writer: &'a GraphWriter,
    tables: Tables,
}

impl<'a> Exporter<'a> {
    pub(super) fn new(
        git: &'a GitInfo,
        writer: &'a GraphWriter,
        ontology: &'a ontology::Ontology,
    ) -> Result<Self> {
        Ok(Self {
            git,
            writer,
            tables: Tables::load(ontology, &Default::default())?,
        })
    }

    pub(super) fn write(
        &mut self,
        store: &SstStore,
        items: &[TreeMeta],
        report: &SyncReport,
        profile: Option<&ProfileWriter>,
    ) -> Result<Vec<FamilyOutput>> {
        let files = items
            .iter()
            .filter(|i| i.alive && !i.name.is_empty())
            .count();
        let env = envelope(self.git);
        let (tables, writer) = (&self.tables, self.writer);
        super::state::timed(profile, None, "export", files, || {
            let (tx, rx) = std::sync::mpsc::sync_channel::<(String, RecordBatch)>(8);
            std::thread::scope(|scope| {
                let producer = scope.spawn(move || {
                    code_graph_incremental::backend::tables::export_store_each(
                        store,
                        items,
                        tables,
                        &env,
                        &Scope::all(),
                        |table, batch| {
                            if batch.num_rows() > 0 {
                                tx.send((table.to_owned(), batch))
                                    .map_err(|_| anyhow::anyhow!("export receiver dropped"))?;
                            }
                            Ok::<_, anyhow::Error>(())
                        },
                    )
                });
                let mut write_err: Result<()> = Ok(());
                for (table, batch) in rx {
                    if write_err.is_ok() {
                        write_err = writer.insert_batch(&table, &batch);
                    }
                }
                let prod_res = producer
                    .join()
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("export producer panicked")));
                write_err?;
                prod_res
            })
        })?;
        Ok(family_outputs_from_items(items, report))
    }
}

pub(super) fn family_outputs(state: &Session, report: &SyncReport) -> Vec<FamilyOutput> {
    family_outputs_from_items(&state.items, report)
}

fn family_outputs_from_items(items: &[TreeMeta], report: &SyncReport) -> Vec<FamilyOutput> {
    let mut counts: BTreeMap<&'static str, (usize, usize)> = BTreeMap::new();
    for item in items.iter().filter(|i| i.alive && !i.name.is_empty()) {
        let group = Language::from_path(&item.name).map_or("other", Language::group);
        counts.entry(group).or_default().0 += 1;
    }
    for failure in report.failures.iter().filter(|f| f.cut) {
        let group = Language::from_path(&failure.name).map_or("other", Language::group);
        counts.entry(group).or_default().1 += 1;
    }
    counts
        .into_iter()
        .map(|(family, (files, skipped_files))| FamilyOutput {
            family: family.to_string(),
            files,
            skipped_files,
        })
        .collect()
}

pub(super) fn family_outputs_from_names(names: &[String]) -> Vec<FamilyOutput> {
    let mut counts: BTreeMap<&'static str, usize> = BTreeMap::new();
    for name in names {
        let group = Language::from_path(name).map_or("other", Language::group);
        *counts.entry(group).or_default() += 1;
    }
    counts
        .into_iter()
        .map(|(family, files)| FamilyOutput {
            family: family.to_string(),
            files,
            skipped_files: 0,
        })
        .collect()
}

fn int_column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Int64Array> {
    ArrowUtils::get_column_by_name(batch, name)
        .ok_or_else(|| anyhow::anyhow!("export batch has no Int64 column {name}"))
}

pub(super) struct Replacement {
    edge_table: String,
    pub(super) files: Vec<String>,
    rows: Vec<(String, RecordBatch)>,
    edges: Vec<RecordBatch>,
}

pub(super) fn replacement(
    git: &GitInfo,
    ontology: &ontology::Ontology,
    tables: &Tables,
    state: &Session,
    files: &FxHashSet<String>,
) -> Result<Replacement> {
    let envelope = envelope(git);
    let edge_table = ontology
        .local_edge_table_name()
        .ok_or_else(|| anyhow::anyhow!("local_db.edge_table.name must be configured"))?;
    let directories = ontology
        .get_node("Directory")
        .map(|node| node.destination_table.as_str());
    let mut rows = Vec::new();
    let mut edges = Vec::new();
    let only: FxHashSet<String> = state
        .alive_names()
        .filter(|label| files.contains(*label))
        .map(str::to_string)
        .collect();
    let scope = Scope {
        include_directories: false,
        owns_file: &|_| true,
        only: Some(&only),
    };
    for (table, batch) in
        code_graph_incremental::backend::tables::export(state, tables, &envelope, &scope)?
    {
        if table == edge_table {
            edges.push(batch);
            continue;
        }
        if Some(table.as_str()) == directories {
            continue;
        }
        rows.push((table, batch));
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

pub(super) fn apply_refresh(
    writer: &GraphWriter,
    ontology: &ontology::Ontology,
    refresh: &super::state::Refresh,
) -> Result<()> {
    if let Some(replacement) = &refresh.replacement {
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
