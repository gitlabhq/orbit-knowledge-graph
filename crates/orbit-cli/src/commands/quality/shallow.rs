use std::collections::{BTreeMap, BTreeSet, HashMap};

use anyhow::Result;
use duckdb_client::string_column;

use super::gate::Renames;
use super::graph::{CALLS_CTE, DEFINITIONS_CTE, Graph, module_of, test_code};
use super::layers;

pub(super) const SURFACE_KINDS: &str =
    "'Function', 'Struct', 'Enum', 'Trait', 'Class', 'Interface', 'TypeAlias', 'Constant'";

pub(super) const LISTED_EXAMPLES: usize = 6;

#[derive(Debug, Clone)]
pub(super) struct Shallow {
    pub(super) caller: String,
    pub(super) module: String,
    pub(super) used: usize,
    pub(super) surface: usize,
    pub(super) examples: Vec<String>,
}

/// Pairs of modules where `caller` uses `max_used_share` or more of
/// `module`'s functions and types: the module hands out most of what it
/// has, instead of hiding it behind a few entry points. A module and its own
/// parent or child directory are left out, since they are one unit.
pub(super) fn shallow_modules(
    graph: &Graph,
    config: &layers::ShallowConfig,
    depth: Option<usize>,
    renames: Option<&Renames>,
) -> Result<Vec<Shallow>> {
    let sql = format!(
        "WITH {DEFINITIONS_CTE}, {CALLS_CTE}
SELECT s.file_path AS sf, t.file_path AS tf, t.fqn AS tname, t.name AS name
FROM c JOIN d s ON s.id = c.source_id JOIN d t ON t.id = c.target_id
WHERE t.definition_type IN ({SURFACE_KINDS}) AND NOT {} AND NOT {}
UNION ALL
SELECT '', d.file_path, d.fqn, d.name FROM d
WHERE d.definition_type IN ({SURFACE_KINDS}) AND NOT {}",
        test_code("s.file_path", "s.fqn"),
        test_code("t.file_path", "t.fqn"),
        test_code("d.file_path", "d.fqn")
    );
    let batches = graph.query(&sql)?;
    let sfs = string_column(&batches, "sf");
    let tfs = string_column(&batches, "tf");
    let tnames = string_column(&batches, "tname");
    let names = string_column(&batches, "name");
    let mut surface: HashMap<String, BTreeSet<String>> = HashMap::new();
    let mut used: BTreeMap<(String, String), BTreeMap<String, String>> = BTreeMap::new();
    for i in 0..tfs.len() {
        let tf = match renames {
            Some(renames) => renames.file(&tfs[i]),
            None => tfs[i].clone(),
        };
        let module = module_of(&tf, depth);
        if sfs[i].is_empty() {
            surface.entry(module).or_default().insert(tnames[i].clone());
            continue;
        }
        let sf = match renames {
            Some(renames) => renames.file(&sfs[i]),
            None => sfs[i].clone(),
        };
        let caller = module_of(&sf, depth);
        let nested =
            caller.starts_with(&format!("{module}/")) || module.starts_with(&format!("{caller}/"));
        if caller == module || nested {
            continue;
        }
        used.entry((caller, module))
            .or_default()
            .insert(tnames[i].clone(), names[i].clone());
    }
    let mut out: Vec<Shallow> = used
        .into_iter()
        .filter_map(|((caller, module), defs)| {
            let size = surface.get(&module).map_or(0, BTreeSet::len);
            let share = defs.len() as f64 / size.max(1) as f64;
            (size >= config.min_surface
                && share >= config.max_used_share
                && !config.ignores(&module)
                && !config.ignores(&caller))
            .then(|| Shallow {
                caller,
                module,
                used: defs.len(),
                surface: size,
                examples: defs.into_values().take(LISTED_EXAMPLES).collect(),
            })
        })
        .collect();
    out.sort_by(|a, b| {
        let share = |m: &Shallow| m.used as f64 / m.surface as f64;
        share(b)
            .total_cmp(&share(a))
            .then(b.used.cmp(&a.used))
            .then(a.module.cmp(&b.module))
    });
    Ok(out)
}
