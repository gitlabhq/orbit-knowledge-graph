use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::loading::ONTOLOGY_SCHEMA_FILE;

pub const FINGERPRINT_FILE: &str = "schema-migrations.fingerprint.yaml";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Fingerprints {
    pub sources: BTreeMap<String, String>,
    pub ddl: BTreeMap<String, String>,
    #[serde(default)]
    pub edge_rows: String,
    #[serde(default)]
    pub auxiliary_schema: BTreeMap<String, String>,
}

impl Fingerprints {
    pub fn parse(content: &str) -> Result<Self, String> {
        orbit_utils::yaml::from_str(content)
            .map_err(|e| format!("parsing fingerprint snapshot: {e}"))
    }

    #[must_use]
    pub fn render(&self) -> String {
        orbit_utils::yaml::to_string(self).expect("fingerprints serialize")
    }

    #[must_use]
    pub fn get_versioned_diff_keys_between(
        &self,
        base: &Fingerprints,
    ) -> (BTreeSet<String>, BTreeSet<String>) {
        (
            get_diff_keys_between(&self.sources, &base.sources),
            get_diff_keys_between(&self.ddl, &base.ddl),
        )
    }

    #[must_use]
    pub fn get_auxiliary_schema_diff_keys_between(&self, base: &Fingerprints) -> BTreeSet<String> {
        get_diff_keys_between(&self.auxiliary_schema, &base.auxiliary_schema)
    }

    #[must_use]
    pub fn has_same_versioned_fingerprints_as(&self, base: &Fingerprints) -> bool {
        self.sources == base.sources && self.ddl == base.ddl
    }
}

#[must_use]
pub fn source_fingerprints(sources: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    sources
        .iter()
        .filter(|(path, _)| !path.starts_with("sql/"))
        .map(|(path, content)| (path.clone(), hash_source(path, content)))
        .collect()
}

pub fn hash_edge_row_sources(sources: &BTreeMap<String, String>) -> String {
    let hashes: String = sources
        .iter()
        .filter(|(path, _)| !path.starts_with("sql/"))
        .map(|(path, content)| {
            let hash = if path.starts_with("nodes/") {
                hash_node_without_storage(content)
            } else {
                hash_source(path, content)
            };
            format!("{path}={hash}\n")
        })
        .collect();
    sha256_hex(&hashes)
}

#[must_use]
pub fn embedded_sources() -> BTreeMap<String, String> {
    crate::loading::embedded_files().into_iter().collect()
}

fn hash_source(path: &str, content: &str) -> String {
    if path == ONTOLOGY_SCHEMA_FILE {
        stable_versioned_schema_hash(content)
    } else if path.ends_with(".yaml") || path.ends_with(".yml") {
        stable_yaml_hash(content)
    } else {
        sha256_hex(content)
    }
}

fn hash_node_without_storage(content: &str) -> String {
    let Ok(mut value) = orbit_utils::yaml::from_str::<serde_json::Value>(content) else {
        return sha256_hex(content);
    };
    if let serde_json::Value::Object(node) = &mut value {
        node.remove("storage");
    }
    remove_runtime_extract_fields(&mut value);
    sort_json_keys(&mut value);
    sha256_hex(&value.to_string())
}

#[must_use]
fn stable_yaml_hash(content: &str) -> String {
    match orbit_utils::yaml::from_str::<serde_json::Value>(content) {
        Ok(mut value) => {
            remove_runtime_extract_fields(&mut value);
            sort_json_keys(&mut value);
            match serde_json::to_string(&value) {
                Ok(rendered) => sha256_hex(&rendered),
                Err(_) => sha256_hex(content),
            }
        }
        Err(_) => sha256_hex(content),
    }
}

fn stable_versioned_schema_hash(content: &str) -> String {
    let Ok(mut value) = orbit_utils::yaml::from_str::<serde_json::Value>(content) else {
        return sha256_hex(content);
    };
    remove_auxiliary_schema_settings(&mut value);
    sort_json_keys(&mut value);
    serde_json::to_string(&value)
        .map(|rendered| sha256_hex(&rendered))
        .unwrap_or_else(|_| sha256_hex(content))
}

#[must_use]
pub fn sha256_hex(input: &str) -> String {
    use std::fmt::Write as _;

    let mut hasher = Sha256::new();
    hasher.update(input.as_bytes());
    let digest = hasher.finalize();
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn sort_json_keys(value: &mut serde_json::Value) {
    match value {
        serde_json::Value::Object(map) => {
            let mut entries: Vec<(String, serde_json::Value)> =
                std::mem::take(map).into_iter().collect();
            for (_, v) in &mut entries {
                sort_json_keys(v);
            }
            entries.sort_by(|(a, _), (b, _)| a.cmp(b));
            for (k, v) in entries {
                map.insert(k, v);
            }
        }
        serde_json::Value::Array(seq) => {
            for v in seq {
                sort_json_keys(v);
            }
        }
        _ => {}
    }
}

fn get_diff_keys_between(
    current: &BTreeMap<String, String>,
    base: &BTreeMap<String, String>,
) -> BTreeSet<String> {
    let mut changed = BTreeSet::new();
    for (key, hash) in current {
        if base.get(key) != Some(hash) {
            changed.insert(key.clone());
        }
    }
    for key in base.keys() {
        if !current.contains_key(key) {
            changed.insert(key.clone());
        }
    }
    changed
}

fn remove_runtime_extract_fields(value: &mut serde_json::Value) {
    let serde_json::Value::Object(root) = value else {
        return;
    };
    let Some(serde_json::Value::Array(pipelines)) = root.get_mut("pipelines") else {
        return;
    };
    for pipeline in pipelines {
        let serde_json::Value::Object(pipeline) = pipeline else {
            continue;
        };
        let Some(serde_json::Value::Object(extract)) = pipeline.get_mut("extract") else {
            continue;
        };
        extract.remove("partition_count");
        extract.remove("key_only_deletes");
    }
}

fn remove_auxiliary_schema_settings(value: &mut serde_json::Value) {
    let serde_json::Value::Object(schema) = value else {
        return;
    };
    let Some(serde_json::Value::Object(settings)) = schema.get_mut("settings") else {
        return;
    };
    let keys: Vec<String> = settings.keys().cloned().collect();
    for key in &keys {
        retain_versioned_entries(settings, key);
    }
    settings.remove("refreshable_materialized_views");
}

fn retain_versioned_entries(settings: &mut serde_json::Map<String, serde_json::Value>, key: &str) {
    let Some(serde_json::Value::Array(entries)) = settings.get_mut(key) else {
        return;
    };
    let had_entries = !entries.is_empty();
    entries.retain(|entry| {
        entry
            .as_object()
            .and_then(|mapping| mapping.get("versioned"))
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(true)
    });
    if had_entries && entries.is_empty() {
        settings.remove(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn set(names: &[&str]) -> BTreeSet<String> {
        names.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn stable_hash_ignores_comments_and_key_order() {
        let a = "b: 2\na: 1\n";
        let b = "# a leading comment\na: 1\nb: 2 # trailing\n";
        assert_eq!(stable_yaml_hash(a), stable_yaml_hash(b));
    }

    #[test]
    fn stable_hash_ignores_extract_partition_count() {
        let without =
            "pipelines:\n  - name: Job\n    extract:\n      tables: [t]\n      order_by: [id]\n";
        let with = "pipelines:\n  - name: Job\n    extract:\n      tables: [t]\n      order_by: [id]\n      partition_count: 5\n";
        assert_eq!(stable_yaml_hash(without), stable_yaml_hash(with));
    }

    #[test]
    fn stable_hash_differs_on_value_change() {
        assert_ne!(stable_yaml_hash("a: 1\n"), stable_yaml_hash("a: 2\n"));
    }

    #[test]
    fn stable_hash_recurses_into_nested_maps() {
        let a = "outer:\n  y: 2\n  x: 1\n";
        let b = "outer:\n  x: 1\n  y: 2\n";
        assert_eq!(stable_yaml_hash(a), stable_yaml_hash(b));
    }

    #[test]
    fn versioned_schema_hash_ignores_ddl_owned_settings() {
        let first = "settings:\n  table_prefix: gl_\n";
        let second = "settings:\n  table_prefix: gl_\n  auxiliary_tables:\n    - name: first\n      versioned: false\n  refreshable_materialized_views:\n    - name: second\n      versioned: true\n      append_to: first\n      refresh: EVERY 1 DAY\n      select_file: sql/second.sql.j2\n";
        assert_eq!(
            stable_versioned_schema_hash(first),
            stable_versioned_schema_hash(second)
        );
    }

    #[test]
    fn versioned_schema_hash_keeps_versioned_ddl_declarations() {
        let first = "settings:\n  auxiliary_tables:\n    - name: first\n";
        let second = "settings:\n  auxiliary_tables:\n    - name: second\n";
        assert_ne!(
            stable_versioned_schema_hash(first),
            stable_versioned_schema_hash(second)
        );
    }

    #[test]
    fn versioned_schema_hash_keeps_insert_trigger_views() {
        let first = "settings:\n  materialized_views:\n    - name: first\n      select_query: SELECT 1\n      engine: MergeTree\n";
        let second = "settings:\n  materialized_views:\n    - name: second\n      select_query: SELECT 1\n      engine: MergeTree\n";

        assert_ne!(
            stable_versioned_schema_hash(first),
            stable_versioned_schema_hash(second)
        );
    }

    #[test]
    fn versioned_schema_hash_ignores_unversioned_views() {
        let empty = "settings:\n  internal_column_prefix: _\n";
        let with_unversioned = "settings:\n  internal_column_prefix: _\n  materialized_views:\n    - name: sink\n      versioned: false\n      to_table: retention\n      select_query: SELECT 1 FROM system.query_log\n";

        assert_eq!(
            stable_versioned_schema_hash(empty),
            stable_versioned_schema_hash(with_unversioned)
        );
    }

    #[test]
    fn versioned_schema_hash_keeps_other_settings() {
        let first = "settings:\n  table_prefix: gl_\n";
        let second = "settings:\n  table_prefix: graph_\n";
        assert_ne!(
            stable_versioned_schema_hash(first),
            stable_versioned_schema_hash(second)
        );
    }

    #[test]
    fn diff_reports_changed_added_and_removed() {
        let base = Fingerprints {
            sources: BTreeMap::from([("a".into(), "1".into()), ("b".into(), "2".into())]),
            ddl: BTreeMap::from([("t".into(), "9".into())]),
            edge_rows: String::new(),
            auxiliary_schema: BTreeMap::new(),
        };
        let current = Fingerprints {
            sources: BTreeMap::from([
                ("a".into(), "1".into()),
                ("b".into(), "changed".into()),
                ("c".into(), "3".into()),
            ]),
            ddl: BTreeMap::new(),
            edge_rows: String::new(),
            auxiliary_schema: BTreeMap::new(),
        };
        let (sources, ddl) = current.get_versioned_diff_keys_between(&base);
        assert_eq!(sources, set(&["b", "c"]));
        assert_eq!(ddl, set(&["t"]));
    }
}
