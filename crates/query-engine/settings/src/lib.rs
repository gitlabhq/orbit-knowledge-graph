use std::collections::HashMap;
use std::sync::OnceLock;

use serde::{Deserialize, Serialize};
use serde_json::Value;

fn escape_setting_str(s: &str) -> String {
    let escaped = s.replace('\\', "\\\\").replace('\'', "\\'");
    format!("'{escaped}'")
}

const QUERY_CACHE_UNCACHEABLE_HANDLING: [(&str, &str); 2] = [
    ("query_cache_nondeterministic_function_handling", "ignore"),
    ("query_cache_system_table_handling", "ignore"),
];

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct QueryConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_execution_time: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_memory_usage: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes_to_read: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows_to_read: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rows_in_set: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ast_elements: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_expanded_ast_elements: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_ast_depth: Option<u64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_query_cache: Option<bool>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_cache_ttl: Option<u32>,

    #[serde(skip)]
    pub compiler_derived: CompilerDerivedSettings,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CompilerDerivedSettings {
    pub enable_materialized_cte: bool,
    pub join_order_algorithm: Option<String>,
    pub final_scan: bool,
    pub use_index_for_in_with_subqueries_max_values: Option<u64>,
    pub null_in_is_unknown: bool,
}

impl CompilerDerivedSettings {
    pub fn to_clickhouse_settings(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        if self.enable_materialized_cte {
            out.push(("enable_materialized_cte".into(), "1".into()));
        }
        if let Some(ref algo) = self.join_order_algorithm {
            out.push((
                "query_plan_optimize_join_order_algorithm".into(),
                format!("'{algo}'"),
            ));
        }
        if self.final_scan {
            out.push(("optimize_move_to_prewhere_if_final".into(), "1".into()));
        }
        if let Some(max) = self.use_index_for_in_with_subqueries_max_values {
            out.push((
                "use_index_for_in_with_subqueries_max_values".into(),
                max.to_string(),
            ));
        }
        if self.null_in_is_unknown {
            out.push(("transform_null_in".into(), "0".into()));
        }
        out
    }
}

impl QueryConfig {
    pub fn merge(&self, overrides: &QueryConfig) -> QueryConfig {
        QueryConfig {
            max_execution_time: overrides.max_execution_time.or(self.max_execution_time),
            max_memory_usage: overrides.max_memory_usage.or(self.max_memory_usage),
            max_bytes_to_read: overrides.max_bytes_to_read.or(self.max_bytes_to_read),
            max_rows_to_read: overrides.max_rows_to_read.or(self.max_rows_to_read),
            max_rows_in_set: overrides.max_rows_in_set.or(self.max_rows_in_set),
            max_ast_elements: overrides.max_ast_elements.or(self.max_ast_elements),
            max_expanded_ast_elements: overrides
                .max_expanded_ast_elements
                .or(self.max_expanded_ast_elements),
            max_ast_depth: overrides.max_ast_depth.or(self.max_ast_depth),
            use_query_cache: overrides.use_query_cache.or(self.use_query_cache),
            query_cache_ttl: overrides.query_cache_ttl.or(self.query_cache_ttl),
            compiler_derived: self.compiler_derived.clone(),
        }
    }

    pub fn to_clickhouse_settings(&self) -> Result<Vec<(String, String)>, String> {
        let mut settings = self.render_settings(escape_setting_str)?;
        settings.extend(self.compiler_derived.to_clickhouse_settings());
        Ok(settings)
    }

    pub fn to_http_settings(&self) -> Result<Vec<(String, String)>, String> {
        self.render_settings(str::to_owned)
    }

    fn render_settings(
        &self,
        render_str: fn(&str) -> String,
    ) -> Result<Vec<(String, String)>, String> {
        let map = match serde_json::to_value(self) {
            Ok(Value::Object(m)) => m,
            _ => return Ok(Vec::new()),
        };
        let mut settings = map
            .into_iter()
            .filter(|(_, v)| !v.is_null())
            .map(|(k, v)| {
                let formatted = match &v {
                    Value::Bool(b) => if *b { "1" } else { "0" }.to_string(),
                    Value::Number(n) => {
                        n.as_u64()
                            .ok_or_else(|| format!("setting `{k}` has non-u64 value: {v}"))?;
                        n.to_string()
                    }
                    Value::String(s) => render_str(s),
                    _ => return Err(format!("setting `{k}` has unsupported type: {v}")),
                };
                Ok((k, formatted))
            })
            .collect::<Result<Vec<_>, String>>()?;
        if self.use_query_cache == Some(true) {
            settings.extend(
                QUERY_CACHE_UNCACHEABLE_HANDLING.map(|(k, v)| (k.to_string(), render_str(v))),
            );
        }
        Ok(settings)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuerySettings {
    pub default: QueryConfig,

    #[serde(default)]
    pub overrides: HashMap<String, QueryConfig>,
}

impl QuerySettings {
    pub fn resolve(&self, query_type: &str) -> QueryConfig {
        match self.overrides.get(query_type) {
            Some(override_cfg) => self.default.merge(override_cfg),
            None => self.default.clone(),
        }
    }

    pub fn validate_keys(&self, valid_types: &[&str]) -> Vec<String> {
        let mut invalid: Vec<String> = self
            .overrides
            .keys()
            .filter(|k| !valid_types.contains(&k.as_str()))
            .cloned()
            .collect();
        invalid.sort();
        invalid
    }
}

static QUERY_SETTINGS: OnceLock<QuerySettings> = OnceLock::new();

pub fn init(settings: QuerySettings) {
    QUERY_SETTINGS
        .set(settings)
        .expect("settings::init called twice");
}

pub fn for_query_type(query_type: &str) -> QueryConfig {
    match QUERY_SETTINGS.get() {
        Some(settings) => settings.resolve(query_type),
        None => QueryConfig::default(),
    }
}

pub fn default_config() -> QueryConfig {
    QUERY_SETTINGS
        .get()
        .map(|settings| settings.default.clone())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    // unit-test: query settings are server configuration that no query fixture can set
    fn merge_override_wins() {
        let base = QueryConfig {
            max_execution_time: Some(30),
            use_query_cache: Some(false),
            query_cache_ttl: Some(60),
            ..Default::default()
        };
        let over = QueryConfig {
            max_execution_time: Some(120),
            ..Default::default()
        };
        let merged = base.merge(&over);
        assert_eq!(merged.max_execution_time, Some(120));
        assert_eq!(merged.use_query_cache, Some(false));
        assert_eq!(merged.query_cache_ttl, Some(60));
    }

    #[test]
    // unit-test: query settings are server configuration that no query fixture can set
    fn to_clickhouse_settings_skips_none_and_formats_bools() -> Result<(), String> {
        let cfg = QueryConfig {
            max_execution_time: Some(30),
            use_query_cache: Some(true),
            ..Default::default()
        };
        let mut settings = cfg.to_clickhouse_settings()?;
        settings.sort_by(|a, b| a.0.cmp(&b.0));
        assert_eq!(
            settings,
            vec![
                ("max_execution_time".into(), "30".into()),
                (
                    "query_cache_nondeterministic_function_handling".into(),
                    "'ignore'".into()
                ),
                (
                    "query_cache_system_table_handling".into(),
                    "'ignore'".into()
                ),
                ("use_query_cache".into(), "1".into()),
            ]
        );
        Ok(())
    }

    #[test]
    // unit-test: query settings are server configuration that no query fixture can set
    fn compiler_derived_renders_only_set_settings() {
        assert!(
            CompilerDerivedSettings::default()
                .to_clickhouse_settings()
                .is_empty()
        );

        let derived = CompilerDerivedSettings {
            final_scan: true,
            use_index_for_in_with_subqueries_max_values: Some(100_000),
            ..Default::default()
        };
        assert_eq!(
            derived.to_clickhouse_settings(),
            vec![
                (
                    "optimize_move_to_prewhere_if_final".to_string(),
                    "1".to_string()
                ),
                (
                    "use_index_for_in_with_subqueries_max_values".to_string(),
                    "100000".to_string()
                ),
            ]
        );
    }

    #[test]
    // unit-test: query settings are server configuration that no query fixture can set
    fn escape_setting_str_quotes_and_backslashes() {
        assert_eq!(escape_setting_str("hello"), "'hello'");
        assert_eq!(escape_setting_str("it's a test"), "'it\\'s a test'");
        assert_eq!(escape_setting_str("back\\slash"), "'back\\\\slash'");
    }

    #[test]
    // unit-test: query settings are server configuration that no query fixture can set
    fn resolve_merges_type_override_and_falls_back_to_default() {
        let mut overrides = HashMap::new();
        overrides.insert(
            "aggregation".to_string(),
            QueryConfig {
                max_execution_time: Some(120),
                ..Default::default()
            },
        );
        let settings = QuerySettings {
            default: QueryConfig {
                max_execution_time: Some(30),
                use_query_cache: Some(false),
                query_cache_ttl: Some(60),
                ..Default::default()
            },
            overrides,
        };

        let agg = settings.resolve("aggregation");
        assert_eq!(agg.max_execution_time, Some(120));
        assert_eq!(agg.use_query_cache, Some(false));

        let search = settings.resolve("traversal");
        assert_eq!(search, settings.default);
    }

    #[test]
    // unit-test: query settings are server configuration that no query fixture can set
    fn yaml_round_trip() {
        let yaml = r#"
default:
  max_execution_time: 30
  use_query_cache: false
  query_cache_ttl: 60
overrides:
  aggregation:
    max_execution_time: 120
"#;
        let settings: QuerySettings = orbit_utils::yaml::from_str(yaml).unwrap();
        assert_eq!(settings.default.max_execution_time, Some(30));
        assert_eq!(settings.overrides.len(), 1);
        assert_eq!(
            settings.resolve("aggregation").max_execution_time,
            Some(120)
        );
        assert_eq!(settings.resolve("aggregation").query_cache_ttl, Some(60));
    }

    #[test]
    // unit-test: query settings are server configuration that no query fixture can set
    fn a_query_type_outside_overrides_fails_to_load() {
        let yaml = "default: {}\npath_finding:\n  max_memory_usage: 4294967296\n";

        let error = orbit_utils::yaml::from_str::<QuerySettings>(yaml).unwrap_err();

        assert!(error.to_string().contains("path_finding"), "{error}");
    }

    #[test]
    // unit-test: query settings are server configuration that no query fixture can set
    fn validate_keys_rejects_unknown_types() {
        let valid = &["traversal", "aggregation"];
        let mut overrides = HashMap::new();
        overrides.insert("aggregation".to_string(), QueryConfig::default());
        overrides.insert("bogus_type".to_string(), QueryConfig::default());
        let settings = QuerySettings {
            default: QueryConfig::default(),
            overrides,
        };
        let invalid = settings.validate_keys(valid);
        assert_eq!(invalid, vec!["bogus_type"]);
    }
}
