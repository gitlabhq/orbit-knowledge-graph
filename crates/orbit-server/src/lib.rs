pub mod active_schema;
pub mod analytics;
pub mod auth;
mod billing_adapter;
#[cfg(test)]
mod build_validations;
pub mod cli;
pub mod clickhouse_setup;
pub mod cluster_health;
pub mod config_check;
pub mod content;
pub mod expanded_logs;
pub mod fips;
pub mod graph_status;
pub mod grpc;
pub mod health_check;
pub mod health_client;
pub mod indexing_status;
pub mod item_counts;
pub mod pipeline;
pub mod probes;
pub mod proto;
pub mod redaction;
pub mod shutdown;
pub mod skills;
mod status_query;
pub mod tls;
pub mod tools;
pub mod user_agent;

#[cfg(test)]
pub(crate) fn test_query_settings() -> std::sync::Arc<settings::QuerySettings> {
    std::sync::Arc::new(orbit_server_config::AppConfig::embedded_defaults().query)
}
