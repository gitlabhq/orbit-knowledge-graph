use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use orbit_arrow::ColumnValue;
use pipeline::PipelineError;

use compiler::{QueryError, VirtualColumnRequest};

pub type PropertyRow = HashMap<String, ColumnValue>;

pub type PropertyMap = HashMap<(String, i64), PropertyRow>;

pub type EntityVirtualColumns<'a> = (&'a str, &'a [VirtualColumnRequest]);

const DEFAULT_MAX_BATCH_SIZE: usize = 100;
const PAGINATION_LOOKAHEAD_ROWS: usize = 1;

#[derive(Debug, Clone, Default)]
pub struct ResolverContext {
    pub security_context: Option<compiler::SecurityContext>,
}

#[async_trait]
pub trait ColumnResolver: Send + Sync {
    async fn resolve_batch(
        &self,
        lookup: &str,
        rows: &[&PropertyRow],
        ctx: &ResolverContext,
    ) -> Result<Vec<Option<ColumnValue>>, PipelineError>;
}

#[derive(Clone)]
pub struct ColumnResolverRegistry {
    services: HashMap<String, Arc<dyn ColumnResolver>>,
    max_batch_size: usize,
}

impl Default for ColumnResolverRegistry {
    fn default() -> Self {
        Self {
            services: HashMap::new(),
            max_batch_size: DEFAULT_MAX_BATCH_SIZE,
        }
    }
}

impl ColumnResolverRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_max_batch_size(mut self, max_batch_size: usize) -> Self {
        self.max_batch_size = max_batch_size;
        self
    }

    pub fn max_batch_size(&self) -> usize {
        self.max_batch_size
    }

    pub fn register(&mut self, name: impl Into<String>, service: Arc<dyn ColumnResolver>) {
        self.services.insert(name.into(), service);
    }

    pub fn get(&self, name: &str) -> Option<&Arc<dyn ColumnResolver>> {
        self.services.get(name)
    }
}

pub async fn resolve_virtual_columns(
    registry: &ColumnResolverRegistry,
    resolver_ctx: &ResolverContext,
    entity_virtual_columns: &[EntityVirtualColumns<'_>],
    property_map: &mut PropertyMap,
    requested_rows: usize,
) -> Result<(), PipelineError> {
    let has_work = entity_virtual_columns.iter().any(|(_, vc)| !vc.is_empty());
    if !has_work {
        return Ok(());
    }

    let max_batch = registry.max_batch_size();

    for &(entity_type, virtual_columns) in entity_virtual_columns {
        let valid_keys: Vec<(String, i64)> = property_map
            .keys()
            .filter(|(etype, _)| etype == entity_type)
            .cloned()
            .collect();

        if valid_keys.is_empty() {
            continue;
        }

        if valid_keys.len() > max_batch && requested_rows > max_batch {
            return Err(QueryError::LimitExceeded(format!(
                "virtual columns are resolved for at most {max_batch} rows per entity type; \
                 set limit to {max_batch} or less"
            ))
            .into());
        }

        if valid_keys.len() > max_batch + PAGINATION_LOOKAHEAD_ROWS {
            return Err(PipelineError::ContentResolution(format!(
                "column resolver batch size {} exceeds limit {}",
                valid_keys.len(),
                max_batch + PAGINATION_LOOKAHEAD_ROWS,
            )));
        }

        let service_lookups: Vec<_> = virtual_columns
            .iter()
            .map(|vcr| {
                let service = registry.get(&vcr.service).ok_or_else(|| {
                    PipelineError::ContentResolution(format!(
                        "no virtual service registered for '{}'",
                        vcr.service,
                    ))
                })?;
                Ok((vcr, Arc::clone(service)))
            })
            .collect::<Result<Vec<_>, PipelineError>>()?;

        for chunk in valid_keys.chunks(max_batch) {
            resolve_chunk(&service_lookups, chunk, resolver_ctx, property_map).await?;
        }
    }

    Ok(())
}

async fn resolve_chunk(
    service_lookups: &[(&VirtualColumnRequest, Arc<dyn ColumnResolver>)],
    keys: &[(String, i64)],
    resolver_ctx: &ResolverContext,
    property_map: &mut PropertyMap,
) -> Result<(), PipelineError> {
    let prop_refs: Vec<&PropertyRow> = keys
        .iter()
        .map(|k| property_map.get(k).expect("key validated above"))
        .collect();

    let futures = service_lookups.iter().map(|(vcr, service)| {
        let prop_refs = &prop_refs;
        async move {
            let results = service
                .resolve_batch(&vcr.lookup, prop_refs, resolver_ctx)
                .await?;
            if results.len() != prop_refs.len() {
                return Err(PipelineError::ContentResolution(format!(
                    "service '{}' returned {} results for {} rows",
                    vcr.service,
                    results.len(),
                    prop_refs.len(),
                )));
            }
            Ok(results)
        }
    });
    let all_results = futures::future::try_join_all(futures).await?;

    for ((vcr, _), results) in service_lookups.iter().zip(all_results) {
        for (i, value) in results.into_iter().enumerate() {
            if let Some(value) = value
                && let Some(props) = property_map.get_mut(&keys[i])
            {
                props.insert(vcr.column_name.clone(), value);
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_lookup() {
        let reg = ColumnResolverRegistry::new();
        assert!(reg.get("gitaly").is_none());
    }

    #[test]
    fn registry_default_batch_size() {
        let reg = ColumnResolverRegistry::new();
        assert_eq!(reg.max_batch_size(), DEFAULT_MAX_BATCH_SIZE);
    }

    #[test]
    fn registry_custom_batch_size() {
        let reg = ColumnResolverRegistry::new().with_max_batch_size(50);
        assert_eq!(reg.max_batch_size(), 50);
    }

    struct CountingResolver {
        largest_batch: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl ColumnResolver for CountingResolver {
        async fn resolve_batch(
            &self,
            _lookup: &str,
            rows: &[&PropertyRow],
            _ctx: &ResolverContext,
        ) -> Result<Vec<Option<ColumnValue>>, PipelineError> {
            self.largest_batch
                .fetch_max(rows.len(), std::sync::atomic::Ordering::SeqCst);
            Ok(vec![Some(ColumnValue::Int64(1)); rows.len()])
        }
    }

    fn rows(count: i64) -> PropertyMap {
        (0..count)
            .map(|id| (("Pipeline".to_string(), id), PropertyRow::new()))
            .collect()
    }

    fn request() -> VirtualColumnRequest {
        VirtualColumnRequest {
            column_name: "virtual".to_string(),
            service: "counting".to_string(),
            lookup: "lookup".to_string(),
        }
    }

    async fn resolve(
        resolver: Arc<CountingResolver>,
        map: &mut PropertyMap,
        requested_rows: usize,
    ) -> Result<(), PipelineError> {
        let mut registry = ColumnResolverRegistry::new();
        registry.register("counting", resolver);
        let requests = [request()];
        resolve_virtual_columns(
            &registry,
            &ResolverContext::default(),
            &[("Pipeline", &requests)],
            map,
            requested_rows,
        )
        .await
    }

    fn counting() -> Arc<CountingResolver> {
        Arc::new(CountingResolver {
            largest_batch: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    #[tokio::test]
    async fn a_full_page_resolves_including_the_lookahead_row() {
        let resolver = counting();
        let mut map = rows(DEFAULT_MAX_BATCH_SIZE as i64 + 1);

        resolve(Arc::clone(&resolver), &mut map, DEFAULT_MAX_BATCH_SIZE)
            .await
            .expect("a limit equal to the cap must resolve");

        assert!(map.values().all(|row| row.contains_key("virtual")));
        assert!(
            resolver
                .largest_batch
                .load(std::sync::atomic::Ordering::SeqCst)
                <= DEFAULT_MAX_BATCH_SIZE,
            "no single resolver call may exceed the cap"
        );
    }

    #[tokio::test]
    async fn a_limit_above_the_cap_is_a_client_error() {
        let mut map = rows(DEFAULT_MAX_BATCH_SIZE as i64 + 2);

        let error = resolve(counting(), &mut map, DEFAULT_MAX_BATCH_SIZE + 1)
            .await
            .expect_err("a limit above the cap must be rejected");

        assert!(
            matches!(
                error,
                PipelineError::Compile {
                    client_safe: true,
                    ..
                }
            ),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn more_rows_than_the_limit_and_lookahead_is_an_internal_error() {
        let mut map = rows(DEFAULT_MAX_BATCH_SIZE as i64 + 2);

        let error = resolve(counting(), &mut map, DEFAULT_MAX_BATCH_SIZE)
            .await
            .expect_err("the pipeline never hands over more than limit plus one");

        assert!(
            matches!(error, PipelineError::ContentResolution(_)),
            "{error:?}"
        );
    }
}
