use std::collections::HashMap;

use chrono::{DateTime, TimeDelta, Utc};
use clickhouse_client::{ArrowClickHouseClient, FromArrowColumn};
use indexer::checkpoint::{Checkpoint, NAMESPACE_KEY_PREFIX};
use ontology::pipelines::PipelineDescriptor;
use orbit_migrations::execute::CHECKPOINT_TABLE;
use orbit_migrations::version::prefixed_table_name;
use orbit_utils::traversal_path::TraversalPath;
use query_engine::compiler::SecurityContext;
use query_engine::compiler::passes::internal_visibility;
use tonic::Status;

use super::phase::Phase;
use crate::active_schema::SchemaSnapshot;
use crate::status_query::{
    fetch_status_query_batches, map_column_extraction_error, uncached_query_config,
};

const MAX_SDLC_ATTEMPTS: i64 = 5;
const STALE_AFTER: TimeDelta = TimeDelta::hours(2);

// Not `FINAL`: until a merge, a completed row still counts after an overlapping run's late page write.
const PLAN_CHECKPOINTS_SQL: &str = "\
SELECT root, plan, \
       maxIf(indexed_at, NOT _deleted AND _version >= tombstoned_at) AS last_completed_at, \
       argMax(attempts, _version) AS attempts, \
       argMax(watermark, _version) AS watermark, \
       max(_version) AS written_at \
  FROM (SELECT *, \
               toInt64OrZero(splitByChar('.', key)[2]) AS root, \
               splitByChar('.', key)[3] AS plan, \
               maxIf(_version, _deleted) OVER (PARTITION BY key) AS tombstoned_at \
          FROM {table:Identifier} \
         WHERE startsWith(key, {namespace_prefix:String}) \
           AND length(splitByChar('.', key)) = 3 \
           AND root IN {roots:Array(Int64)}) \
 GROUP BY key, root, plan \
HAVING argMax(_deleted, _version) = false";

struct PlanCheckpoint {
    indexed_at: Option<DateTime<Utc>>,
    attempts: i64,
    watermark: DateTime<Utc>,
    written_at: DateTime<Utc>,
}

#[derive(Default)]
pub struct PlanCheckpoints {
    by_plan: HashMap<String, PlanCheckpoint>,
}

impl PlanCheckpoints {
    pub fn is_source_unavailable(&self, plan: &str) -> bool {
        self.by_plan.get(plan).is_some_and(|checkpoint| {
            checkpoint.indexed_at.is_some_and(|indexed_at| {
                Checkpoint::completed(checkpoint.watermark, indexed_at).is_source_unavailable()
            })
        })
    }

    pub fn get_plan_phase(&self, plan: &str, now: DateTime<Utc>) -> Phase {
        let Some(checkpoint) = self.by_plan.get(plan) else {
            return Phase::NotStarted;
        };

        if checkpoint.indexed_at.is_some() {
            Phase::Ready
        } else if checkpoint.attempts >= MAX_SDLC_ATTEMPTS
            || now - checkpoint.written_at > STALE_AFTER
        {
            Phase::Error
        } else {
            Phase::Syncing
        }
    }

    pub fn get_last_completed_at(&self, plans: &[&PipelineDescriptor]) -> Option<DateTime<Utc>> {
        let indexed_at: Option<Vec<DateTime<Utc>>> = plans
            .iter()
            .map(|plan| self.by_plan.get(&plan.name)?.indexed_at)
            .collect();

        indexed_at?.into_iter().min()
    }
}

fn partition_member_roots(
    security_context: &SecurityContext,
    roots: &[i64],
) -> (Vec<i64>, Vec<i64>) {
    if !internal_visibility::is_active(security_context) {
        return (roots.to_vec(), Vec::new());
    }
    roots.iter().copied().partition(|root| {
        let root_prefix = format!("{}/{root}/", security_context.org_id);
        let root_path = TraversalPath::new_unchecked(root_prefix.clone());
        security_context.traversal_paths.iter().any(|tp| {
            tp.path.as_str().starts_with(&root_prefix) || root_path.is_within_scope(&[&tp.path])
        })
    })
}

pub async fn read_plan_checkpoints(
    client: &ArrowClickHouseClient,
    schema: &SchemaSnapshot,
    security_context: &SecurityContext,
    roots: &[i64],
) -> Result<HashMap<i64, PlanCheckpoints>, Status> {
    if roots.is_empty() {
        return Ok(HashMap::new());
    }

    let table = prefixed_table_name(CHECKPOINT_TABLE, schema.migration_version);
    let config = uncached_query_config();

    let (member_roots, non_member_roots) = partition_member_roots(security_context, roots);

    let (sql, filter_non_member) = if non_member_roots.is_empty() {
        (PLAN_CHECKPOINTS_SQL.to_string(), false)
    } else {
        let group_table = prefixed_table_name("gl_group", schema.migration_version);
        let root_path_expr = format!(
            "concat('{}/', toString(root), '/')",
            security_context.org_id
        );
        let internal_pred = internal_visibility::sql_predicate_for_table(
            security_context,
            &group_table,
            &root_path_expr,
            None,
        )
        .ok_or_else(|| {
            Status::internal("internal visibility predicate unavailable for group table")
        })?;
        let root_filter = format!(
            "AND (root IN {{member_roots:Array(Int64)}} OR (root IN {{non_member_roots:Array(Int64)}} AND {internal_pred}))"
        );
        (
            PLAN_CHECKPOINTS_SQL.replace("AND root IN {roots:Array(Int64)}", &root_filter),
            true,
        )
    };

    let batches = fetch_status_query_batches(client, &sql, "plan checkpoints", &config, |query| {
        let query = query
            .param("table", &table)
            .param("namespace_prefix", NAMESPACE_KEY_PREFIX);
        if filter_non_member {
            query
                .param("member_roots", &member_roots)
                .param("non_member_roots", &non_member_roots)
        } else {
            query.param("roots", roots)
        }
    })
    .await?;

    let mut checkpoints: HashMap<i64, PlanCheckpoints> = roots
        .iter()
        .map(|root| (*root, PlanCheckpoints::default()))
        .collect();

    let roots = i64::extract_column(&batches, 0).map_err(map_column_extraction_error)?;
    let plans = String::extract_column(&batches, 1).map_err(map_column_extraction_error)?;
    let indexed_at = Option::<DateTime<Utc>>::extract_column(&batches, 2)
        .map_err(map_column_extraction_error)?;
    let attempts = i64::extract_column(&batches, 3).map_err(map_column_extraction_error)?;
    let watermarks =
        DateTime::<Utc>::extract_column(&batches, 4).map_err(map_column_extraction_error)?;
    let written_at =
        DateTime::<Utc>::extract_column(&batches, 5).map_err(map_column_extraction_error)?;

    for (((((root, plan), indexed_at), attempts), watermark), written_at) in roots
        .into_iter()
        .zip(plans)
        .zip(indexed_at)
        .zip(attempts)
        .zip(watermarks)
        .zip(written_at)
    {
        let checkpoint = PlanCheckpoint {
            indexed_at,
            attempts,
            watermark,
            written_at,
        };
        checkpoints
            .entry(root)
            .or_default()
            .by_plan
            .insert(plan, checkpoint);
    }
    Ok(checkpoints)
}

#[cfg(test)]
mod tests {
    use query_engine::compiler::{AuthorizedPath, Realm, SecurityContext};

    use super::*;

    fn sm_internal_ctx(paths: Vec<AuthorizedPath>) -> SecurityContext {
        SecurityContext::new_with_roles(1, paths)
            .unwrap()
            .with_realm(Some(Realm::SelfManaged))
            .with_internal_access(true)
    }

    #[test]
    fn subgroup_member_classifies_parent_root_as_member_root() {
        let ctx = sm_internal_ctx(vec![AuthorizedPath::new("1/200/201/", 30)]);
        let (member, non_member) = partition_member_roots(&ctx, &[100, 200, 2000]);
        assert_eq!(member, vec![200]);
        assert_eq!(non_member, vec![100, 2000]);
    }

    #[test]
    fn org_level_member_classifies_all_roots_as_member_roots() {
        let ctx = sm_internal_ctx(vec![AuthorizedPath::new("1/", 20)]);
        let (member, non_member) = partition_member_roots(&ctx, &[100, 200]);
        assert_eq!(member, vec![100, 200]);
        assert!(non_member.is_empty());
    }

    #[test]
    fn zero_membership_routes_all_roots_to_non_member() {
        let ctx = sm_internal_ctx(vec![]);
        let (member, non_member) = partition_member_roots(&ctx, &[100, 200]);
        assert!(member.is_empty());
        assert_eq!(non_member, vec![100, 200]);
    }
}
