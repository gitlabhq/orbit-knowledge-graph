use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use compiler::{CompiledQueryContext, ExecMetrics};
use labkit_events::BillingEvent;
use opentelemetry::KeyValue;
use orbit_observability::billing::events as spec;
use pipeline::{PipelineError, PipelineObserver};
use serde::Serialize;
use serde_json::json;

use crate::constants::{
    CATEGORY, EVENT_TYPE, REALM_SAAS, REALM_SM, UNIT_OF_MEASURE, feature_qualified_name,
    normalize_realm,
};
use crate::inputs::BillingInputs;
use crate::metrics::{
    METRICS, REASON_EVENT_BUILD_FAILED, REASON_LICENSE_CHECKSUM_MISSING, REASON_REALM_MISSING,
    REASON_REALM_UNRECOGNIZED, REASON_ROOT_NAMESPACE_MISSING,
};
use crate::tracker::BillingTracker;

fn record_dropped(reason: &'static str) {
    METRICS
        .dropped
        .add(1, &[KeyValue::new(spec::labels::REASON, reason)]);
}

fn correlation_id_string() -> String {
    labkit::correlation::current()
        .map(|id| id.as_str().to_string())
        .unwrap_or_default()
}

#[derive(Serialize)]
struct BillingMetadata<'a> {
    #[serde(flatten)]
    metrics: &'a ExecMetrics,
    query_type: &'a str,
    feature_qualified_name: String,
    source_type: &'a str,
    coding_agent: Option<&'a str>,
    is_gitlab_team_member: Option<bool>,
    orbit_quota_exempt: Option<bool>,
    orbit_version: &'static str,
}

pub struct BillingObserver {
    tracker: Option<Arc<dyn BillingTracker>>,
    inputs: BillingInputs,
    query_type: &'static str,
    metrics: ExecMetrics,
    errored: Cell<bool>,
}

impl BillingObserver {
    pub fn new(tracker: Option<Arc<dyn BillingTracker>>, inputs: BillingInputs) -> Self {
        Self {
            tracker,
            inputs,
            query_type: "unknown",
            metrics: ExecMetrics::default(),
            errored: Cell::new(false),
        }
    }

    fn build_metadata(&self) -> serde_json::Value {
        let is_saas = self.inputs.realm.as_deref().and_then(normalize_realm) == Some(REALM_SAAS);
        let metadata = BillingMetadata {
            metrics: &self.metrics,
            query_type: self.query_type,
            feature_qualified_name: feature_qualified_name(&self.inputs.source_type),
            source_type: &self.inputs.source_type,
            coding_agent: self.inputs.coding_agent.as_deref(),
            is_gitlab_team_member: self.inputs.is_gitlab_team_member,
            orbit_quota_exempt: self.inputs.orbit_quota_exempt.filter(|_| is_saas),
            orbit_version: orbit_utils::version::get(),
        };
        serde_json::to_value(&metadata).unwrap_or_else(|e| {
            orbit_log_fields::warn!(
                safe(ERROR_TYPE) = "serialize",
                expanded(ERROR_MESSAGE) = %e,
                "failed to serialize billing metadata"
            );
            json!({})
        })
    }

    fn build_event(&self) -> Option<BillingEvent> {
        let correlation_id = correlation_id_string();
        let Some(raw_realm) = self.inputs.realm.as_deref() else {
            orbit_log_fields::warn!(
                safe(GL_USER_ID) = self.inputs.user_id,
                safe(SOURCE_TYPE) = self.inputs.source_type.as_str(),
                safe(GL_GOVERNING_NAMESPACE_ID) = self.inputs.root_namespace_id,
                safe(DEPLOYMENT_TYPE) = self.inputs.deployment_type.as_deref(),
                safe(CORRELATION_ID) = correlation_id.as_str(),
                "billing event skipped: realm missing from JWT claims"
            );
            record_dropped(REASON_REALM_MISSING);
            return None;
        };
        let Some(realm) = normalize_realm(raw_realm) else {
            orbit_log_fields::warn!(
                safe(GL_USER_ID) = self.inputs.user_id,
                expanded(RAW_REALM) = raw_realm,
                safe(SOURCE_TYPE) = self.inputs.source_type.as_str(),
                safe(GL_GOVERNING_NAMESPACE_ID) = self.inputs.root_namespace_id,
                safe(DEPLOYMENT_TYPE) = self.inputs.deployment_type.as_deref(),
                safe(CORRELATION_ID) = correlation_id.as_str(),
                "billing event skipped: unrecognized realm value"
            );
            record_dropped(REASON_REALM_UNRECOGNIZED);
            return None;
        };
        if realm == REALM_SAAS && self.inputs.root_namespace_id.is_none() {
            orbit_log_fields::warn!(
                safe(GL_USER_ID) = self.inputs.user_id,
                safe(SOURCE_TYPE) = self.inputs.source_type.as_str(),
                safe(DEPLOYMENT_TYPE) = self.inputs.deployment_type.as_deref(),
                safe(CORRELATION_ID) = correlation_id.as_str(),
                "billing event skipped: root_namespace_id missing from SaaS JWT claims"
            );
            record_dropped(REASON_ROOT_NAMESPACE_MISSING);
            return None;
        }
        if realm == REALM_SM && !self.inputs.has_license_checksum {
            orbit_log_fields::debug!(
                safe(GL_USER_ID) = self.inputs.user_id,
                safe(SOURCE_TYPE) = self.inputs.source_type.as_str(),
                safe(GL_GOVERNING_NAMESPACE_ID) = self.inputs.root_namespace_id,
                safe(DEPLOYMENT_TYPE) = self.inputs.deployment_type.as_deref(),
                safe(CORRELATION_ID) = correlation_id.as_str(),
                "billing event skipped: license_checksum missing from SM JWT claims"
            );
            record_dropped(REASON_LICENSE_CHECKSUM_MISSING);
            return None;
        }

        let mut builder = BillingEvent::builder(CATEGORY, EVENT_TYPE, realm, UNIT_OF_MEASURE, 1.0);

        if let Some(org_id) = self.inputs.organization_id {
            builder = builder.organization_id(org_id);
        }

        builder = builder.subject(self.inputs.user_id.to_string());

        if let Some(ref id) = labkit::correlation::current() {
            builder = builder.correlation_id(id.as_str());
        }

        if let Some(ref id) = self.inputs.instance_id {
            builder = builder.instance_id(id.as_str());
        }
        if let Some(ref id) = self.inputs.unique_instance_id {
            builder = builder.unique_instance_id(id.as_str());
        }
        if let Some(ref v) = self.inputs.instance_version {
            builder = builder.instance_version(v.as_str());
        }
        if let Some(ref id) = self.inputs.global_user_id {
            builder = builder.global_user_id(id.as_str());
        }
        if let Some(ref h) = self.inputs.host_name {
            builder = builder.host_name(h.as_str());
        }
        if let Some(ns_id) = self.inputs.root_namespace_id {
            builder = builder.root_namespace_id(ns_id);
        }
        if realm == REALM_SAAS {
            if let Some(ref entity_type) = self.inputs.billing_entity_type {
                builder = builder.billing_entity_type(entity_type.as_str());
            }
            if let Some(entity_id) = self.inputs.billing_entity_id {
                builder = builder.billing_entity_id(entity_id);
            }
        }
        if let Some(ref dt) = self.inputs.deployment_type {
            builder = builder.deployment_type(dt.as_str());
        }

        builder = builder.metadata(self.build_metadata());

        match builder.build() {
            Ok(event) => Some(event),
            Err(e) => {
                orbit_log_fields::error!(
                    safe(ERROR_TYPE) = e.kind(),
                    expanded(ERROR_MESSAGE) = %e,
                    safe(GL_USER_ID) = self.inputs.user_id,
                    safe(REALM) = realm,
                    safe(SOURCE_TYPE) = self.inputs.source_type.as_str(),
                    safe(GL_GOVERNING_NAMESPACE_ID) = self.inputs.root_namespace_id,
                    safe(DEPLOYMENT_TYPE) = self.inputs.deployment_type.as_deref(),
                    safe(CORRELATION_ID) = correlation_id.as_str(),
                    "failed to build billing event"
                );
                record_dropped(REASON_EVENT_BUILD_FAILED);
                None
            }
        }
    }
}

impl PipelineObserver for BillingObserver {
    fn set_query_type(&mut self, query_type: &'static str) {
        self.query_type = query_type;
    }
    fn set_compiled(&mut self, ctx: &CompiledQueryContext) {
        self.metrics.input = Some(ctx.input.clone());
        self.metrics.hydration = Some(ctx.hydration.clone());
    }
    fn compiled(&mut self, elapsed: Duration) {
        self.metrics.compile_ms = Some(ExecMetrics::ms(elapsed));
    }
    fn executed(&mut self, elapsed: Duration, _: usize) {
        self.metrics.execute_ms = Some(ExecMetrics::ms(elapsed));
    }
    fn authorized(&mut self, _: Duration) {}
    fn hydrated(&mut self, _: Duration) {}
    fn query_executed(&mut self, _: &str, r: u64, b: u64, m: i64) {
        self.metrics.query_executed(r, b, m);
    }
    fn record_error(&self, _: &PipelineError) {
        self.errored.set(true);
    }

    fn finish(&self, _row_count: usize, _redacted_count: usize) {
        let correlation_id = correlation_id_string();
        if self.errored.get() {
            orbit_log_fields::info!(
                safe(GL_USER_ID) = self.inputs.user_id,
                safe(SOURCE_TYPE) = self.inputs.source_type.as_str(),
                safe(GL_GOVERNING_NAMESPACE_ID) = self.inputs.root_namespace_id,
                safe(DEPLOYMENT_TYPE) = self.inputs.deployment_type.as_deref(),
                safe(CORRELATION_ID) = correlation_id.as_str(),
                "billing event skipped: pipeline reported an error"
            );
            return;
        }
        if let Some(ref tracker) = self.tracker
            && let Some(event) = self.build_event()
        {
            let realm = self.inputs.realm.as_deref().and_then(normalize_realm);
            let _span = orbit_log_fields::info_span!(
                "billing.track",
                safe(QUERY_TYPE) = self.query_type,
                safe(GL_USER_ID) = self.inputs.user_id,
                safe(REALM) = realm,
                safe(SOURCE_TYPE) = self.inputs.source_type.as_str(),
                safe(GL_GOVERNING_NAMESPACE_ID) = self.inputs.root_namespace_id,
                safe(DEPLOYMENT_TYPE) = self.inputs.deployment_type.as_deref(),
                safe(CORRELATION_ID) = correlation_id.as_str(),
            )
            .entered();
            match tracker.track(event) {
                Ok(event_id) => {
                    orbit_log_fields::info!(
                        // ast-grep-ignore: log-safe-field-is-plain -- a UUID that Orbit generates
                        safe(EVENT_ID) = event_id.to_string(),
                        safe(GL_USER_ID) = self.inputs.user_id,
                        safe(REALM) = realm,
                        safe(SOURCE_TYPE) = self.inputs.source_type.as_str(),
                        safe(QUERY_TYPE) = self.query_type,
                        safe(GL_GOVERNING_NAMESPACE_ID) = self.inputs.root_namespace_id,
                        safe(DEPLOYMENT_TYPE) = self.inputs.deployment_type.as_deref(),
                        safe(CORRELATION_ID) = correlation_id.as_str(),
                        "billing event enqueued for delivery"
                    );
                    METRICS.emitted.add(1, &[]);
                }
                Err(e) => {
                    orbit_log_fields::error!(
                        safe(ERROR_TYPE) = e.kind(),
                        expanded(ERROR_MESSAGE) = %e,
                        safe(GL_USER_ID) = self.inputs.user_id,
                        safe(REALM) = realm,
                        safe(QUERY_TYPE) = self.query_type,
                        safe(SOURCE_TYPE) = self.inputs.source_type.as_str(),
                        safe(GL_GOVERNING_NAMESPACE_ID) = self.inputs.root_namespace_id,
                        safe(DEPLOYMENT_TYPE) = self.inputs.deployment_type.as_deref(),
                        safe(CORRELATION_ID) = correlation_id.as_str(),
                        "billing tracker rejected event at enqueue"
                    );
                    METRICS.rejected.add(1, &[]);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use pipeline::{PipelineError, PipelineObserver};

    use super::*;
    use crate::tracker::{FailingBillingTracker, InMemoryBillingTracker};

    fn test_inputs() -> BillingInputs {
        BillingInputs {
            user_id: 123,
            source_type: "mcp".into(),
            organization_id: Some(42),
            instance_id: Some("inst-abc".into()),
            unique_instance_id: Some("uid-abc".into()),
            instance_version: Some("18.0.0".into()),
            global_user_id: Some("guser-456".into()),
            host_name: Some("gitlab.com".into()),
            root_namespace_id: Some(9970),
            billing_entity_type: Some("top_level_group".into()),
            billing_entity_id: Some(42),
            deployment_type: Some(".com".into()),
            realm: Some("SaaS".into()),
            is_gitlab_team_member: Some(true),
            orbit_quota_exempt: Some(true),
            coding_agent: Some("claude-code".into()),
            has_license_checksum: false,
        }
    }

    #[test]
    fn billing_observer_emits_on_finish() {
        let tracker = Arc::new(InMemoryBillingTracker::default());
        let mut obs = BillingObserver::new(Some(tracker.clone()), test_inputs());
        obs.set_query_type("traversal");
        obs.finish(42, 3);

        assert_eq!(tracker.count(), 1);
    }

    #[test]
    fn metadata_carries_agent_and_source_dimensions() {
        let mut obs = BillingObserver::new(None, test_inputs());
        obs.set_query_type("traversal");

        let metadata = obs.build_metadata();

        assert_eq!(metadata["query_type"], "traversal");
        assert_eq!(metadata["source_type"], "mcp");
        assert_eq!(metadata["coding_agent"], "claude-code");
        assert_eq!(metadata["is_gitlab_team_member"], true);
        assert_eq!(metadata["orbit_quota_exempt"], true);
        assert_eq!(metadata["orbit_version"], orbit_utils::version::get());
    }

    #[test]
    fn metadata_agent_dimensions_null_when_absent() {
        let inputs = BillingInputs {
            coding_agent: None,
            is_gitlab_team_member: None,
            orbit_quota_exempt: None,
            ..test_inputs()
        };
        let obs = BillingObserver::new(None, inputs);

        let metadata = obs.build_metadata();

        assert!(metadata["coding_agent"].is_null());
        assert!(metadata["is_gitlab_team_member"].is_null());
        assert!(metadata["orbit_quota_exempt"].is_null());
    }

    #[test]
    fn metadata_orbit_quota_exempt_null_off_saas() {
        for realm in ["SM", "self-managed", "Dedicated"] {
            let inputs = BillingInputs {
                realm: Some(realm.into()),
                orbit_quota_exempt: Some(true),
                ..test_inputs()
            };
            let obs = BillingObserver::new(None, inputs);

            let metadata = obs.build_metadata();

            assert!(metadata["orbit_quota_exempt"].is_null(), "realm {realm}");
        }
    }

    #[test]
    fn metrics_keys_do_not_collide_with_billing_dimensions() {
        let billing_keys = [
            "query_type",
            "feature_qualified_name",
            "source_type",
            "coding_agent",
            "is_gitlab_team_member",
            "orbit_quota_exempt",
            "orbit_version",
        ];
        let metrics = serde_json::to_value(ExecMetrics::default()).unwrap();
        let metrics = metrics.as_object().unwrap();
        for key in billing_keys {
            assert!(
                !metrics.contains_key(key),
                "ExecMetrics serializes `{key}`, which would shadow the billing dimension of the same name"
            );
        }
    }

    #[test]
    fn billing_observer_skips_on_error() {
        let tracker = Arc::new(InMemoryBillingTracker::default());
        let mut obs = BillingObserver::new(Some(tracker.clone()), test_inputs());
        obs.set_query_type("traversal");
        obs.record_error(&PipelineError::Execution("test error".into()));
        obs.finish(42, 3);

        assert_eq!(tracker.count(), 0);
    }

    #[test]
    fn billing_observer_emits_with_lowercase_realm_alias() {
        let tracker = Arc::new(InMemoryBillingTracker::default());
        let inputs = BillingInputs {
            realm: Some("saas".into()),
            ..test_inputs()
        };
        let mut obs = BillingObserver::new(Some(tracker.clone()), inputs);
        obs.set_query_type("traversal");
        obs.finish(1, 0);

        assert_eq!(tracker.count(), 1);
    }

    #[test]
    fn billing_observer_emits_with_self_managed_realm_alias() {
        let tracker = Arc::new(InMemoryBillingTracker::default());
        let inputs = BillingInputs {
            realm: Some("self-managed".into()),
            has_license_checksum: true,
            ..test_inputs()
        };
        let mut obs = BillingObserver::new(Some(tracker.clone()), inputs);
        obs.set_query_type("traversal");
        obs.finish(1, 0);

        assert_eq!(tracker.count(), 1);
    }

    #[test]
    fn billing_observer_skips_when_realm_absent() {
        let tracker = Arc::new(InMemoryBillingTracker::default());
        let inputs = BillingInputs {
            realm: None,
            ..test_inputs()
        };
        let mut obs = BillingObserver::new(Some(tracker.clone()), inputs);
        obs.set_query_type("traversal");
        obs.finish(1, 0);

        assert_eq!(tracker.count(), 0);
    }

    #[test]
    fn billing_observer_skips_saas_without_root_namespace() {
        let tracker = Arc::new(InMemoryBillingTracker::default());
        let inputs = BillingInputs {
            root_namespace_id: None,
            ..test_inputs()
        };
        let mut obs = BillingObserver::new(Some(tracker.clone()), inputs);
        obs.set_query_type("traversal");
        obs.finish(1, 0);

        assert_eq!(tracker.count(), 0);
    }

    #[test]
    fn billing_observer_emits_self_managed_without_root_namespace() {
        let tracker = Arc::new(InMemoryBillingTracker::default());
        let inputs = BillingInputs {
            realm: Some("self-managed".into()),
            has_license_checksum: true,
            root_namespace_id: None,
            ..test_inputs()
        };
        let mut obs = BillingObserver::new(Some(tracker.clone()), inputs);
        obs.set_query_type("traversal");
        obs.finish(1, 0);

        assert_eq!(tracker.count(), 1);
    }

    #[test]
    fn billing_observer_skips_self_managed_without_license_checksum() {
        for realm in ["SM", "self-managed"] {
            let tracker = Arc::new(InMemoryBillingTracker::default());
            let inputs = BillingInputs {
                realm: Some(realm.into()),
                has_license_checksum: false,
                ..test_inputs()
            };
            let mut obs = BillingObserver::new(Some(tracker.clone()), inputs);
            obs.set_query_type("traversal");
            obs.finish(1, 0);

            assert_eq!(tracker.count(), 0, "realm {realm}");
        }
    }

    #[test]
    fn billing_observer_emits_saas_without_license_checksum() {
        let tracker = Arc::new(InMemoryBillingTracker::default());
        let inputs = BillingInputs {
            has_license_checksum: false,
            ..test_inputs()
        };
        let mut obs = BillingObserver::new(Some(tracker.clone()), inputs);
        obs.set_query_type("traversal");
        obs.finish(1, 0);

        assert_eq!(tracker.count(), 1);
    }

    #[test]
    fn billing_observer_skips_when_realm_unrecognized() {
        let tracker = Arc::new(InMemoryBillingTracker::default());
        let inputs = BillingInputs {
            realm: Some("bogus".into()),
            ..test_inputs()
        };
        let mut obs = BillingObserver::new(Some(tracker.clone()), inputs);
        obs.set_query_type("traversal");
        obs.finish(1, 0);

        assert_eq!(tracker.count(), 0);
    }

    #[test]
    fn billing_observer_emits_when_optional_fields_absent() {
        let tracker = Arc::new(InMemoryBillingTracker::default());
        let inputs = BillingInputs {
            organization_id: None,
            instance_id: None,
            unique_instance_id: None,
            instance_version: None,
            global_user_id: None,
            host_name: None,
            billing_entity_type: None,
            billing_entity_id: None,
            deployment_type: None,
            ..test_inputs()
        };
        let mut obs = BillingObserver::new(Some(tracker.clone()), inputs);
        obs.set_query_type("traversal");
        obs.finish(1, 0);

        assert_eq!(tracker.count(), 1);
    }

    #[test]
    fn billing_observer_drops_saas_event_with_invalid_billing_entity_pair() {
        for (entity_type, entity_id) in [
            (Some("top_level_group".into()), None),
            (None, Some(42)),
            (Some(String::new()), Some(42)),
            (Some("organization".into()), Some(42)),
            (Some("top_level_group".into()), Some(0)),
        ] {
            let tracker = Arc::new(InMemoryBillingTracker::default());
            let inputs = BillingInputs {
                billing_entity_type: entity_type.clone(),
                billing_entity_id: entity_id,
                ..test_inputs()
            };
            let mut obs = BillingObserver::new(Some(tracker.clone()), inputs);
            obs.set_query_type("traversal");
            obs.finish(1, 0);

            assert_eq!(tracker.count(), 0, "pair ({entity_type:?}, {entity_id:?})");
        }
    }

    #[test]
    fn billing_observer_ignores_billing_entity_pair_off_saas() {
        for realm in ["SM", "self-managed"] {
            let tracker = Arc::new(InMemoryBillingTracker::default());
            let inputs = BillingInputs {
                realm: Some(realm.into()),
                has_license_checksum: true,
                billing_entity_type: Some("top_level_group".into()),
                billing_entity_id: None,
                ..test_inputs()
            };
            let mut obs = BillingObserver::new(Some(tracker.clone()), inputs);
            obs.set_query_type("traversal");
            obs.finish(1, 0);

            assert_eq!(tracker.count(), 1, "realm {realm}");
        }
    }

    #[test]
    fn billing_observer_skips_when_tracker_none() {
        let mut obs = BillingObserver::new(None, test_inputs());
        obs.set_query_type("traversal");
        obs.finish(1, 0);
    }

    #[test]
    fn billing_observer_handles_tracker_rejection() {
        let tracker = Arc::new(FailingBillingTracker::new());
        let mut obs = BillingObserver::new(Some(tracker.clone()), test_inputs());
        obs.set_query_type("traversal");
        obs.finish(1, 0);

        assert_eq!(tracker.count(), 1);
    }
}
