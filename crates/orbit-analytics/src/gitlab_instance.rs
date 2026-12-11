use std::sync::Arc;
use std::time::Duration;

use gitlab_client::{GitlabClient, GitlabInstance, InstanceIdentity};
use labkit_events::StructuredEvent;
use orbit_log_fields::warn;
use orbit_server_config::{AnalyticsConfig, AnalyticsConsent};
use parking_lot::RwLock;

use crate::AnalyticsTracker;

const REFRESH_INTERVAL: Duration = Duration::from_secs(3600);
const RETRY_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Clone, Default)]
pub struct GitlabInstanceWatch {
    latest: Arc<RwLock<Option<GitlabInstance>>>,
}

impl GitlabInstanceWatch {
    #[cfg(any(test, feature = "testkit"))]
    pub fn fixed(instance: GitlabInstance) -> Self {
        Self {
            latest: Arc::new(RwLock::new(Some(instance))),
        }
    }

    pub fn spawn_refresh(&self, client: Arc<GitlabClient>) {
        let latest = Arc::downgrade(&self.latest);
        tokio::spawn(async move {
            loop {
                let wait = {
                    let Some(latest) = latest.upgrade() else {
                        break;
                    };
                    match client.instance().await {
                        Ok(instance) => {
                            *latest.write() = instance;
                            REFRESH_INTERVAL
                        }
                        Err(error) => {
                            warn!(
                                expanded(ERROR_MESSAGE) = %error,
                                safe(ERROR_TYPE) = <&str>::from(&error),
                                "failed to refresh the GitLab instance, keeping the last known one"
                            );
                            RETRY_INTERVAL
                        }
                    }
                };
                tokio::time::sleep(wait).await;
            }
        });
    }

    pub fn identity(&self) -> Option<InstanceIdentity> {
        self.latest
            .read()
            .as_ref()
            .map(|instance| instance.identity.clone())
    }

    pub fn product_usage_data_enabled(&self) -> bool {
        self.latest
            .read()
            .as_ref()
            .is_some_and(|instance| instance.settings.product_usage_data_enabled)
    }
}

pub struct ConsentGate {
    tracker: Arc<dyn AnalyticsTracker>,
    consent: AnalyticsConsent,
    instance: GitlabInstanceWatch,
}

impl ConsentGate {
    pub fn new(
        tracker: Arc<dyn AnalyticsTracker>,
        config: &AnalyticsConfig,
        instance: &GitlabInstanceWatch,
    ) -> Self {
        Self {
            tracker,
            consent: config.consent,
            instance: instance.clone(),
        }
    }
}

impl AnalyticsTracker for ConsentGate {
    fn track(&self, event: StructuredEvent) {
        let allowed = match self.consent {
            AnalyticsConsent::Always => true,
            AnalyticsConsent::Never => false,
            AnalyticsConsent::FollowGitlab => self.instance.product_usage_data_enabled(),
        };
        if allowed {
            self.tracker.track(event);
        }
    }
}

#[cfg(test)]
mod tests {
    use gitlab_client::{InstanceIdentity, InstanceSettings};
    use labkit_events::StructuredEvent;
    use orbit_server_config::{DeploymentConfig, DeploymentEnvironment, DeploymentKind};
    use parking_lot::Mutex;

    use super::*;
    use crate::ComposedAnalyticsTracker;

    #[derive(Default)]
    struct Recorder(Mutex<usize>);

    impl AnalyticsTracker for Recorder {
        fn track(&self, _event: StructuredEvent) {
            *self.0.lock() += 1;
        }
    }

    impl Recorder {
        fn count(&self) -> usize {
            *self.0.lock()
        }
    }

    fn config(consent: AnalyticsConsent) -> AnalyticsConfig {
        AnalyticsConfig {
            consent,
            collector_url: "https://collector.example".into(),
            local_collector_url: "http://dip.example".into(),
            deployment: DeploymentConfig {
                kind: DeploymentKind::SelfManaged,
                environment: DeploymentEnvironment::Production,
            },
        }
    }

    fn instance_with_product_usage_data(enabled: bool) -> GitlabInstanceWatch {
        GitlabInstanceWatch::fixed(GitlabInstance {
            identity: InstanceIdentity::default(),
            settings: InstanceSettings {
                product_usage_data_enabled: enabled,
            },
        })
    }

    fn event() -> StructuredEvent {
        StructuredEvent::builder("gkg", "gkg_query_executed")
            .build()
            .unwrap()
    }

    fn send(consent: AnalyticsConsent, with_gitlab: bool, with_local: bool) -> (usize, usize) {
        let gitlab = Arc::new(Recorder::default());
        let local = Arc::new(Recorder::default());
        let mut trackers: Vec<Arc<dyn AnalyticsTracker>> = Vec::new();
        if with_gitlab {
            trackers.push(Arc::new(ConsentGate::new(
                gitlab.clone(),
                &config(consent),
                &GitlabInstanceWatch::default(),
            )));
        }
        if with_local {
            trackers.push(local.clone());
        }
        ComposedAnalyticsTracker::new(trackers).track(event());
        (gitlab.count(), local.count())
    }

    fn sent_to_gitlab(consent: AnalyticsConsent, product_usage_data: bool) -> usize {
        let gitlab = Arc::new(Recorder::default());
        ConsentGate::new(
            gitlab.clone(),
            &config(consent),
            &instance_with_product_usage_data(product_usage_data),
        )
        .track(event());
        gitlab.count()
    }

    #[test]
    fn local_gets_every_event_whatever_consent_says() {
        assert_eq!(send(AnalyticsConsent::FollowGitlab, true, true), (0, 1));
        assert_eq!(send(AnalyticsConsent::Never, true, true), (0, 1));
        assert_eq!(send(AnalyticsConsent::Always, true, true), (1, 1));
    }

    #[test]
    fn gitlab_collector_keeps_todays_rules_without_a_local_one() {
        assert_eq!(send(AnalyticsConsent::FollowGitlab, true, false), (0, 0));
        assert_eq!(send(AnalyticsConsent::Always, true, false), (1, 0));
    }

    #[test]
    fn local_only() {
        assert_eq!(send(AnalyticsConsent::Never, false, true), (0, 1));
    }

    #[test]
    fn follow_gitlab_sends_only_while_product_usage_data_is_on() {
        assert_eq!(sent_to_gitlab(AnalyticsConsent::FollowGitlab, true), 1);
        assert_eq!(sent_to_gitlab(AnalyticsConsent::FollowGitlab, false), 0);
    }

    #[test]
    fn always_and_never_ignore_the_product_usage_data_setting() {
        assert_eq!(sent_to_gitlab(AnalyticsConsent::Always, false), 1);
        assert_eq!(sent_to_gitlab(AnalyticsConsent::Never, true), 0);
    }
}
