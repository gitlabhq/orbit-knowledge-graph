use std::process::Command;
use std::time::{Duration, Instant};

use orbit_billing::{QuotaCheckInputs, QuotaService};
use orbit_server_config::{BillingConfig, QuotaAuthMode, QuotaConfig};

const DEACTIVATED: &str =
    "GitLab Orbit is turned off for your account. Contact your administrator.";
const LIMIT_REACHED: &str =
    "You reached your monthly GitLab Orbit limit. Contact your administrator.";

struct Env {
    url: String,
    admin_email: String,
    admin_token: String,
    user_id: i64,
    root_namespace_id: i64,
    set_limit: String,
    reached_limit: String,
    deny_ttl: Duration,
}

impl Env {
    fn load() -> Option<Self> {
        let url = std::env::var("ORBIT_QUOTA_E2E_CDOT_URL").ok()?;
        let var = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("{name} is required"));
        let token_file = var("ORBIT_QUOTA_E2E_ADMIN_TOKEN_FILE");
        Some(Self {
            url,
            admin_email: var("ORBIT_QUOTA_E2E_ADMIN_EMAIL"),
            admin_token: std::fs::read_to_string(token_file)
                .expect("admin token file")
                .trim()
                .to_string(),
            user_id: var("ORBIT_QUOTA_E2E_USER_ID").parse().unwrap(),
            root_namespace_id: var("ORBIT_QUOTA_E2E_ROOT_NAMESPACE_ID").parse().unwrap(),
            set_limit: var("ORBIT_QUOTA_E2E_SET_LIMIT"),
            reached_limit: var("ORBIT_QUOTA_E2E_REACHED_LIMIT"),
            deny_ttl: Duration::from_secs(
                std::env::var("ORBIT_QUOTA_E2E_DENY_TTL_SECS")
                    .map(|v| v.parse().unwrap())
                    .unwrap_or(300),
            ),
        })
    }

    fn service(&self) -> QuotaService {
        QuotaService::from_config(&BillingConfig {
            enabled: true,
            collector_url: String::new(),
            auth_mode: Default::default(),
            quota: QuotaConfig {
                enabled: true,
                customers_dot_url: self.url.clone(),
                auth_mode: QuotaAuthMode::AdminToken,
                api_user: Some(self.admin_email.clone()),
                api_token: Some(self.admin_token.clone()),
                request_timeout_ms: 10_000,
                fallback_cache_ttl_secs: 3_600,
            },
        })
        .unwrap()
    }

    fn inputs(&self) -> QuotaCheckInputs {
        QuotaCheckInputs {
            source_type: "mcp".into(),
            user_id: self.user_id,
            realm: Some("SaaS".into()),
            global_user_id: Some("e2e".into()),
            root_namespace_id: Some(self.root_namespace_id),
            instance_id: None,
            unique_instance_id: None,
            instance_version: Some("19.7.0".into()),
            license_checksum: None,
            is_gitlab_team_member: false,
            orbit_quota_exempt: false,
        }
    }

    fn set_limit(&self, value: &str) {
        println!(
            "--- CustomersDot: set GitLab Orbit limit for user {} to {value}",
            self.user_id
        );
        let status = Command::new("sh")
            .arg("-c")
            .arg(format!("{} {} {value}", self.set_limit, self.user_id))
            .status()
            .expect("set-limit command");
        assert!(status.success(), "set-limit command failed for {value}");
    }
}

async fn check(step: &str, svc: &QuotaService, env: &Env) -> Result<(), String> {
    let started = Instant::now();
    let result = svc.check(&env.inputs()).await;
    let elapsed = started.elapsed();
    let outcome = match &result {
        Ok(()) => "allowed".to_string(),
        Err(status) => format!("{:?}: {}", status.code(), status.message()),
    };
    println!("{step}: {outcome} ({elapsed:?})");
    result.map_err(|status| status.message().to_string())
}

#[tokio::test]
async fn orbit_limits_against_customers_dot() {
    let Some(env) = Env::load() else {
        println!("ORBIT_QUOTA_E2E_CDOT_URL is not set, skipping");
        return;
    };
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

    env.set_limit("clear");
    let shared = env.service();
    assert_eq!(check("1. no limit", &env.service(), &env).await, Ok(()));
    assert_eq!(
        check("1. no limit (shared gate)", &shared, &env).await,
        Ok(())
    );

    env.set_limit("0");
    assert_eq!(
        check("2. limit 0", &env.service(), &env).await,
        Err(DEACTIVATED.into())
    );
    assert_eq!(
        check(
            "2. limit 0 (shared gate keeps the cached allow until its max-age)",
            &shared,
            &env
        )
        .await,
        Ok(())
    );

    env.set_limit(&env.reached_limit);
    assert_eq!(
        check("3. limit below usage", &env.service(), &env).await,
        Err(LIMIT_REACHED.into())
    );
    let deny_gate = env.service();
    assert_eq!(
        check(
            "3. limit below usage (gate that caches the deny)",
            &deny_gate,
            &env
        )
        .await,
        Err(LIMIT_REACHED.into())
    );
    let deny_cached_at = Instant::now();

    env.set_limit("clear");
    assert_eq!(
        check("4. limit cleared", &env.service(), &env).await,
        Ok(())
    );
    assert!(deny_cached_at.elapsed() < env.deny_ttl.mul_f64(0.8));
    assert_eq!(
        check(
            "4. limit cleared (gate with the cached deny)",
            &deny_gate,
            &env
        )
        .await,
        Err(LIMIT_REACHED.into())
    );

    let wait = (env.deny_ttl + Duration::from_secs(1)).saturating_sub(deny_cached_at.elapsed());
    println!("waiting {wait:?} until the cached deny passes its max-age");
    tokio::time::sleep(wait).await;
    assert_eq!(
        check("5. after the deny max-age (same gate)", &deny_gate, &env).await,
        Ok(())
    );
}
