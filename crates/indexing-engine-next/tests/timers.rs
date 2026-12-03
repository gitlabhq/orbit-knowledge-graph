mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use indexing_engine_next::lease::{HolderId, LeaseRules};
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use indexing_engine_next::testkit::memory::MemoryPorts;
use indexing_engine_next::{BuildError, Engine, EngineConfig, NonZeroDuration, TimerConfig};
use support::{HOUR, MINUTE, SECOND, TestWorker, tenant};

const RULES: LeaseRules = LeaseRules {
    ttl: Duration::from_secs(60),
    renew_every: Duration::from_secs(20),
    skew_margin: Duration::from_secs(5),
};

#[derive(Clone, Default)]
struct RefreshPlanner {
    fires: Arc<AtomicUsize>,
    failures_left: Arc<AtomicUsize>,
}

#[async_trait]
impl Planner for RefreshPlanner {
    const NAME: &'static str = "refresh.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Timer("refresh")]
    }

    async fn plan(&self, ctx: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        match fired {
            Fired::Timer(_) => {
                let failed =
                    self.failures_left
                        .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                            left.checked_sub(1)
                        });
                if failed.is_ok() {
                    return Err(anyhow!("the source of truth did not answer").into());
                }
                let fire = self.fires.fetch_add(1, Ordering::SeqCst) + 1;
                ctx.submit::<TestWorker>(tenant(), fire as u64);
            }
            Fired::Events(_) | Fired::Manual { .. } | Fired::Sweep { .. } => {}
        }
        Ok(())
    }
}

#[derive(Clone, Default)]
struct TwoTimersPlanner {
    fired: Arc<parking_lot::Mutex<Vec<&'static str>>>,
}

#[async_trait]
impl Planner for TwoTimersPlanner {
    const NAME: &'static str = "two.timers.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Timer("refresh"), Trigger::Timer("cleanup")]
    }

    async fn plan(&self, _: &mut PlanContext, fired: Fired) -> Result<(), PlanError> {
        match fired {
            Fired::Timer(timer) => self.fired.lock().push(timer),
            Fired::Events(_) | Fired::Manual { .. } | Fired::Sweep { .. } => {}
        }
        Ok(())
    }
}

fn every_minute() -> TimerConfig {
    every_secs(60)
}

fn every_secs(secs: u64) -> TimerConfig {
    TimerConfig {
        every: NonZeroDuration::from_secs(secs),
    }
}

fn spawn_planner_pod(
    memory: &MemoryPorts,
    planner: RefreshPlanner,
    timer: TimerConfig,
) -> tokio::task::JoinHandle<anyhow::Result<()>> {
    let engine = build_planner_pod(planner, timer);
    let ports = memory.ports();
    tokio::spawn(async move { engine.serve(ports, HolderId::new("p1"), RULES).await })
}

fn refresh_flow(planner: RefreshPlanner) -> Testkit {
    Testkit::new()
        .timer("refresh", every_minute())
        .module(|engine| {
            engine.worker(TestWorker::default()).planner(planner);
        })
}

fn list_submits(kit: &Testkit) -> Vec<String> {
    kit.timeline()
        .into_iter()
        .filter(|line| line.ends_with("submitted") || line.contains("plan failed"))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_timer_fires_its_planner_once_each_interval() {
    let kit = refresh_flow(RefreshPlanner::default());

    kit.run_until_idle().await;
    tokio::time::sleep(3 * MINUTE + SECOND).await;
    kit.run_until_idle().await;

    assert_eq!(
        list_submits(&kit),
        [
            "1m test.worker/default task:1 submitted",
            "2m test.worker/default task:2 submitted",
            "3m test.worker/default task:3 submitted",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_timer_fire_tries_again_at_the_next_tick() {
    let planner = RefreshPlanner {
        failures_left: Arc::new(AtomicUsize::new(1)),
        ..RefreshPlanner::default()
    };
    let kit = refresh_flow(planner);

    kit.run_until_idle().await;
    tokio::time::sleep(2 * MINUTE + SECOND).await;
    kit.run_until_idle().await;

    assert_eq!(
        list_submits(&kit),
        [
            "1m refresh.planner plan failed, retry in 1m: the source of truth did not answer",
            "2m test.worker/default task:1 submitted",
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn two_planner_pods_fire_each_tick_once() {
    let planner = RefreshPlanner::default();
    let fires = Arc::clone(&planner.fires);
    let memory = MemoryPorts::default();
    for pod in ["p1", "p2"] {
        let engine = build_planner_pod(planner.clone(), every_minute());
        let ports = memory.ports();
        tokio::spawn(async move { engine.serve(ports, HolderId::new(pod), RULES).await });
    }

    tokio::time::sleep(3 * MINUTE + SECOND).await;

    assert_eq!(fires.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn a_timer_keeps_firing_after_its_interval_grows() {
    let planner = RefreshPlanner::default();
    let fires = Arc::clone(&planner.fires);
    let memory = MemoryPorts::default();

    let minutely = spawn_planner_pod(&memory, planner.clone(), every_minute());
    tokio::time::sleep(3 * MINUTE + SECOND).await;
    minutely.abort();
    let _hourly = spawn_planner_pod(&memory, planner, every_secs(60 * 60));
    tokio::time::sleep(HOUR).await;

    assert_eq!(fires.load(Ordering::SeqCst), 4);
}

#[tokio::test(start_paused = true)]
async fn a_planner_with_two_timers_knows_which_one_fired() {
    let planner = TwoTimersPlanner::default();
    let fired = Arc::clone(&planner.fired);
    let kit = Testkit::new()
        .timer("refresh", every_minute())
        .timer("cleanup", every_secs(2 * 60))
        .module(|engine| {
            engine.planner(planner);
        });

    kit.run_until_idle().await;
    tokio::time::sleep(2 * MINUTE + SECOND).await;

    let mut fired = fired.lock().clone();
    fired.sort_unstable();
    assert_eq!(fired, ["cleanup", "refresh", "refresh"]);
}

#[test]
fn a_planner_pod_needs_a_config_for_each_timer() {
    let built = Engine::builder()
        .config(EngineConfig {
            planner: true,
            ..EngineConfig::default()
        })
        .module(|engine| {
            engine.planner(RefreshPlanner::default());
        })
        .build();

    assert_eq!(
        built.err(),
        Some(BuildError::UnconfiguredTimer {
            planner: "refresh.planner",
            timer: "refresh",
        })
    );
}

#[test]
fn a_pod_that_runs_no_triggers_needs_no_timer_config() {
    let built = Engine::builder()
        .module(|engine| {
            engine.planner(RefreshPlanner::default());
        })
        .build();

    assert!(built.is_ok());
}

fn build_planner_pod(planner: RefreshPlanner, timer: TimerConfig) -> Engine {
    let config = EngineConfig {
        planner: true,
        ..EngineConfig::default()
    }
    .with_timer("refresh", timer);
    Engine::builder()
        .config(config)
        .module(|engine| {
            engine.worker(TestWorker::default()).planner(planner);
        })
        .build()
        .expect("the planner pod builds")
}
