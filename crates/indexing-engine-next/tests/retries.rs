mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use bolero::TypeGenerator;
use indexing_engine_next::LaneConfig;
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::{TaskSummary, Testkit};
use indexing_engine_next::{Engine, EngineConfig, LaneId};
use support::{MINUTE, SECOND, events, nonzero};

const MAX_ATTEMPTS: u16 = 5;
const MAX_DELIVERIES: usize = 1_000;

#[derive(Clone, Copy, Debug, TypeGenerator)]
enum Failure {
    Failed,
    Permanent,
    Defer { secs: u8 },
    Throttle { secs: u8 },
    Incompatible,
    TimedOut,
}

struct EndlessFailures {
    script: Vec<Failure>,
    runs: Arc<AtomicUsize>,
}

struct EndedTask {
    runs: usize,
    summaries: Vec<TaskSummary>,
}

#[async_trait]
impl Worker for EndlessFailures {
    const NAME: &'static str = "retries.worker";
    type Access = Shared;
    type Input = u64;
    type Output = ();

    fn key(task: &u64) -> Key {
        Key::new("task", task)
    }

    async fn run(&self, _ctx: &TaskContext<Shared>, _task: u64) -> Result<Outcome<()>, TaskError> {
        let run = self.runs.fetch_add(1, Ordering::SeqCst);
        let after = |secs: u8| Duration::from_secs(u64::from(secs) + 1);
        match self.script[run % self.script.len()] {
            Failure::Failed => Err(anyhow!("the store did not answer").into()),
            Failure::Permanent => Err(TaskError::permanent(anyhow!("the input is corrupt"))),
            Failure::Defer { secs } => Err(TaskError::defer(after(secs), "not_ready")),
            Failure::Throttle { secs } => Err(TaskError::throttle(after(secs), "rate_limited")),
            Failure::Incompatible => Err(TaskError::incompatible("newer_format")),
            Failure::TimedOut => {
                tokio::time::sleep(MINUTE + SECOND).await;
                Ok(Outcome::done(()))
            }
        }
    }
}

#[derive(Default)]
struct OneTaskPlanner;

#[async_trait]
impl Planner for OneTaskPlanner {
    const NAME: &'static str = "retries.planner";

    fn triggers() -> Vec<Trigger> {
        vec![Trigger::Stream {
            subjects: &["tasks.changed"],
            batch: 1,
            linger: SECOND,
        }]
    }

    async fn plan(&self, ctx: &mut PlanContext, _fired: Fired) -> Result<(), PlanError> {
        ctx.submit::<EndlessFailures>(Tenant::new("tenant-1"), 1);
        Ok(())
    }
}

#[test]
fn any_run_of_failures_ends_in_a_dead_letter_within_bounded_attempts() {
    bolero::check!()
        .with_generator(
            bolero::generator::produce::<Vec<Failure>>()
                .with()
                .len(1usize..=3),
        )
        .with_iterations(64)
        .for_each(|script| {
            let ended = run_until_the_task_ends(script.clone());

            let [summary] = ended.summaries.as_slice() else {
                panic!("{script:?} ended {} times", ended.summaries.len());
            };
            assert!(
                summary.error_class.is_some(),
                "{script:?} ended with {summary:?}"
            );
            assert!(
                summary.attempts <= MAX_ATTEMPTS,
                "{script:?} ended with {summary:?}"
            );
            assert!(
                ended.runs <= MAX_DELIVERIES,
                "{script:?} ran {} times",
                ended.runs
            );
        });
}

fn run_until_the_task_ends(script: Vec<Failure>) -> EndedTask {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("the test runtime starts");
    runtime.block_on(async {
        let runs = Arc::new(AtomicUsize::new(0));
        let worker = EndlessFailures {
            script,
            runs: Arc::clone(&runs),
        };
        let kit = Testkit::start(
            Engine::builder()
                .config(EngineConfig::default().with_lane(
                    LaneId::new(EndlessFailures::NAME, Lane::DEFAULT),
                    LaneConfig::new(nonzero(1), MINUTE),
                ))
                .module(|engine| {
                    engine.worker(worker).planner(OneTaskPlanner);
                }),
        );
        kit.fire::<OneTaskPlanner>(events([1])).await;
        kit.run_until_idle().await;
        EndedTask {
            runs: runs.load(Ordering::SeqCst),
            summaries: kit.find_tasks::<EndlessFailures>(),
        }
    })
}
