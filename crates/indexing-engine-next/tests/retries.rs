mod support;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use anyhow::anyhow;
use async_trait::async_trait;
use bolero::TypeGenerator;
use indexing_engine_next::LaneConfig;
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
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
    runs: AtomicUsize,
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
        .with_type::<Vec<Failure>>()
        .with_iterations(64)
        .for_each(|script| {
            if script.is_empty() {
                return;
            }
            let timeline = run_until_the_task_ends(script.clone());

            let starts: Vec<u16> = timeline
                .iter()
                .filter_map(|line| read_attempt(line))
                .collect();
            let last = timeline.last().map(String::as_str).unwrap_or_default();
            assert!(
                last.contains("dead-letter"),
                "{script:?} ended with {last:?}"
            );
            assert!(
                starts.len() <= MAX_DELIVERIES,
                "{script:?} ran {} times",
                starts.len()
            );
            let most = starts.iter().max().copied().unwrap_or_default();
            assert!(most <= MAX_ATTEMPTS, "{script:?} used {most} attempts");
        });
}

fn run_until_the_task_ends(script: Vec<Failure>) -> Vec<String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .expect("the test runtime starts");
    runtime.block_on(async {
        let worker = EndlessFailures {
            script,
            runs: AtomicUsize::new(0),
        };
        let kit = Testkit::new()
            .lane::<EndlessFailures>(Lane::DEFAULT, LaneConfig::new(nonzero(1), MINUTE))
            .module(|engine| {
                engine.worker(worker).planner(OneTaskPlanner);
            });
        kit.fire::<OneTaskPlanner>(events([1])).await;
        kit.run_until_idle().await;
        kit.timeline()
    })
}

fn read_attempt(line: &str) -> Option<u16> {
    let (_, attempt) = line.split_once("started attempt ")?;
    attempt.parse().ok()
}
