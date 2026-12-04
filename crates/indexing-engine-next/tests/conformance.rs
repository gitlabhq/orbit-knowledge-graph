mod support;

use async_trait::async_trait;
use indexing_engine_next::Engine;
use indexing_engine_next::prelude::*;
use indexing_engine_next::testkit::Testkit;
use std::collections::HashMap;

use anyhow::anyhow;
use serde::{Deserialize, Serialize};
use support::{Run, TestPlanner, TestWorker, events, tenant};

#[derive(Serialize, Deserialize)]
struct RepositoryInput {
    project: u64,
    #[serde(skip)]
    path: String,
}

#[derive(Serialize, Deserialize)]
struct ReadOnlyFieldInput {
    project: u64,
    #[serde(skip_deserializing)]
    planned_at: u64,
}

#[derive(Serialize, Deserialize)]
struct LabelsInput {
    project: u64,
    labels: HashMap<String, u64>,
}

struct KeyedByPath;

struct CountsLabels;

#[derive(Default)]
struct LabelsPlanner;

struct ForgetsPlannedAt;

#[derive(Default)]
struct RepositoryPlanner;

#[derive(Default)]
struct PlannedAtPlanner;

#[async_trait]
impl Worker for KeyedByPath {
    const NAME: &'static str = "conformance.path";
    type Access = Shared;
    type Input = RepositoryInput;
    type Output = ();

    fn key(input: &RepositoryInput) -> Key {
        Key::new("path", &input.path)
    }

    async fn run(
        &self,
        _: &TaskContext<Shared>,
        _: RepositoryInput,
    ) -> Result<Outcome<()>, TaskError> {
        Ok(Outcome::done(()))
    }
}

#[async_trait]
impl Worker for ForgetsPlannedAt {
    const NAME: &'static str = "conformance.planned_at";
    type Access = Shared;
    type Input = ReadOnlyFieldInput;
    type Output = ();

    fn key(input: &ReadOnlyFieldInput) -> Key {
        Key::new("project", input.project)
    }

    async fn run(
        &self,
        _: &TaskContext<Shared>,
        _: ReadOnlyFieldInput,
    ) -> Result<Outcome<()>, TaskError> {
        Ok(Outcome::done(()))
    }
}

#[async_trait]
impl Planner for RepositoryPlanner {
    const NAME: &'static str = "conformance.repository.planner";

    fn triggers() -> Vec<Trigger> {
        Vec::new()
    }

    async fn plan(&self, ctx: &mut PlanContext, _: Fired) -> Result<(), PlanError> {
        let input = RepositoryInput {
            project: 1,
            path: "group/project".to_owned(),
        };
        ctx.submit::<KeyedByPath>(tenant(), input);
        Ok(())
    }
}

#[async_trait]
impl Planner for PlannedAtPlanner {
    const NAME: &'static str = "conformance.planned_at.planner";

    fn triggers() -> Vec<Trigger> {
        Vec::new()
    }

    async fn plan(&self, ctx: &mut PlanContext, _: Fired) -> Result<(), PlanError> {
        let input = ReadOnlyFieldInput {
            project: 1,
            planned_at: 42,
        };
        ctx.submit::<ForgetsPlannedAt>(tenant(), input);
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn a_flow_that_keeps_every_rule_passes() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default().with_keys([1, 2]));
    }));

    kit.check_conformance::<TestPlanner, TestWorker>(events([1, 2]))
        .await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "the key of conformance.path changes when its input round-trips")]
async fn a_key_from_a_field_that_is_not_sent_fails() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine.worker(KeyedByPath).planner(RepositoryPlanner);
    }));

    kit.check_conformance::<RepositoryPlanner, KeyedByPath>(Fired::Timer("sample"))
        .await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "an input of conformance.planned_at changes when it round-trips")]
async fn an_input_that_loses_a_field_fails() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine.worker(ForgetsPlannedAt).planner(PlannedAtPlanner);
    }));

    kit.check_conformance::<PlannedAtPlanner, ForgetsPlannedAt>(Fired::Timer("sample"))
        .await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "the planner test.planner does not resubmit task:1 for a manual request")]
async fn a_planner_that_ignores_manual_requests_fails() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default())
            .planner(TestPlanner::default());
    }));

    kit.check_conformance::<TestPlanner, TestWorker>(events([1]))
        .await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "a rerun of test.worker for task:1 gives other rows")]
async fn a_rerun_that_writes_other_rows_fails() {
    let drifts = [Run::DoneWithRows("nodes", 3), Run::DoneWithRows("nodes", 6)];
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default().runs(1, drifts))
            .planner(TestPlanner::default().with_keys([1]));
    }));

    kit.check_conformance::<TestPlanner, TestWorker>(events([1]))
        .await;
}

#[async_trait]
impl Worker for CountsLabels {
    const NAME: &'static str = "conformance.labels";
    type Access = Shared;
    type Input = LabelsInput;
    type Output = ();

    fn key(input: &LabelsInput) -> Key {
        Key::new("project", input.project)
    }

    async fn run(&self, _: &TaskContext<Shared>, _: LabelsInput) -> Result<Outcome<()>, TaskError> {
        Ok(Outcome::done(()))
    }
}

#[async_trait]
impl Planner for LabelsPlanner {
    const NAME: &'static str = "conformance.labels.planner";

    fn triggers() -> Vec<Trigger> {
        Vec::new()
    }

    async fn plan(&self, ctx: &mut PlanContext, _: Fired) -> Result<(), PlanError> {
        let labels = (0..8)
            .map(|label| (format!("label-{label}"), label))
            .collect();
        let input = LabelsInput { project: 1, labels };
        ctx.submit::<CountsLabels>(tenant(), input);
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn a_fan_out_worker_whose_rerun_changes_nothing_passes() {
    let fans_out = [Run::Spawn(vec![2]), Run::NoChange];
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default().runs(1, fans_out))
            .planner(TestPlanner::default().with_keys([1]));
    }));

    kit.check_conformance::<TestPlanner, TestWorker>(events([1]))
        .await;
}

#[tokio::test(start_paused = true)]
#[should_panic(expected = "the run of test.worker for task:1 did not finish")]
async fn a_worker_that_always_dead_letters_fails() {
    let corrupt = || Run::Error(TaskError::permanent(anyhow!("the input is corrupt")));
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine
            .worker(TestWorker::default().runs(1, [corrupt(), corrupt()]))
            .planner(TestPlanner::default().with_keys([1]));
    }));

    kit.check_conformance::<TestPlanner, TestWorker>(events([1]))
        .await;
}

#[tokio::test(start_paused = true)]
async fn an_input_with_a_map_passes() {
    let kit = Testkit::start(Engine::builder().module(|engine| {
        engine.worker(CountsLabels).planner(LabelsPlanner);
    }));

    kit.check_conformance::<LabelsPlanner, CountsLabels>(Fired::Timer("sample"))
        .await;
}
