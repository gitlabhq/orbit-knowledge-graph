use crate::MetricSpec;
use crate::buckets::{LATENCY, LATENCY_SLOW};

pub mod labels {
    pub const WORKER: &str = "worker";
    pub const LANE: &str = "lane";
    pub const OUTCOME: &str = "outcome";
    pub const STEP: &str = "step";
    pub const ERROR_KIND: &str = "error_kind";
    pub const NEXT_STEP: &str = "next_step";
    pub const POOL: &str = "pool";
    pub const PLANNER: &str = "planner";
    pub const TRIGGER: &str = "trigger";
    pub const RECONCILER: &str = "reconciler";
}

const DOMAIN: &str = "indexer.engine";

pub const TASKS_SUBMITTED: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.tasks.submitted",
    "Tasks submitted to the indexing engine, labelled by worker, lane, and dedupe outcome.",
    None,
    &[labels::WORKER, labels::LANE, labels::OUTCOME],
    DOMAIN,
);

pub const TASKS_FINISHED: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.tasks.finished",
    "Tasks finished by the indexing engine, labelled by worker, lane, and outcome (done|no_change).",
    None,
    &[labels::WORKER, labels::LANE, labels::OUTCOME],
    DOMAIN,
);

pub const TASK_DURATION: MetricSpec = MetricSpec::histogram_f64(
    "gkg.indexer.engine.task.duration",
    "Execution duration of a task attempt in the indexing engine.",
    Some("s"),
    &[labels::WORKER, labels::LANE, labels::OUTCOME],
    LATENCY_SLOW,
    DOMAIN,
);

pub const TASK_WAIT_DURATION: MetricSpec = MetricSpec::histogram_f64(
    "gkg.indexer.engine.task.wait.duration",
    "Time a task waited from submit until execution started.",
    Some("s"),
    &[labels::WORKER, labels::LANE],
    LATENCY_SLOW,
    DOMAIN,
);

pub const TASK_ROWS: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.task.rows",
    "Total rows reported by finished tasks in the indexing engine.",
    None,
    &[labels::WORKER, labels::LANE],
    DOMAIN,
);

pub const TASK_FAILURES: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.task.failures",
    "Failed task attempts, labelled by worker, lane, error kind, and retry next step.",
    None,
    &[
        labels::WORKER,
        labels::LANE,
        labels::ERROR_KIND,
        labels::NEXT_STEP,
    ],
    DOMAIN,
);

pub const TASK_ERRORS: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.task.errors",
    "Non-attempt task errors and lease losses, labelled by worker, lane, step, and error kind.",
    None,
    &[
        labels::WORKER,
        labels::LANE,
        labels::STEP,
        labels::ERROR_KIND,
    ],
    DOMAIN,
);

pub const ACTIVE_SLOTS: MetricSpec = MetricSpec::up_down_counter(
    "gkg.indexer.engine.slots.active",
    "Lane slots currently held by running tasks, labelled by worker and lane.",
    None,
    &[labels::WORKER, labels::LANE],
    DOMAIN,
);

pub const LANE_PULL_ERRORS: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.lane.pull.errors",
    "Failed queue pulls on a lane, labelled by worker, lane, and error kind.",
    None,
    &[labels::WORKER, labels::LANE, labels::ERROR_KIND],
    DOMAIN,
);

pub const LANE_PANICS: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.lane.panics",
    "Lane loop panics caught and restarted, labelled by worker and lane.",
    None,
    &[labels::WORKER, labels::LANE],
    DOMAIN,
);

pub const POOL_WAIT_DURATION: MetricSpec = MetricSpec::histogram_f64(
    "gkg.indexer.engine.pool.wait.duration",
    "Time spent waiting to acquire a pool permit, labelled by pool and outcome (acquired|timed_out).",
    Some("s"),
    &[labels::POOL, labels::OUTCOME],
    LATENCY,
    DOMAIN,
);

pub const ACTIVE_POOL_PERMITS: MetricSpec = MetricSpec::up_down_counter(
    "gkg.indexer.engine.pool.permits.active",
    "Pool permits currently held by tasks, labelled by pool.",
    None,
    &[labels::POOL],
    DOMAIN,
);

pub const POOL_PERMIT_LOSSES: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.pool.permits.lost",
    "Shared pool permits whose lease was lost during renewal, labelled by pool.",
    None,
    &[labels::POOL],
    DOMAIN,
);

pub const TRIGGER_RUNS: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.trigger.runs",
    "Planner runs, labelled by planner, trigger kind, and outcome (ok|failed).",
    None,
    &[labels::PLANNER, labels::TRIGGER, labels::OUTCOME],
    DOMAIN,
);

pub const TRIGGER_ERRORS: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.trigger.errors",
    "Non-run trigger transport and claim errors, labelled by planner, trigger kind, step, and error kind.",
    None,
    &[
        labels::PLANNER,
        labels::TRIGGER,
        labels::STEP,
        labels::ERROR_KIND,
    ],
    DOMAIN,
);

pub const TRIGGER_DURATION: MetricSpec = MetricSpec::histogram_f64(
    "gkg.indexer.engine.trigger.duration",
    "Duration of a planner run, labelled by planner and trigger kind.",
    Some("s"),
    &[labels::PLANNER, labels::TRIGGER],
    LATENCY,
    DOMAIN,
);

pub const TRIGGER_TASKS_SUBMITTED: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.trigger.tasks.submitted",
    "Tasks submitted by a planner run, labelled by planner and trigger kind.",
    None,
    &[labels::PLANNER, labels::TRIGGER],
    DOMAIN,
);

pub const TRIGGER_EVENTS_DROPPED: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.trigger.events.dropped",
    "Trigger events dropped after exhausting retry attempts, labelled by planner and trigger kind.",
    None,
    &[labels::PLANNER, labels::TRIGGER],
    DOMAIN,
);

pub const RECONCILE_RUNS: MetricSpec = MetricSpec::counter(
    "gkg.indexer.engine.reconcile.runs",
    "Reconciler ticks, labelled by reconciler and outcome.",
    None,
    &[labels::RECONCILER, labels::OUTCOME],
    DOMAIN,
);

pub const RECONCILE_DURATION: MetricSpec = MetricSpec::histogram_f64(
    "gkg.indexer.engine.reconcile.duration",
    "Duration of a reconciler tick, labelled by reconciler.",
    Some("s"),
    &[labels::RECONCILER],
    LATENCY,
    DOMAIN,
);

pub const CATALOG: &[&MetricSpec] = &[
    &TASKS_SUBMITTED,
    &TASKS_FINISHED,
    &TASK_DURATION,
    &TASK_WAIT_DURATION,
    &TASK_ROWS,
    &TASK_FAILURES,
    &TASK_ERRORS,
    &ACTIVE_SLOTS,
    &LANE_PULL_ERRORS,
    &LANE_PANICS,
    &POOL_WAIT_DURATION,
    &ACTIVE_POOL_PERMITS,
    &POOL_PERMIT_LOSSES,
    &TRIGGER_RUNS,
    &TRIGGER_ERRORS,
    &TRIGGER_DURATION,
    &TRIGGER_TASKS_SUBMITTED,
    &TRIGGER_EVENTS_DROPPED,
    &RECONCILE_RUNS,
    &RECONCILE_DURATION,
];
