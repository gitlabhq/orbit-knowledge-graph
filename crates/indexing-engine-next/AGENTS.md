# Indexing Engine Next

Self-contained indexing engine for GitLab Orbit (ADR 023).
This crate stays domain-free and cluster-neutral.

## Layer DAG

Imports flow downward only.
Sibling loops under `src/engine/loops/` do not import each other.

| Layer | Directory | Owns | Forbidden imports |
| --- | --- | --- | --- |
| 1 | `src/api/` | Public flow traits, config types, IDs, errors | `protocol`, `ports`, `engine`, `nats`, `testkit` |
| 2 | `src/protocol/` | Pure sync sans-IO state machines (`lease`, `retry`, `tick`, `versioned`) | `ports`, `engine`, `nats`, `testkit`, `tokio`, `async_trait` |
| 3 | `src/ports/` | Backend trait contracts (`Backend`, `Clock`, `TaskQueue`, `EventStream`, `VersionedStore`, `Ledger`, `Observer`) | `engine`, `nats`, `testkit` |
| 4 | `src/engine/` | Runtime orchestration (`Engine`, `validate`, `submit`, `schedule`, `loops/{lane,trigger,reconcile}`) | `nats`, `testkit`, `tokio::time`, wall clocks |
| 5 | `src/nats/`, `src/testkit/` | Edge transport and test adapters | `nats/` cannot import `engine` or `testkit` |

## Patterns

### Keep ports thin and stateless

Adapters in `src/nats/` and `src/testkit/` handle transport only.
Batching, lingering, retries, scheduling, and dedupe belong in `src/engine/` or `src/protocol/`.
Do not hold `tokio::sync::Mutex`, timers, or buffered domain messages across calls in `src/nats/`.
Mirror `NatsTaskQueue`: cache JetStream handles behind `parking_lot::Mutex` and return per-message `InFlight` handles.

### Prefer pull state machines over generic async callbacks

Model recurring loops as concrete structs with an async pull method, like `Schedule::wait_for_tick`.
Avoid functions taking generic `FnMut() -> Fut` callback pairs.

### Route all engine time through `Backend.clock`

Code in `src/engine/` reads time and sleeps through `Backend.clock`.
Code in `src/protocol/` takes `SystemTime` and `Duration` as pure arguments.
Do not call `tokio::time::sleep`, `Instant::now`, or `SystemTime::now` in `src/engine/` or `src/protocol/`.

### Keep cancellation and batch settlement safe

Accept a shutdown future (`Engine::serve(shutdown)`) so loops drain cleanly instead of dropping in-flight work.
When a `tokio::select!` cancels or a mid-batch pull fails, nack every pulled `InFlight` handle with `Duration::ZERO`.
Settle batches with `futures::future::join_all` and return the first error.
Do not use `try_join_all`, which cancels sibling acks.
Terminate undecodable transport messages individually (`AckKind::Term`) so one bad message cannot poison a batch.

### Parse at the boundary and keep wire payloads minimal

Validate names, durations, and config invariants in `FromStr` or `Deserialize`, not later in `validate.rs`.
Do not add ledger or audit fields (such as `replay_of`) to queue wire messages (`TaskMessage`).

### Keep terminology generic

Keep domain terms (`project`, `namespace`, `gitaly`, `ontology`) and Kubernetes terms (`pod`) out of `src/` outside `testkit/`.
Add no code comments (`//` or `///`) unless the comment ledger allows them.

## Verification

- Fast architecture and lint check: `mise run lint:engine` (or `mise run lint:logs`)
- Unit and in-memory suites: `cargo test -p indexing-engine-next --tests` (excluding `nats_containers`)
- Real NATS tests without Docker: start `nats-server -js -p 14329 -sd <tmpdir>` and run `ENGINE_TEST_NATS_URL="nats://127.0.0.1:14329" cargo test -p indexing-engine-next --test nats_containers -- --test-threads=1`

## Evolving this contract

After a review round or stepback refactor, run the `rust-pattern-rl` skill.
Turn mechanical violations into `ast-grep` rules under `scripts/linting/engine/rules/` first.
Add prose to this file only for judgment calls that static rules cannot catch.
