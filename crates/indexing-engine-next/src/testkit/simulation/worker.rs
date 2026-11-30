use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::api::payload::Key;
use crate::api::worker::{Exclusive, Outcome, TaskContext, TaskError, Worker};
use crate::protocol::lease::Fence;

use super::world::{Actor, SharedWorld, StepKind, TICK};

#[derive(Serialize, Deserialize)]
pub(super) struct WriteInput;

pub(super) struct SimulatedWrite {
    store: SimulatedStore,
}

struct SimulatedStore {
    world: SharedWorld,
    actor: Actor,
    process: usize,
}

impl SimulatedWrite {
    pub(super) fn new(world: &SharedWorld, actor: Actor, process: usize) -> Self {
        Self {
            store: SimulatedStore {
                world: world.clone(),
                actor,
                process,
            },
        }
    }
}

#[async_trait]
impl Worker for SimulatedWrite {
    const NAME: &'static str = "simulation.write";
    type Access = Exclusive;
    type Input = WriteInput;
    type Output = ();

    fn key(_input: &WriteInput) -> Key {
        Key::new("simulation", 1)
    }

    async fn run(
        &self,
        ctx: &TaskContext<Exclusive>,
        _input: WriteInput,
    ) -> Result<Outcome<()>, TaskError> {
        let work_ticks = self.store.draw_work_ticks();
        tokio::time::sleep(TICK * work_ticks).await;
        self.store.finish_work(ctx.fence()).await;
        Ok(Outcome::done(()))
    }
}

impl SimulatedStore {
    fn draw_work_ticks(&self) -> u32 {
        let work = self.world.lock().draw_number(0..=2);
        u32::try_from(work).unwrap_or(0)
    }

    async fn finish_work(&self, fence: Fence) {
        self.world.begin_step(self.actor, StepKind::Work).await;
        self.world.lock().finish_work(self.process, fence);
    }
}
