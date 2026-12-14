mod lane;
mod reconcile;
mod trigger;

use std::future::Future;
use std::sync::Arc;

use tokio::sync::watch;

#[cfg(any(test, feature = "testkit"))]
pub(crate) use trigger::list_event_sources;

use super::Engine;
use super::schedule::wait_for_stop;

impl Engine {
    pub async fn serve(&self, shutdown: impl Future<Output = ()> + Send) -> anyhow::Result<()> {
        orbit_log_fields::info!(safe(COUNT) = self.config.lanes.len(), "the engine started");
        if self.config.planner {
            orbit_log_fields::info!("the engine planner loop started");
        }
        let queue = Arc::clone(&self.backend.queue);
        let (stop_tx, stop_rx) = watch::channel(false);
        let serving = self.serve_until_stopped(stop_rx);
        tokio::pin!(serving);
        tokio::pin!(shutdown);
        let closed = queue.wait_until_closed();
        tokio::pin!(closed);

        let result = tokio::select! {
            () = &mut serving => Ok(()),
            error = &mut closed => Err(error),
            () = &mut shutdown => {
                orbit_log_fields::info!("the engine is stopping");
                let _ = stop_tx.send(true);
                tokio::select! {
                    () = &mut serving => Ok(()),
                    error = &mut closed => Err(error),
                }
            }
        };
        match &result {
            Ok(()) => orbit_log_fields::info!("the engine stopped"),
            Err(error) => {
                let message = error.to_string();
                orbit_log_fields::warn!(
                    safe(ERROR_TYPE) = "queue_closed",
                    expanded(ERROR_MESSAGE) = message.as_str(),
                    "the engine stopped because its queue closed"
                );
            }
        }
        result
    }

    async fn serve_until_stopped(&self, stop: watch::Receiver<bool>) {
        let mut stopped = stop.clone();
        let lanes = lane::serve_lanes(self, stop.clone());
        let planners = async {
            if self.config.planner {
                tokio::join!(
                    trigger::serve_triggers(self, stop.clone()),
                    reconcile::serve_reconcilers(self, stop.clone()),
                );
            }
        };
        tokio::join!(lanes, planners, wait_for_stop(&mut stopped));
    }
}
