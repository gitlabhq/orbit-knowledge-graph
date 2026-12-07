mod lane;
mod reconcile;
mod trigger;

use std::future::Future;
use std::sync::Arc;

use tokio::sync::watch;

pub(crate) use trigger::list_event_sources;

use super::Engine;
use super::schedule::wait_for_stop;

impl Engine {
    pub async fn serve(&self, shutdown: impl Future<Output = ()> + Send) -> anyhow::Result<()> {
        let queue = Arc::clone(&self.backend.queue);
        let (stop_tx, stop_rx) = watch::channel(false);
        let serving = self.serve_until_stopped(stop_rx);
        tokio::pin!(serving);
        tokio::pin!(shutdown);
        let closed = queue.wait_until_closed();
        tokio::pin!(closed);

        tokio::select! {
            () = &mut serving => Ok(()),
            error = &mut closed => Err(error),
            () = &mut shutdown => {
                let _ = stop_tx.send(true);
                tokio::select! {
                    () = &mut serving => Ok(()),
                    error = &mut closed => Err(error),
                }
            }
        }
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
