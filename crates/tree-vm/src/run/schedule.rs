use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use rayon::prelude::*;

use crate::base::error::Error;
use crate::sentinel::{Killed, Limits};

pub struct Scheduler {
    pool: Option<rayon::ThreadPool>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Groups {
    pub threads: usize,
    pub concurrent: usize,
    pub small_inputs: usize,
    pub stack_bytes: usize,
}

impl Default for Groups {
    fn default() -> Self {
        Self {
            threads: 0,
            concurrent: 1,
            small_inputs: 0,
            stack_bytes: 8 * 1024 * 1024,
        }
    }
}

#[derive(Debug)]
pub struct Panicked {
    pub group: String,
    pub message: String,
}

impl Scheduler {
    pub(crate) fn ambient() -> Self {
        Self { pool: None }
    }

    fn threads(threads: usize, stack_bytes: usize) -> Result<Self, Error> {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .stack_size(stack_bytes)
            .build()
            .map_err(|error| Error(error.to_string()))?;
        Ok(Self { pool: Some(pool) })
    }

    fn install<T: Send>(&self, work: impl FnOnce() -> T + Send) -> T {
        match &self.pool {
            Some(pool) => pool.install(work),
            None => work(),
        }
    }

    pub(crate) fn each<T: Send>(
        &self,
        n: usize,
        work: impl Fn(usize) -> T + Sync + Send,
    ) -> Vec<T> {
        self.install(|| (0..n).into_par_iter().map(work).collect())
    }

    pub(crate) fn map<T: Send, U: Send>(
        &self,
        items: Vec<T>,
        work: impl Fn(T) -> U + Sync + Send,
    ) -> Vec<U> {
        self.install(|| items.into_par_iter().map(work).collect())
    }

    pub fn groups<T, R, E>(
        options: &Groups,
        groups: &[(&str, usize)],
        limits: &Limits,
        work: impl Fn(usize, &Limits) -> Result<T, E> + Sync,
        emit: impl Fn(usize, T) -> Result<R, E> + Sync,
    ) -> Result<Vec<R>, E>
    where
        T: Send,
        R: Send,
        E: Send + From<Killed> + From<Panicked> + From<Error>,
    {
        let order = Arc::new(Order::default());
        let failure = order.clone();
        let run = limits.clone().cancel(Arc::new(move || failure.failed()));
        run.check()?;
        let threads = match options.threads {
            0 => std::thread::available_parallelism().map_or(1, usize::from),
            n => n,
        };
        let mut done: Vec<Option<R>> = groups.iter().map(|_| None).collect();
        std::thread::scope(|scope| -> Result<(), E> {
            let (sender, receiver) = std::sync::mpsc::channel();
            let mut pending = groups
                .iter()
                .copied()
                .enumerate()
                .map(|(index, (name, size))| (index, name, size, sender.clone()))
                .collect::<Vec<_>>()
                .into_iter();
            drop(sender);
            let mut running = 0;
            loop {
                let idle = options.concurrent.max(1) - running;
                for (index, name, size, sender) in pending.by_ref().take(idle) {
                    running += 1;
                    let (run, order, work, emit) = (&run, &*order, &work, &emit);
                    let pool_threads = match size <= options.small_inputs {
                        true => (threads / 4).max(2).min(threads),
                        false => threads,
                    };
                    scope.spawn(move || {
                        let mut turn = order.turn();
                        let outcome = run.check().map_err(E::from).and_then(|()| {
                            on_pool(name, pool_threads, options.stack_bytes, || {
                                let value = work(index, run)?;
                                order.wait(index);
                                run.check()?;
                                let out = emit(index, value)?;
                                run.check()?;
                                Ok(out)
                            })
                        });
                        turn.ok = outcome.is_ok();
                        drop(turn);
                        let _ = sender.send((index, outcome));
                    });
                }
                let Ok((index, outcome)) = receiver.recv() else {
                    break;
                };
                running -= 1;
                done[index] = Some(outcome?);
            }
            Ok(())
        })?;
        Ok(done.into_iter().flatten().collect())
    }
}

fn on_pool<T: Send, E: Send + From<Panicked> + From<Error>>(
    group: &str,
    threads: usize,
    stack_bytes: usize,
    work: impl FnOnce() -> Result<T, E> + Send,
) -> Result<T, E> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        Scheduler::threads(threads, stack_bytes)?.install(work)
    }))
    .unwrap_or_else(|payload| {
        Err(E::from(Panicked {
            group: group.to_string(),
            message: payload
                .downcast_ref::<&str>()
                .map(|message| message.to_string())
                .or_else(|| payload.downcast_ref::<String>().cloned())
                .unwrap_or_default(),
        }))
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Turn {
    Next(usize),
    Failed,
}

struct Order {
    turn: Mutex<Turn>,
    advanced: Condvar,
}

impl Default for Order {
    fn default() -> Self {
        Self {
            turn: Mutex::new(Turn::Next(0)),
            advanced: Condvar::new(),
        }
    }
}

impl Order {
    fn failed(&self) -> bool {
        *self.lock() == Turn::Failed
    }

    fn wait(&self, position: usize) {
        drop(
            self.advanced
                .wait_while(
                    self.lock(),
                    |turn| matches!(turn, Turn::Next(n) if *n < position),
                )
                .unwrap_or_else(|e| e.into_inner()),
        );
    }

    fn turn(&self) -> TurnGuard<'_> {
        TurnGuard {
            order: self,
            ok: false,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Turn> {
        self.turn.lock().unwrap_or_else(|e| e.into_inner())
    }
}

struct TurnGuard<'a> {
    order: &'a Order,
    ok: bool,
}

impl Drop for TurnGuard<'_> {
    fn drop(&mut self) {
        let mut turn = self.order.lock();
        *turn = match (*turn, self.ok) {
            (Turn::Next(n), true) => Turn::Next(n + 1),
            _ => Turn::Failed,
        };
        drop(turn);
        self.order.advanced.notify_all();
    }
}
