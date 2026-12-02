use std::sync::{Condvar, Mutex, MutexGuard};

use rayon::prelude::*;

use crate::base::error::Error;

pub struct Scheduler {
    pool: Option<rayon::ThreadPool>,
    serial: bool,
    turn: Mutex<Turn>,
    advanced: Condvar,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Turn {
    Next(usize),
    Failed,
}

impl Scheduler {
    pub fn pool() -> Self {
        Self {
            pool: None,
            serial: false,
            turn: Mutex::new(Turn::Next(0)),
            advanced: Condvar::new(),
        }
    }

    pub fn serial() -> Self {
        Self {
            serial: true,
            ..Self::pool()
        }
    }

    pub fn threads(threads: usize, stack_bytes: usize) -> Result<Self, Error> {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .stack_size(stack_bytes)
            .build()
            .map_err(|error| Error(error.to_string()))?;
        Ok(Self {
            pool: Some(pool),
            ..Self::pool()
        })
    }

    pub fn install<T: Send>(&self, work: impl FnOnce() -> T + Send) -> T {
        match &self.pool {
            Some(pool) => pool.install(work),
            None => work(),
        }
    }

    pub fn failed(&self) -> bool {
        *self.lock() == Turn::Failed
    }

    pub fn wait(&self, position: usize) {
        drop(
            self.advanced
                .wait_while(
                    self.lock(),
                    |turn| matches!(turn, Turn::Next(n) if *n < position),
                )
                .unwrap_or_else(|e| e.into_inner()),
        );
    }

    pub fn turn(&self) -> TurnGuard<'_> {
        TurnGuard {
            pool: self,
            ok: false,
        }
    }

    pub(crate) fn each<T: Send>(
        &self,
        n: usize,
        work: impl Fn(usize) -> T + Sync + Send,
    ) -> Vec<T> {
        match self.serial {
            true => (0..n).map(work).collect(),
            false => self.install(|| (0..n).into_par_iter().map(work).collect()),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Turn> {
        self.turn.lock().unwrap_or_else(|e| e.into_inner())
    }
}

pub struct TurnGuard<'a> {
    pool: &'a Scheduler,
    pub ok: bool,
}

impl Drop for TurnGuard<'_> {
    fn drop(&mut self) {
        let mut turn = self.pool.lock();
        *turn = match (*turn, self.ok) {
            (Turn::Next(n), true) => Turn::Next(n + 1),
            _ => Turn::Failed,
        };
        drop(turn);
        self.pool.advanced.notify_all();
    }
}
