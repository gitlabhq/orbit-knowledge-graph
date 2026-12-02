use std::sync::{Condvar, Mutex, MutexGuard};

use rayon::prelude::*;

use crate::base::error::Error;

pub trait Scheduler: Sync {
    fn each<T: Send>(&self, n: usize, work: impl Fn(usize) -> T + Sync + Send) -> Vec<T>;
}

pub struct Serial;

impl Scheduler for Serial {
    fn each<T: Send>(&self, n: usize, work: impl Fn(usize) -> T + Sync + Send) -> Vec<T> {
        (0..n).map(work).collect()
    }
}

pub struct Pool {
    pool: Option<rayon::ThreadPool>,
    turn: Mutex<Turn>,
    advanced: Condvar,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Turn {
    Next(usize),
    Failed,
}

impl Pool {
    pub fn ambient() -> Self {
        Self {
            pool: None,
            turn: Mutex::new(Turn::Next(0)),
            advanced: Condvar::new(),
        }
    }

    pub fn new(threads: usize, stack_bytes: usize) -> Result<Self, Error> {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .stack_size(stack_bytes)
            .build()
            .map_err(|error| Error(error.to_string()))?;
        Ok(Self {
            pool: Some(pool),
            ..Self::ambient()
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

    fn lock(&self) -> MutexGuard<'_, Turn> {
        self.turn.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Scheduler for Pool {
    fn each<T: Send>(&self, n: usize, work: impl Fn(usize) -> T + Sync + Send) -> Vec<T> {
        self.install(|| (0..n).into_par_iter().map(work).collect())
    }
}

pub struct TurnGuard<'a> {
    pool: &'a Pool,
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
