//! One typestate for every lifecycle: a value in a stage that says what it takes.

/// A lifecycle stage: the writes it takes, and its name.
pub trait Stage {
    type Write;
    const NAME: &'static str;
}

/// The writes a value in stage `S` takes, in the order they land.
pub type Writes<S> = Vec<<S as Stage>::Write>;

/// `data` in stage `stage`.
#[derive(Clone)]
pub struct State<T, S: Stage> {
    pub(crate) data: T,
    pub(crate) stage: S,
}

impl<T, S: Stage> State<T, S> {
    /// Moves the value to stage `to`; every stage change passes here.
    pub fn transition<B: Stage>(self, to: B) -> State<T, B> {
        State {
            data: self.data,
            stage: to,
        }
    }
}

impl<T, S: Stage> State<T, S> {
    /// Moves the value to the stage `step` makes of the current one.
    pub(crate) fn advance<B: Stage, E>(
        self,
        step: impl FnOnce(&T, S) -> Result<B, E>,
    ) -> Result<State<T, B>, E> {
        let stage = step(&self.data, self.stage)?;
        Ok(State {
            data: self.data,
            stage,
        })
    }
}

impl<T, S: Stage> std::ops::Deref for State<T, S> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.data
    }
}
