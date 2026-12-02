use std::borrow::Cow;

use crate::sentinel::Stop;

pub(crate) struct Fixpoint {
    round: u32,
    cap: u32,
}

impl Fixpoint {
    pub(crate) const ROUNDS: u32 = 64;

    pub(crate) fn rounds() -> Self {
        Self {
            round: 0,
            cap: Self::ROUNDS,
        }
    }

    pub(crate) fn reruns() -> Self {
        Self {
            round: 0,
            cap: Self::ROUNDS + 1,
        }
    }

    pub(crate) fn round(&self) -> u32 {
        self.round
    }

    pub(crate) fn again(&mut self) -> bool {
        if self.round + 1 == self.cap {
            return false;
        }
        self.round += 1;
        true
    }

    pub(crate) fn cut(&self, label: impl Into<Cow<'static, str>>) -> Stop {
        Stop::cut(label, "", u64::from(self.round + 1), u64::from(self.cap))
    }
}
