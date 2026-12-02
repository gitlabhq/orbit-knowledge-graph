pub(crate) mod builder;
pub(crate) mod drive;
pub(crate) mod machine;
pub(crate) mod reindex;
pub(crate) mod report;
pub(crate) mod schedule;
pub(crate) mod walk;

use crate::base::error::Error;
use crate::program::image::Image;
use crate::run::builder::Settings;
use crate::sentinel::config::Config;
use crate::sentinel::{Cut, Killed, Meter};
use crate::tree::TreeBuilder;
use crate::tree::symbols::Vocab;
use crate::vm::cx::Hooks;

#[derive(Clone, Copy)]
pub struct Input<'a> {
    pub label: &'a str,
    pub text: Option<&'a str>,
}

pub struct Scope {
    pub name: Option<&'static str>,
    pub reads: bool,
}

#[derive(Clone, Copy)]
pub enum Route<'a> {
    Input(usize),
    Set(&'a str),
}

pub trait Frontend: Send + Sync {
    fn scopes(&self) -> Vec<Scope>;

    fn sets(&self) -> Vec<&'static str> {
        Vec::new()
    }

    fn route(&self, label: &str) -> Option<usize>;

    fn in_set(&self, _label: &str) -> bool {
        false
    }

    fn named(&self, _name: &str) -> Option<usize> {
        None
    }

    fn load(&mut self, _set: &str, _settings: Settings<'_>) -> Result<(), Error> {
        Ok(())
    }

    fn build(
        &self,
        route: Route<'_>,
        inputs: &[Input<'_>],
        vocab: Vocab<'_>,
        config: &Config,
        meter: &dyn Meter,
    ) -> Result<(TreeBuilder, Option<Cut>), Killed>;

    fn frozen(&self, _label: &str, _vocab: Vocab<'_>) -> Vec<(u32, u32)> {
        Vec::new()
    }
}

pub struct Engine {
    pub(crate) routes: Vec<usize>,
    pub(crate) sets: Vec<Option<&'static str>>,
    pub(crate) image: Image,
    pub(crate) hooks: Vec<Hooks>,
    pub(crate) observer: crate::observe::Active,
    pub(crate) frontend: Box<dyn Frontend>,
    pub(crate) walker: Box<dyn crate::run::walk::Walker>,
}

impl std::ops::Deref for Engine {
    type Target = Image;

    fn deref(&self) -> &Image {
        &self.image
    }
}

impl std::ops::DerefMut for Engine {
    fn deref_mut(&mut self) -> &mut Image {
        &mut self.image
    }
}
