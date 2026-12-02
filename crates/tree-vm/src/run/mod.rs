pub(crate) mod builder;
pub(crate) mod drive;
pub(crate) mod machine;
pub(crate) mod reindex;
pub(crate) mod report;
pub(crate) mod schedule;
pub(crate) mod walk;

use crate::Error;
use crate::program::image::Image;
use crate::run::builder::{Mounted, Settings};
use crate::sentinel::config::Config;
use crate::sentinel::{Cut, Killed, Meter};
use crate::tree::symbols::Symbols;
use crate::tree::{Building, Tree};
use crate::vm::cx::Hooks;

#[derive(Clone, Copy)]
pub struct Input<'a> {
    pub label: &'a str,
    pub text: Option<&'a str>,
}

pub trait Source: Send + Sync {
    fn set(&self) -> Option<&str> {
        None
    }

    fn accepts(&self, label: &str) -> bool;

    fn named(&self, _name: &str) -> bool {
        false
    }

    fn load(&mut self, _settings: Settings<'_>) -> Result<(), Error> {
        Ok(())
    }

    fn build(
        &self,
        inputs: &[Input<'_>],
        symbols: &Symbols,
        config: &Config,
        meter: &dyn Meter,
    ) -> Result<(Tree<Building>, Option<Cut>), Killed>;
}

pub trait Frontend: Send + Sync {
    fn frozen(&self, _group: &mut [Tree], _lang: &Symbols) {}
}

impl Frontend for () {}

pub struct Engine {
    pub(crate) sources: Vec<Mounted>,
    pub(crate) sets: Vec<Option<Box<dyn Source>>>,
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
