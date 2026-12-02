use crate::base::error::Error;
use crate::base::state::{Stage, State};
use crate::program::Pipeline;
use crate::program::host::Registration;
use crate::syntax::read::Read;
use crate::tree::symbols::{Declared, Symbols};

#[derive(Clone, Copy)]
pub struct PipelineSource {
    pub pipeline: &'static str,
    pub modules: &'static [(&'static str, &'static str)],
}

pub(crate) struct Rules {
    pub(crate) symbols: Symbols,
    pub(crate) hash: u64,
}

pub(crate) struct Modules(Read);

pub(crate) struct Composed {
    program: crate::syntax::Program,
    of_source: Vec<usize>,
}

pub(crate) struct Built {
    pipeline: Pipeline,
    declared: Declared,
    of_source: Vec<usize>,
}

pub(crate) struct Validated {
    pub(crate) pipeline: Pipeline,
    pub(crate) declared: Declared,
    pub(crate) of_source: Vec<usize>,
    pub(crate) whole_rules: usize,
}

macro_rules! stages {
    ($($stage:ident),*) => {$(
        impl Stage for $stage {
            type Write = ();
            const NAME: &'static str = stringify!($stage);
        }
    )*};
}
stages!(Modules, Composed, Built, Validated);

pub(crate) type Program<S = Validated> = State<Rules, S>;

impl Program<Modules> {
    pub(crate) fn read(
        symbols: Symbols,
        source: &PipelineSource,
        scopes: &[(Option<&str>, bool)],
    ) -> Result<Self, Error> {
        let read = crate::syntax::read::read(source.pipeline, source.modules)?;
        let hash = hash(source, scopes);
        Ok(State {
            data: Rules { symbols, hash },
            stage: Modules(read),
        })
    }

    pub(crate) fn compose(
        self,
        scopes: &[(Option<&str>, bool)],
    ) -> Result<Program<Composed>, Error> {
        self.advance(|_, Modules(read)| {
            let (program, of_source) = crate::syntax::read::compose(read, scopes)?;
            Ok(Composed { program, of_source })
        })
    }
}

impl Program<Composed> {
    pub(crate) fn build(self, modules: Vec<Registration>) -> Result<Program<Built>, Error> {
        self.advance(|rules, composed| {
            let declared = Pipeline::declare(&rules.symbols, &composed.program)?;
            Ok(Built {
                pipeline: Pipeline::build(&rules.symbols, &declared, &composed.program, modules)?,
                declared,
                of_source: composed.of_source,
            })
        })
    }
}

impl Program<Built> {
    pub(crate) fn validate(self) -> Result<Program, Error> {
        self.advance(|_, built| {
            built.pipeline.validate(&built.declared)?;
            Ok(Validated {
                whole_rules: built.pipeline.settings.len() - 1,
                pipeline: built.pipeline,
                declared: built.declared,
                of_source: built.of_source,
            })
        })
    }
}

fn hash(source: &PipelineSource, scopes: &[(Option<&str>, bool)]) -> u64 {
    let texts = [source.pipeline]
        .into_iter()
        .chain(source.modules.iter().flat_map(|(n, y)| [*n, *y]))
        .chain(scopes.iter().map(|(l, _)| l.unwrap_or("")));
    let mut bytes = Vec::new();
    for text in texts {
        bytes.extend_from_slice(text.as_bytes());
        bytes.push(0);
    }
    twox_hash::XxHash3_64::oneshot(&bytes)
}
