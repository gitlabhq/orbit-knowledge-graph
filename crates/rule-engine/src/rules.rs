//! Program construction: rule files are read, composed into rule sets,
//! built into the pipeline, and validated, each step consuming the last.

use crate::host::Registration;
use crate::intern::Symbols;
use crate::read::Read;
use crate::state::{Stage, State};
use crate::{Error, Pipeline, PipelineSource};

/// What every step reads: the interner the program compiles into, and the
/// hash of the rule sources and scopes it compiles from.
pub(crate) struct Rules {
    pub(crate) symbols: Symbols,
    pub(crate) hash: u64,
}

/// The rule files, read and checked one by one.
pub(crate) struct Modules(Read);

/// The rule sets, one per distinct source scope plus the whole sets'.
pub(crate) struct Composed {
    program: crate::spec::Program,
    of_source: Vec<usize>,
}

/// The pipeline compiled against the native modules.
pub(crate) struct Built {
    pipeline: Pipeline,
    of_source: Vec<usize>,
}

/// A pipeline that keeps every invariant, with each source's rule set.
pub(crate) struct Validated {
    pub(crate) pipeline: Pipeline,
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
        let read = crate::read::read(source.pipeline, source.modules)?;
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
            let (program, of_source) = crate::read::compose(read, scopes)?;
            Ok(Composed { program, of_source })
        })
    }
}

impl Program<Composed> {
    pub(crate) fn build(self, modules: Vec<Registration>) -> Result<Program<Built>, Error> {
        self.advance(|rules, composed| {
            Ok(Built {
                pipeline: Pipeline::build(&rules.symbols, &composed.program, modules)?,
                of_source: composed.of_source,
            })
        })
    }
}

impl Program<Built> {
    pub(crate) fn validate(self) -> Result<Program, Error> {
        self.advance(|rules, built| {
            built.pipeline.validate(&rules.symbols)?;
            Ok(Validated {
                whole_rules: built.pipeline.settings.len() - 1,
                pipeline: built.pipeline,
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
