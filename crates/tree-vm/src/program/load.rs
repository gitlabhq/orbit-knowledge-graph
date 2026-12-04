use crate::base::error::Error;
use crate::program::compile;
use crate::program::host::Registration;
use crate::program::image::Image;
use crate::program::routing::Routing;
use crate::sentinel::config::Config;
use crate::syntax::{read, yaml};
use crate::tree::symbols::Symbols;

/// What a program compiles from: the pipeline, its modules, and how inputs route to them.
#[derive(Clone)]
pub struct PipelineSource {
    pub pipeline: &'static str,
    pub modules: &'static [(&'static str, &'static str)],
    pub routing: Routing,
}

pub(crate) type Routes = Vec<(Vec<u32>, Vec<(Vec<u32>, usize)>)>;

/// The image, each route's rule variants, and the rule set of each live whole set and then of failures.
pub(crate) fn load(
    symbols: Symbols,
    source: &PipelineSource,
    registered: Vec<Registration>,
    config: Config,
) -> Result<(Image, Routes, Vec<usize>), Error> {
    let pipeline = yaml::load("pipeline.yaml", source.pipeline)?;
    let docs = (source.modules.iter())
        .map(|&(path, text)| yaml::load(path, text).map_err(|e| e.context(format_args!("{path}"))))
        .collect::<Result<Vec<_>, _>>()?;
    let named: Vec<_> = (source.modules.iter().zip(&docs))
        .map(|(&(path, _), doc)| (path, doc.root()))
        .collect();
    let routing = &source.routing;
    let scopes: Vec<Option<&str>> = (routing.routes.iter())
        .map(|r| Some(r.name.as_str()).filter(|n| routing.compiled(n)))
        .collect();
    let live: Vec<_> = routing.live_sets().collect();
    let wholes: Vec<Vec<&str>> = (live.iter())
        .map(|s| s.scopes.iter().map(String::as_str).collect())
        .collect();
    let (modules, routes, wholes) = read::load(pipeline.root(), &named, &scopes, &wholes)?;
    let instances: Vec<(&str, &str)> = (live.iter())
        .map(|s| (s.name.as_str(), s.of.as_str()))
        .collect();
    let declared = compile::declare(&symbols, &modules, &instances)?;
    let (plan, runtime) =
        compile::build(&symbols, declared, &modules, registered, &config.budgets)?;
    let image = Image {
        symbols,
        config,
        plan,
        runtime,
    };
    Ok((image, routes, wholes))
}
