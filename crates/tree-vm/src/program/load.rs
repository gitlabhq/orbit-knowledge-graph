use crate::base::error::Error;
use crate::program::compile;
use crate::program::host::Registration;
use crate::program::image::Image;
use crate::sentinel::config::Config;
use crate::syntax::{read, yaml};
use crate::tree::symbols::Symbols;

#[derive(Clone, Copy)]
pub struct PipelineSource {
    pub pipeline: &'static str,
    pub modules: &'static [(&'static str, &'static str)],
}

pub(crate) type Routes = Vec<(Vec<u32>, Vec<(Vec<u32>, usize)>)>;

pub(crate) fn load(
    symbols: Symbols,
    source: &PipelineSource,
    scopes: &[(Option<&str>, bool)],
    registered: Vec<Registration>,
    config: Config,
) -> Result<(Image, Routes), Error> {
    let pipeline = yaml::load("pipeline.yaml", source.pipeline)?;
    let docs = (source.modules.iter())
        .map(|&(path, text)| yaml::load(path, text).map_err(|e| e.context(format_args!("{path}"))))
        .collect::<Result<Vec<_>, _>>()?;
    let named: Vec<_> = (source.modules.iter().zip(&docs))
        .map(|(&(path, _), doc)| (path, doc.root()))
        .collect();
    let (modules, routes) = read::load(pipeline.root(), &named, scopes)?;
    let declared = compile::declare(&symbols, &modules)?;
    let (pipeline, plan) = compile::build(&symbols, &declared, &modules, registered)?;
    let image = Image {
        whole_rules: pipeline.settings.len() - 1,
        symbols,
        declared,
        config,
        pipeline,
        plan,
    };
    Ok((image, routes))
}
