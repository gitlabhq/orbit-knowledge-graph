use crate::base::error::Error;
use crate::program::Pipeline;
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

pub(crate) fn load(
    symbols: Symbols,
    source: &PipelineSource,
    scopes: &[(Option<&str>, bool)],
    registered: Vec<Registration>,
    config: Config,
) -> Result<(Image, Vec<(Vec<u32>, Vec<(Vec<u32>, usize)>)>), Error> {
    let pipeline = yaml::load("pipeline.yaml", source.pipeline)?;
    let docs = (source.modules.iter())
        .map(|&(path, text)| yaml::load(path, text).map_err(|e| e.context(format_args!("{path}"))))
        .collect::<Result<Vec<_>, _>>()?;
    let named: Vec<_> = (source.modules.iter().zip(&docs))
        .map(|(&(path, _), doc)| (path, doc.root()))
        .collect();
    let (modules, routes) = read::load(pipeline.root(), &named, scopes)?;
    let declared = Pipeline::declare(&symbols, &modules)?;
    let pipeline = Pipeline::build(&symbols, &declared, &modules, registered)?;
    pipeline.validate(&declared)?;
    let image = Image {
        whole_rules: pipeline.settings.len() - 1,
        program_hash: hash(source, scopes),
        symbols,
        declared,
        config,
        pipeline,
    };
    Ok((image, routes))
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
