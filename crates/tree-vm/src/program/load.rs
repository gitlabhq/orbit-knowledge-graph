use crate::base::error::Error;
use crate::program::Pipeline;
use crate::program::host::Registration;
use crate::program::image::Image;
use crate::sentinel::config::Config;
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
    modules: Vec<Registration>,
    config: Config,
) -> Result<(Image, Vec<usize>), Error> {
    let read = crate::syntax::read::read(source.pipeline, source.modules)?;
    let (program, of_source) = crate::syntax::read::compose(read, scopes)?;
    let declared = Pipeline::declare(&symbols, &program)?;
    let pipeline = Pipeline::build(&symbols, &declared, &program, modules)?;
    pipeline.validate(&declared)?;
    let image = Image {
        whole_rules: pipeline.settings.len() - 1,
        program_hash: hash(source, scopes),
        symbols,
        declared,
        config,
        pipeline,
    };
    Ok((image, of_source))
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
