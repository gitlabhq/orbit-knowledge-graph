use std::io::{Read, Write};

use anyhow::Result;
use grep_matcher::Matcher;

use super::{NoMatches, Options, Output, term};

pub(super) fn is_piped() -> bool {
    #[cfg(unix)]
    {
        use std::os::fd::AsFd;
        use std::os::unix::fs::FileTypeExt;
        std::io::stdin()
            .as_fd()
            .try_clone_to_owned()
            .map(std::fs::File::from)
            .and_then(|file| file.metadata())
            .is_ok_and(|meta| meta.file_type().is_fifo() || meta.is_file())
    }
    #[cfg(not(unix))]
    {
        false
    }
}

pub(super) fn search(query: &str, options: &Options) -> Result<()> {
    let terms = term::parse_query(query, options.fixed)
        .ok_or_else(|| anyhow::anyhow!("no usable search terms in query: {query:?}"))?;
    let (_, matcher) = term::matcher_or_literal(terms, options)?;
    let mut input = String::new();
    std::io::stdin().read_to_string(&mut input)?;
    let mut out = std::io::stdout().lock();
    let mut matched = 0u64;
    for (index, line) in input.lines().enumerate() {
        if matcher.is_match(line.as_bytes())? == options.invert {
            continue;
        }
        if options.max_count.is_some_and(|max| matched >= max) {
            break;
        }
        matched += 1;
        if options.output != Output::Lines {
            continue;
        }
        let prefix = match options.line_number {
            true => format!("{}:", index + 1),
            false => String::new(),
        };
        match options.only_matching && !options.invert {
            true => matcher.find_iter(line.as_bytes(), |found| {
                writeln!(out, "{prefix}{}", &line[found.start()..found.end()]).is_ok()
            })?,
            false => writeln!(out, "{prefix}{line}")?,
        }
    }
    if options.output == Output::Count {
        writeln!(out, "{matched}")?;
    }
    match matched {
        0 => Err(NoMatches.into()),
        _ => Ok(()),
    }
}
