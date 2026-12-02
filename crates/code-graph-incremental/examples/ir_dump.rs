use std::collections::BTreeSet;

use code_graph_incremental::{CodeGraph, language::Language};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out = std::path::PathBuf::from(std::env::args().nth(1).ok_or("usage: ir_dump OUTPUT_DIR")?);
    std::fs::create_dir_all(&out)?;
    let groups: BTreeSet<&str> = Language::all().map(Language::group).collect();
    for group in groups {
        let engine = CodeGraph::engine(group).build()?;
        std::fs::write(out.join(format!("{group}.txt")), engine.ir_dump())?;
    }
    Ok(())
}
