fn main() -> Result<(), Box<dyn std::error::Error>> {
    let out = std::path::PathBuf::from(std::env::args().nth(1).ok_or("usage: ir_dump OUTPUT_DIR")?);
    std::fs::create_dir_all(&out)?;
    let engine = code_graph_incremental::engine(&[]).build()?;
    std::fs::write(out.join("plan.txt"), engine.plan())?;
    Ok(())
}
