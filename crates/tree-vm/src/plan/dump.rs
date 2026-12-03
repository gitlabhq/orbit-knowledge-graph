use std::fmt::Write;

use crate::plan::{Link, Plan};

impl Plan {
    pub fn dump(&self) -> String {
        let mut out = String::new();
        for (at, node) in self.nodes.iter().enumerate() {
            let _ = write!(
                out,
                "#{at} {:?} {} reads {:?} writes {:?}",
                node.op, node.name, node.reads, node.writes
            );
            for e in self.edges.iter().filter(|e| e.from as usize == at) {
                match e.kind {
                    Link::Then => _ = write!(out, " then:#{}", e.to),
                    Link::LoopBack { watch, cap } => {
                        _ = write!(out, " loop_back:#{} {watch:?} cap {cap}", e.to)
                    }
                }
            }
            out.push('\n');
        }
        out
    }
}
