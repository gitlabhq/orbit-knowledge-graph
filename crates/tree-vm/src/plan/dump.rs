use std::fmt::Write;

use crate::plan::Plan;

impl Plan {
    pub fn dump(&self) -> String {
        let mut out = String::new();
        for (at, node) in self.nodes.iter().enumerate() {
            let _ = writeln!(
                out,
                "#{at} {:?} {} reads {:?} writes {:?}",
                node.op, node.name, node.reads, node.writes
            );
        }
        for scc in self.sccs.iter().filter(|s| s.cyclic) {
            let _ = writeln!(
                out,
                "scc #{}..#{} cap {}",
                scc.nodes.start, scc.nodes.end, self.passes
            );
        }
        out
    }
}
