use std::fmt::Write;

use crate::plan::{At, Plan};

impl Plan {
    pub fn dump(&self) -> String {
        let mut out = String::new();
        let mut roots: Vec<At> = vec![self.root];
        let mut child = vec![false; self.nodes.len()];
        for node in &self.nodes {
            for &c in &node.children {
                child[c as usize] = true;
            }
        }
        roots.extend(
            (0..self.nodes.len() as At).filter(|&at| at != self.root && !child[at as usize]),
        );
        for at in roots {
            self.dump_node(&mut out, at, 0);
        }
        out
    }

    fn dump_node(&self, out: &mut String, at: At, depth: usize) {
        let node = self.node(at);
        let kind = format!("{:?}", node.kind()).to_lowercase();
        let _ = write!(
            out,
            "{:indent$}#{at} {kind} {}",
            "",
            node.name,
            indent = depth * 2
        );
        if let Some(again) = node.again {
            let _ = write!(out, " again {again:?}");
        }
        for &(from, link, to) in &self.edges {
            if from == at {
                let _ = write!(out, " {}:#{to}", format!("{link:?}").to_lowercase());
            }
        }
        out.push('\n');
        for &c in &node.children {
            self.dump_node(out, c, depth + 1);
        }
    }
}
