use std::collections::BTreeMap;
use std::fmt::Write as _;

use serde_json::{Value, json};

use super::cycles::Cycle;
use super::dead::Dead;
use super::hotspots::Hotspot;
use super::layers;
use super::shallow::Shallow;

pub(super) struct Report {
    pub(super) repo: String,
    pub(super) commit: String,
    pub(super) base: Option<String>,
    pub(super) limit: usize,
    pub(super) cycles: Option<Vec<Cycle>>,
    pub(super) layers: Option<Vec<layers::Violation>>,
    pub(super) layers_configured: Option<usize>,
    pub(super) symbol_uses: Option<Vec<layers::SymbolUse>>,
    pub(super) forbid_configured: Option<usize>,
    pub(super) hotspots: Option<Vec<Hotspot>>,
    pub(super) shallow: Option<Vec<Shallow>>,
    pub(super) shallow_share: f64,
    pub(super) dead: Option<Vec<Dead>>,
    pub(super) violations: Option<Vec<String>>,
}

impl Report {
    pub(super) fn text(&self) -> String {
        let mut out = String::new();
        let _ = writeln!(
            out,
            "Orbit quality report for {} at {}",
            self.repo, self.commit
        );
        if let Some(cycles) = &self.cycles {
            let _ = writeln!(
                out,
                "\nDependency cycles between directories: {}",
                cycles.len()
            );
            for (n, cycle) in cycles.iter().take(self.limit).enumerate() {
                let _ = writeln!(
                    out,
                    "  {}. {} modules: {}",
                    n + 1,
                    cycle.modules.len(),
                    cycle.modules.join(", ")
                );
                for edge in cycle.edges.iter().take(self.limit) {
                    let _ = writeln!(
                        out,
                        "     {} -> {}  ({} refs)  e.g. {}",
                        edge.from, edge.to, edge.refs, edge.example
                    );
                }
                if cycle.edges.len() > self.limit {
                    let _ = writeln!(out, "     … {} more edges", cycle.edges.len() - self.limit);
                }
                if let Some(first) = cycle.moves.first() {
                    let names: Vec<&str> =
                        cycle.moves.iter().map(|m| m.definition.as_str()).collect();
                    let _ = writeln!(
                        out,
                        "     fix: move {} from {} into {}; only {} uses {}, so {} -> {} goes away",
                        names.join(", "),
                        first.from,
                        first.into,
                        first.into,
                        if names.len() == 1 { "it" } else { "them" },
                        first.into,
                        first.from
                    );
                }
            }
            if cycles.len() > self.limit {
                let _ = writeln!(out, "  … {} more cycles", cycles.len() - self.limit);
            }
            if !cycles.is_empty() {
                let _ = writeln!(
                    out,
                    "  Edges are listed fewest references first: those are the cheapest to cut."
                );
            }
        }
        if let Some(found) = &self.layers {
            let rules = self.layers_configured.unwrap_or(0);
            let _ = writeln!(
                out,
                "\nLayer violations ({rules} rules in {}): {}",
                layers::CONFIG_PATH,
                found.len()
            );
            let mut by_rule: BTreeMap<&str, Vec<&layers::Violation>> = BTreeMap::new();
            for v in found {
                by_rule.entry(v.rule.as_str()).or_default().push(v);
            }
            for (rule, list) in by_rule {
                let _ = writeln!(out, "  {rule}: {}", list.len());
                for v in list.iter().take(self.limit) {
                    let _ = writeln!(
                        out,
                        "     {} -> {}  ({} refs)  e.g. {}",
                        v.from, v.to, v.refs, v.example
                    );
                }
                if list.len() > self.limit {
                    let _ = writeln!(out, "     … {} more", list.len() - self.limit);
                }
            }
        }
        if let Some(found) = &self.symbol_uses {
            let rules = self.forbid_configured.unwrap_or(0);
            let _ = writeln!(
                out,
                "\nForbidden symbols ({rules} rules in {}): {}",
                layers::CONFIG_PATH,
                found.len()
            );
            let mut by_rule: BTreeMap<&str, Vec<&layers::SymbolUse>> = BTreeMap::new();
            for u in found {
                by_rule.entry(u.rule.as_str()).or_default().push(u);
            }
            for (rule, list) in by_rule {
                let _ = writeln!(out, "  {rule}: {}", list.len());
                for u in list.iter().take(self.limit) {
                    let _ = writeln!(out, "     {}:{}  {}", u.file, u.line, u.symbol);
                }
                if list.len() > self.limit {
                    let _ = writeln!(out, "     … {} more", list.len() - self.limit);
                }
            }
        }
        if let Some(hotspots) = &self.hotspots {
            let churn = hotspots.iter().any(|spot| spot.churn.is_some());
            let _ = writeln!(out, "\nCoupling hotspots (most callers from other files):");
            for spot in hotspots {
                let churn = match spot.churn {
                    Some(commits) => format!(", {commits} commits in 90 days"),
                    None => String::new(),
                };
                let _ = writeln!(
                    out,
                    "  {:>4} files  {:>5} callers  {}  [{}]  {}{churn}",
                    spot.files, spot.callers, spot.fqn, spot.kind, spot.loc
                );
            }
            if !churn && !hotspots.is_empty() {
                let _ = writeln!(
                    out,
                    "  (no churn: the checkout has under 2 commits in the last 90 days)"
                );
            }
        }
        if let Some(found) = &self.shallow {
            let _ = writeln!(
                out,
                "\nShallow modules (one caller uses {:.0}% or more of a module's functions and types): {}",
                self.shallow_share * 100.0,
                found.len()
            );
            for m in found.iter().take(self.limit) {
                let _ = writeln!(
                    out,
                    "  {} uses {} of {}'s {} ({:.0}%): {}",
                    m.caller,
                    m.used,
                    m.module,
                    m.surface,
                    m.used as f64 * 100.0 / m.surface as f64,
                    m.examples.join(", ")
                );
            }
            if found.len() > self.limit {
                let _ = writeln!(out, "  … {} more", found.len() - self.limit);
            }
        }
        if let Some(dead) = &self.dead {
            let _ = writeln!(
                out,
                "\nUnreferenced functions: {} (no edge in the graph and the name appears nowhere else)",
                dead.len()
            );
            for function in dead.iter().take(self.limit) {
                let _ = writeln!(out, "  {}  {}", function.fqn, function.loc);
            }
            if dead.len() > self.limit {
                let _ = writeln!(
                    out,
                    "  … {} more; pass --limit to see them",
                    dead.len() - self.limit
                );
            }
        }
        if let Some(violations) = &self.violations {
            if violations.is_empty() {
                let _ = writeln!(out, "\nGate: passed");
            } else {
                let _ = writeln!(
                    out,
                    "\nGate: failed ({} findings in changed code)",
                    violations.len()
                );
                for violation in violations {
                    let _ = writeln!(out, "  {violation}");
                }
            }
        }
        out
    }

    pub(super) fn json(&self) -> Value {
        json!({
            "repo": self.repo,
            "commit": self.commit,
            "base": self.base,
            "cycles": self.cycles.as_ref().map(|cycles| cycles.iter().map(|cycle| json!({
                "modules": cycle.modules,
                "moves": cycle.moves.iter().map(|m| json!({
                    "definition": m.definition, "from": m.from, "into": m.into,
                })).collect::<Vec<_>>(),
                "edges": cycle.edges.iter().map(|edge| json!({
                    "from": edge.from, "to": edge.to, "refs": edge.refs, "example": edge.example,
                })).collect::<Vec<_>>(),
            })).collect::<Vec<_>>()),
            "layers": self.layers.as_ref().map(|found| found.iter().map(|v| json!({
                "rule": v.rule, "from": v.from, "to": v.to, "refs": v.refs, "example": v.example,
            })).collect::<Vec<_>>()),
            "forbidden_symbols": self.symbol_uses.as_ref().map(|found| found.iter().map(|u| json!({
                "rule": u.rule, "file": u.file, "line": u.line, "symbol": u.symbol,
            })).collect::<Vec<_>>()),
            "hotspots": self.hotspots.as_ref().map(|spots| spots.iter().map(|spot| json!({
                "fqn": spot.fqn, "kind": spot.kind, "location": spot.loc,
                "callers": spot.callers, "caller_files": spot.files, "churn_90d": spot.churn,
            })).collect::<Vec<_>>()),
            "shallow": self.shallow.as_ref().map(|found| found.iter().map(|m| json!({
                "caller": m.caller, "module": m.module, "used": m.used,
                "surface": m.surface, "examples": m.examples,
            })).collect::<Vec<_>>()),
            "dead": self.dead.as_ref().map(|dead| dead.iter().map(|function| json!({
                "id": function.id, "fqn": function.fqn, "location": function.loc,
            })).collect::<Vec<_>>()),
            "gate": self.violations.as_ref().map(|violations| json!({
                "passed": violations.is_empty(), "violations": violations,
            })),
        })
    }
}
