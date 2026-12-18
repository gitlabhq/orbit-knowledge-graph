use std::cell::OnceCell;

use petgraph::graph::NodeIndex;
use petgraph::visit::EdgeRef;
use rustc_hash::{FxHashMap, FxHashSet};

use super::graph::{CodeGraph, DefId};
use super::rules::ImportStrategy;
use super::state::ScratchBuf;
use crate::v2::types::{EdgeKind, ImportBindingKind};

#[derive(Debug, Clone)]
pub struct ResolveSettings {
    pub per_file_timeout: Option<std::time::Duration>,
    pub max_chain_depth: usize,
    pub chain_fallback: bool,
    pub compound_key_recovery: bool,
    pub implicit_scope_on_base: bool,
    pub global_name_max_results: usize,
    pub same_directory_scope: bool,
}

impl Default for ResolveSettings {
    fn default() -> Self {
        Self {
            per_file_timeout: None,
            max_chain_depth: 10,
            chain_fallback: true,
            compound_key_recovery: true,
            implicit_scope_on_base: true,
            global_name_max_results: 5,
            same_directory_scope: false,
        }
    }
}

fn top_level_fqns<'g>(graph: &'g CodeGraph, defs: &[DefId]) -> impl Iterator<Item = &'g str> {
    defs.iter()
        .map(|def_id| &graph.defs[def_id.0 as usize])
        .filter(|def| def.is_top_level)
        .map(|def| graph.str(def.fqn))
}

fn scope_prefixes<'g>(graph: &'g CodeGraph, defs: &[DefId], sep: &'g str) -> Vec<&'g str> {
    let scopes = defs.iter().flat_map(|def_id| {
        crate::utils::fqn_scopes(graph.str(graph.defs[def_id.0 as usize].fqn), sep)
    });
    top_level_fqns(graph, defs).chain(scopes).collect()
}

fn package_prefixes<'g>(graph: &'g CodeGraph, defs: &[DefId], sep: &'g str) -> Vec<&'g str> {
    top_level_fqns(graph, defs)
        .filter_map(|fqn| fqn.rfind(sep).map(|pos| &fqn[..pos]))
        .collect()
}

fn unique_in_order(mut prefixes: Vec<&str>) -> Vec<&str> {
    let mut seen = FxHashSet::default();
    prefixes.retain(|prefix| seen.insert(*prefix));
    prefixes
}

fn sorted_unique(mut prefixes: Vec<&str>) -> Vec<&str> {
    prefixes.sort_unstable();
    prefixes.dedup();
    prefixes
}

pub(crate) struct FilePrefixes<'g> {
    own_scopes: Vec<&'g str>,
    called_scopes: Vec<&'g str>,
    own_packages: Vec<&'g str>,
    called_packages: Vec<&'g str>,
}

impl<'g> FilePrefixes<'g> {
    fn collect(graph: &'g CodeGraph, file_node: NodeIndex, sep: &'g str) -> Self {
        let mut own = Vec::new();
        let mut called = Vec::new();
        for edge in graph
            .graph
            .edges_directed(file_node, petgraph::Direction::Outgoing)
        {
            let Some(def_id) = graph.graph[edge.target()].def_id() else {
                continue;
            };
            if edge.weight().relationship.edge_kind == EdgeKind::Defines {
                own.push(def_id);
            } else {
                called.push(def_id);
            }
        }
        Self {
            own_scopes: unique_in_order(scope_prefixes(graph, &own, sep)),
            called_scopes: sorted_unique(scope_prefixes(graph, &called, sep)),
            own_packages: unique_in_order(package_prefixes(graph, &own, sep)),
            called_packages: sorted_unique(package_prefixes(graph, &called, sep)),
        }
    }
}

pub(crate) fn dir_of(path: &str) -> &str {
    match path.rfind('/') {
        Some(i) => &path[..i],
        None => "",
    }
}

pub(crate) struct ImportResolver<'a, 'g> {
    pub graph: &'g CodeGraph,
    pub file_node: NodeIndex,
    pub import_map: &'a FxHashMap<String, Vec<NodeIndex>>,
    pub scratch: &'a mut ScratchBuf,
    pub settings: &'a ResolveSettings,
    pub include_index: Option<&'a super::graph::IncludeIndex>,
    pub include_reachable: &'a mut Option<rustc_hash::FxHashSet<String>>,
    pub file_prefixes: &'a OnceCell<FilePrefixes<'g>>,
    pub reexport_index: Option<&'a super::graph::ReexportIndex>,
    pub import_directories: Option<&'a super::graph::ImportDirectoryIndex>,
}

impl<'a, 'g> ImportResolver<'a, 'g> {
    #[inline]
    fn sep(&self) -> &'static str {
        self.graph
            .rules
            .as_ref()
            .map(|r| r.fqn_separator)
            .unwrap_or(".")
    }

    pub fn apply_strategies(
        &mut self,
        strategies: &[ImportStrategy],
        name: &str,
    ) -> Vec<NodeIndex> {
        for strategy in strategies {
            let candidates = match strategy {
                ImportStrategy::ScopeFqnWalk => self.scope_fqn_walk(name),
                ImportStrategy::ExplicitImport => self.explicit_import(name),
                ImportStrategy::WildcardImport => self.wildcard_import(name),
                ImportStrategy::SamePackage => self.same_package(name),
                ImportStrategy::SameFile => self.same_file(name),
                ImportStrategy::FilePath => vec![],
                ImportStrategy::GlobalName => self.global_name(name),
                ImportStrategy::IncludeGraph => self.include_graph(name),
            };
            if !candidates.is_empty() {
                return candidates;
            }
        }
        vec![]
    }

    pub fn resolve_import(&mut self, import_idx: NodeIndex) -> Vec<NodeIndex> {
        let import = self.graph.import(import_idx);
        if matches!(import.binding_kind, ImportBindingKind::SideEffect) || import.wildcard {
            return vec![];
        }

        let symbol_name = import
            .name
            .or(import.alias)
            .map(|id| self.graph.str(id))
            .unwrap_or("");

        let sep = self.sep();
        let imp_path = self.graph.str(import.path);
        if symbol_name.is_empty() {
            if imp_path.is_empty() {
                return vec![];
            }
            let by_path = self.graph.lookup_fqn(imp_path);
            return by_path.to_vec();
        }

        let key = if imp_path.is_empty() {
            self.scratch.clear();
            self.scratch.push_str(symbol_name);
            self.scratch.as_str()
        } else {
            self.scratch
                .set_fmt(format_args!("{imp_path}{sep}{symbol_name}"))
        };
        let by_fqn = self.graph.lookup_fqn(key);
        if !by_fqn.is_empty() {
            return by_fqn.to_vec();
        }

        if !imp_path.is_empty() {
            let by_path = self.graph.lookup_fqn(imp_path);
            if !by_path.is_empty() {
                return by_path.to_vec();
            }
        }

        if let Some(reexport) = self.reexport_index
            && !imp_path.is_empty()
        {
            let resolved = self.follow_reexport(reexport, imp_path, symbol_name);
            if !resolved.is_empty() {
                return resolved;
            }
        }
        vec![]
    }

    fn follow_reexport(
        &self,
        reexport: &super::graph::ReexportIndex,
        module: &str,
        name: &str,
    ) -> Vec<NodeIndex> {
        const MAX_REEXPORT_DEPTH: usize = 16;
        let sep = self.sep();
        let mut visited: rustc_hash::FxHashSet<(String, String)> = rustc_hash::FxHashSet::default();
        let mut stack = vec![(module.to_string(), name.to_string(), 0usize)];
        let mut out: Vec<NodeIndex> = Vec::new();
        while let Some((module, name, depth)) = stack.pop() {
            if depth > MAX_REEXPORT_DEPTH || !visited.insert((module.clone(), name.clone())) {
                continue;
            }
            let next: Vec<(String, String)> = match reexport.named(&module, &name) {
                Some((m, n)) => vec![(m.to_string(), n.to_string())],
                None => reexport
                    .wildcard_sources(&module)
                    .iter()
                    .map(|m| (m.clone(), name.clone()))
                    .collect(),
            };
            for (m, n) in next {
                let key = format!("{m}{sep}{n}");
                let found = self.graph.lookup_fqn(&key);
                if found.is_empty() {
                    stack.push((m, n, depth + 1));
                } else {
                    out.extend(found.to_vec());
                }
            }
        }
        out.sort_unstable();
        out.dedup();
        if out.len() == 1 { out } else { Vec::new() }
    }

    fn scope_fqn_walk(&mut self, name: &str) -> Vec<NodeIndex> {
        let prefixes = self.file_prefixes();
        let own_match = self.first_match(&prefixes.own_scopes, name);
        if !own_match.is_empty() {
            return own_match;
        }
        self.unambiguous_match(&prefixes.called_scopes, name)
    }

    fn explicit_import(&self, name: &str) -> Vec<NodeIndex> {
        self.import_map.get(name).cloned().unwrap_or_default()
    }

    fn wildcard_import(&mut self, name: &str) -> Vec<NodeIndex> {
        let sep = self.sep();
        for neighbor in self
            .graph
            .graph
            .neighbors_directed(self.file_node, petgraph::Direction::Outgoing)
        {
            if let Some(import_id) = self.graph.graph[neighbor].import_id()
                && let imp = &self.graph.imports[import_id.0 as usize]
                && imp.wildcard
            {
                let path = self.graph.str(imp.path);
                if let Some(directory) = self.import_directories.and_then(|d| d.directory(path)) {
                    let matches = self.graph.lookup_top_level_in_directory(directory, name);
                    if !matches.is_empty() {
                        return matches;
                    }
                    continue;
                }
                let key = self.scratch.set_fmt(format_args!("{path}{sep}{name}"));
                let matches = self.graph.lookup_fqn(key);
                if !matches.is_empty() {
                    return matches.to_vec();
                }
            }
        }
        vec![]
    }

    fn same_package(&mut self, name: &str) -> Vec<NodeIndex> {
        let prefixes = self.file_prefixes();
        let own_match = self.first_match(&prefixes.own_packages, name);
        if !own_match.is_empty() {
            return own_match;
        }
        self.unambiguous_match(&prefixes.called_packages, name)
    }

    fn file_prefixes(&self) -> &'a FilePrefixes<'g> {
        let (graph, file_node, sep) = (self.graph, self.file_node, self.sep());
        self.file_prefixes
            .get_or_init(|| FilePrefixes::collect(graph, file_node, sep))
    }

    fn lookup_scoped(&mut self, prefix: &str, name: &str) -> &'g [NodeIndex] {
        let (graph, sep) = (self.graph, self.sep());
        self.scratch.clear();
        self.scratch.push_str(prefix);
        self.scratch.push_str(sep);
        self.scratch.push_str(name);
        graph.lookup_fqn(self.scratch.as_str())
    }

    fn first_match(&mut self, prefixes: &[&str], name: &str) -> Vec<NodeIndex> {
        for prefix in prefixes {
            let matches = self.lookup_scoped(prefix, name);
            if !matches.is_empty() {
                return matches.to_vec();
            }
        }
        vec![]
    }

    fn unambiguous_match(&mut self, prefixes: &[&str], name: &str) -> Vec<NodeIndex> {
        let mut found: Option<&[NodeIndex]> = None;
        for prefix in prefixes {
            let matches = self.lookup_scoped(prefix, name);
            if matches.is_empty() {
                continue;
            }
            match found {
                None => found = Some(matches),
                Some(previous) if previous != matches => return vec![],
                Some(_) => {}
            }
        }
        found.map(<[NodeIndex]>::to_vec).unwrap_or_default()
    }

    pub fn global_name(&self, name: &str) -> Vec<NodeIndex> {
        let max_results = self.settings.global_name_max_results;
        let results: Vec<NodeIndex> = self
            .graph
            .lookup_name(name)
            .iter()
            .copied()
            .filter(|&idx| {
                self.graph.graph[idx].def_id().is_some_and(|d| {
                    let def = &self.graph.defs[d.0 as usize];
                    if !def.is_top_level {
                        return false;
                    }
                    if !def.kind.is_type_container() {
                        self.graph.str(def.fqn) != name
                    } else {
                        true
                    }
                })
            })
            .collect();
        if results.len() > max_results {
            return vec![];
        }
        results
    }

    fn include_graph(&mut self, name: &str) -> Vec<NodeIndex> {
        let Some(idx) = self.include_index else {
            return Vec::new();
        };

        if self.include_reachable.is_none() {
            const SOURCE_EXTENSIONS: &[&str] = &[".c", ".cc", ".cpp", ".cxx", ".m"];
            const MAX_REACHABLE: usize = 512;
            let self_path = self.graph.graph[self.file_node].path().to_string();
            let mut visited: rustc_hash::FxHashSet<String> = rustc_hash::FxHashSet::default();
            visited.insert(self_path.clone());
            let mut queue = std::collections::VecDeque::new();
            queue.push_back(self_path);
            let mut reachable = Vec::new();
            let empty = Vec::new();

            while let Some(current) = queue.pop_front() {
                if reachable.len() >= MAX_REACHABLE {
                    break;
                }
                for inc in idx.include_map.get(&current).unwrap_or(&empty) {
                    if let Some(matched) = idx.suffix_map.get(inc.as_str()) {
                        for &file_idx in matched {
                            let path = &idx.path_by_idx[&file_idx];
                            if visited.insert(path.clone()) {
                                reachable.push(file_idx);
                                queue.push_back(path.clone());
                            }
                        }
                    }
                    if let Some(stem) = inc
                        .strip_suffix(".h")
                        .or_else(|| inc.strip_suffix(".hpp"))
                        .or_else(|| inc.strip_suffix(".hh"))
                        .or_else(|| inc.strip_suffix(".hxx"))
                    {
                        for ext in SOURCE_EXTENSIONS {
                            let paired = format!("{stem}{ext}");
                            if let Some(src_idxs) = idx.suffix_map.get(&paired) {
                                for &src_idx in src_idxs {
                                    let src_path = &idx.path_by_idx[&src_idx];
                                    if visited.insert(src_path.clone()) {
                                        reachable.push(src_idx);
                                    }
                                }
                            }
                        }
                    }
                }
            }
            *self.include_reachable = Some(
                reachable
                    .iter()
                    .map(|&fi| idx.path_by_idx[&fi].clone())
                    .collect(),
            );
        }

        let reachable = self.include_reachable.as_ref().unwrap();
        self.graph
            .lookup_name(name)
            .iter()
            .copied()
            .filter(|&i| reachable.contains(self.graph.graph[i].path()))
            .collect()
    }

    fn same_file(&self, name: &str) -> Vec<NodeIndex> {
        let file_path = self.graph.graph[self.file_node].path();

        let by_fqn: Vec<NodeIndex> = self
            .graph
            .lookup_fqn(name)
            .iter()
            .copied()
            .filter(|&idx| self.graph.def_in_file(idx, file_path))
            .collect();
        if !by_fqn.is_empty() {
            return by_fqn;
        }

        self.graph
            .lookup_name(name)
            .iter()
            .copied()
            .filter(|&idx| self.graph.def_in_file(idx, file_path))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::dir_of;

    #[test]
    fn dir_of_nested_path() {
        assert_eq!(dir_of("modules/vpc/main.tf"), "modules/vpc");
    }

    #[test]
    fn dir_of_root_file() {
        assert_eq!(dir_of("main.tf"), "");
    }

    #[test]
    fn dir_of_empty() {
        assert_eq!(dir_of(""), "");
    }

    #[test]
    fn dir_of_trailing_slash() {
        assert_eq!(dir_of("a/b/"), "a/b");
    }
}
