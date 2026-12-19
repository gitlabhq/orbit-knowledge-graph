use std::hash::{Hash, Hasher};
use std::path::Path;
use std::sync::Arc;

use crate::trace_event;
use crate::v2::config::Language;
use crate::v2::error::FileReason;
use crate::v2::types::{
    CanonicalDefinition, CanonicalDirectory, CanonicalFile, CanonicalImport, EdgeKind, LinkTarget,
    NodeKind, Range, Relationship, containment_relationship,
};
use orbit_arrow::{AsRecordBatch, BatchBuilder, ColumnSpec, ColumnType};
use orbit_utils::fs_walk::FileInventory;
use orbit_utils::markdown::FRONT_MATTER_FIELDS;

fn common_prefix_len(a: &str, b: &str) -> usize {
    a.bytes().zip(b.bytes()).take_while(|(x, y)| x == y).count()
}

use petgraph::graph::{DiGraph, EdgeIndex, NodeIndex};
use petgraph::visit::{Bfs, EdgeFiltered, EdgeRef, VisitMap, Visitable};
use rustc_hash::{FxHashMap, FxHashSet, FxHasher};
use smallvec::SmallVec;
use std::collections::VecDeque;

use super::imports::dir_of;
use super::state::{DefinitionRangeIndex, GraphDef, GraphImport, GraphIndexes, StrId, StringPool};

fn dir_components(dir: &str) -> impl DoubleEndedIterator<Item = &str> {
    dir.split('/').filter(|component| !component.is_empty())
}

fn shared_suffix_len(a: &str, b: &str) -> usize {
    dir_components(a)
        .rev()
        .zip(dir_components(b).rev())
        .take_while(|(x, y)| x == y)
        .count()
}

fn contained_root_depth(dir: &str, suffix_len: usize, from_dir: &str) -> Option<usize> {
    let root_len = dir_components(dir).count() - suffix_len;
    let contains_caller = dir_components(dir)
        .take(root_len)
        .eq(dir_components(from_dir).take(root_len));
    contains_caller.then_some(root_len)
}

#[derive(Debug, Clone)]
pub enum GraphNode {
    Directory(Box<CanonicalDirectory>),
    File(Box<CanonicalFile>),
    Definition { file_path: Arc<str>, id: DefId },
    Import { file_path: Arc<str>, id: ImportId },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DefId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ImportId(pub u32);

impl GraphNode {
    pub fn path(&self) -> &str {
        match self {
            GraphNode::Directory(d) => &d.path,
            GraphNode::File(f) => &f.path,
            GraphNode::Definition { file_path, .. } => file_path,
            GraphNode::Import { file_path, .. } => file_path,
        }
    }

    pub fn as_directory(&self) -> Option<&CanonicalDirectory> {
        match self {
            GraphNode::Directory(d) => Some(d.as_ref()),
            _ => None,
        }
    }

    pub fn as_file(&self) -> Option<&CanonicalFile> {
        match self {
            GraphNode::File(f) => Some(f.as_ref()),
            _ => None,
        }
    }

    pub fn def_id(&self) -> Option<DefId> {
        match self {
            GraphNode::Definition { id, .. } => Some(*id),
            _ => None,
        }
    }

    pub fn import_id(&self) -> Option<ImportId> {
        match self {
            GraphNode::Import { id, .. } => Some(*id),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct GraphEdge {
    pub relationship: Relationship,
}

impl GraphEdge {
    pub fn structural(edge_kind: EdgeKind, source: NodeKind, target: NodeKind) -> Self {
        Self {
            relationship: Relationship {
                edge_kind,
                source_node: source,
                target_node: target,
                source_def_kind: None,
                target_def_kind: None,
            },
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GraphOutput {
    Complete,
    ParsedOnly,
}

impl GraphOutput {
    pub fn writes_repository_structure(self) -> bool {
        matches!(self, Self::Complete)
    }
}

#[derive(Default)]
pub struct IncludeIndex {
    pub include_map: rustc_hash::FxHashMap<String, Vec<String>>,
    pub suffix_map: rustc_hash::FxHashMap<String, Vec<NodeIndex>>,
    pub path_by_idx: rustc_hash::FxHashMap<NodeIndex, String>,
}

impl IncludeIndex {
    pub fn build(graph: &CodeGraph) -> Self {
        let mut idx = Self::default();

        for (_node_idx, fp, imp) in graph.imports_iter() {
            let raw = graph.strings.get(imp.path);
            let cleaned = raw.trim_matches('"').trim_matches('<').trim_matches('>');
            let normalized = cleaned.trim_start_matches("../").trim_start_matches("./");
            idx.include_map
                .entry(fp.as_ref().to_string())
                .or_default()
                .push(normalized.to_string());
        }

        for (file_idx, file) in graph.files() {
            let path: &str = &file.path;
            idx.path_by_idx.insert(file_idx, path.to_string());
            let mut start = 0;
            loop {
                idx.suffix_map
                    .entry(path[start..].to_string())
                    .or_default()
                    .push(file_idx);
                match path[start..].find('/') {
                    Some(pos) => start += pos + 1,
                    None => break,
                }
            }
        }

        idx
    }

    pub fn is_empty(&self) -> bool {
        self.include_map.is_empty()
    }
}

#[derive(Default)]
pub struct ReexportIndex {
    named: rustc_hash::FxHashMap<String, rustc_hash::FxHashMap<String, (String, String)>>,
    wildcard: rustc_hash::FxHashMap<String, Vec<String>>,
}

impl ReexportIndex {
    pub fn add_named(
        &mut self,
        module: String,
        bound: String,
        target_module: String,
        target_name: String,
    ) {
        self.named
            .entry(module)
            .or_default()
            .insert(bound, (target_module, target_name));
    }

    pub fn add_wildcard(&mut self, module: String, source_module: String) {
        self.wildcard.entry(module).or_default().push(source_module);
    }

    pub fn named(&self, module: &str, name: &str) -> Option<(&str, &str)> {
        self.named
            .get(module)
            .and_then(|names| names.get(name))
            .map(|(module, name)| (module.as_str(), name.as_str()))
    }

    pub fn wildcard_sources(&self, module: &str) -> &[String] {
        self.wildcard.get(module).map_or(&[], Vec::as_slice)
    }
}

#[derive(Default)]
pub struct ImportDirectoryIndex {
    by_import_path: rustc_hash::FxHashMap<String, String>,
}

impl ImportDirectoryIndex {
    pub fn insert(&mut self, import_path: String, directory: String) {
        self.by_import_path.insert(import_path, directory);
    }

    pub fn directory(&self, import_path: &str) -> Option<&str> {
        self.by_import_path.get(import_path).map(String::as_str)
    }

    pub fn is_empty(&self) -> bool {
        self.by_import_path.is_empty()
    }
}

pub struct CodeGraph {
    pub graph: DiGraph<GraphNode, GraphEdge>,
    pub defs: Vec<GraphDef>,
    pub imports: Vec<GraphImport>,
    pub strings: StringPool,
    pub indexes: GraphIndexes,
    pub root_path: String,
    pub output: GraphOutput,
    pub rules: Option<std::sync::Arc<super::rules::ResolutionRules>>,
}

pub struct NodeTags {
    sets: Vec<Vec<String>>,
    by_node: Vec<u32>,
}

impl NodeTags {
    #[inline]
    pub fn get(&self, idx: NodeIndex) -> &[String] {
        &self.sets[self.by_node[idx.index()] as usize]
    }
}

impl CodeGraph {
    pub fn new() -> Self {
        Self {
            graph: DiGraph::new(),
            defs: Vec::new(),
            imports: Vec::new(),
            strings: StringPool::new(),
            indexes: GraphIndexes::new(),
            root_path: String::new(),
            output: GraphOutput::Complete,
            rules: None,
        }
    }

    pub fn new_with_root(root_path: String) -> Self {
        Self {
            root_path,
            ..Self::new()
        }
    }

    pub fn with_rules(mut self, rules: std::sync::Arc<super::rules::ResolutionRules>) -> Self {
        self.rules = Some(rules);
        self
    }

    pub fn mark_parsed_only(&mut self) {
        self.output = GraphOutput::ParsedOnly;
    }

    #[inline]
    pub fn sep(&self) -> &str {
        self.rules.as_ref().map(|r| r.fqn_separator).unwrap_or(".")
    }

    #[inline]
    pub fn str(&self, id: StrId) -> &str {
        self.strings.get(id)
    }

    pub fn reserve_for(&mut self, files: usize, definitions: usize, imports: usize) {
        self.graph.reserve_exact_nodes(
            (files + definitions + imports).saturating_sub(self.graph.node_count()),
        );
        self.defs.reserve_exact(definitions);
        self.imports.reserve_exact(imports);
    }

    pub fn release_resolution_state(&mut self) {
        self.indexes.drop_resolution_indexes();
        self.strings.seal();
        self.graph.shrink_to_fit_nodes();
        self.graph.shrink_to_fit_edges();
    }

    pub fn release_node_payloads(&mut self) {
        self.defs = Vec::new();
        self.imports = Vec::new();
        self.strings = StringPool::new();
    }

    pub fn add_file(
        &mut self,
        path: &str,
        extension: &str,
        language: Language,
        file_size: u64,
        definitions: &[CanonicalDefinition],
        imports: &[CanonicalImport],
    ) -> (NodeIndex, Vec<NodeIndex>, Vec<NodeIndex>) {
        self.add_file_with_language(
            path,
            extension,
            Some(language),
            file_size,
            definitions,
            imports,
            crate::v2::error::FileReason::None,
        )
    }

    pub fn add_unparsed_file(
        &mut self,
        path: &str,
        language: Option<Language>,
        file_size: u64,
        reason: crate::v2::error::FileReason,
    ) -> NodeIndex {
        let extension = Path::new(path)
            .extension()
            .and_then(|ext| ext.to_str())
            .unwrap_or_default()
            .to_string();
        let (file_node, _, _) =
            self.add_file_with_language(path, &extension, language, file_size, &[], &[], reason);
        file_node
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "internal method assembling a file node from its constituent parts; grouping into a struct would obscure the call sites that pass subsets"
    )]
    fn add_file_with_language(
        &mut self,
        path: &str,
        extension: &str,
        language: Option<Language>,
        file_size: u64,
        definitions: &[CanonicalDefinition],
        imports: &[CanonicalImport],
        reason: crate::v2::error::FileReason,
    ) -> (NodeIndex, Vec<NodeIndex>, Vec<NodeIndex>) {
        let relative_path = self.relative_path(path);
        let file_path: Arc<str> = Arc::from(relative_path.as_str());

        let file_name = Path::new(&relative_path)
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_default();

        let file_node = self.graph.add_node(GraphNode::File(Box::new(CanonicalFile {
            path: relative_path.clone(),
            name: file_name,
            extension: extension.to_string(),
            language,
            size: file_size,
            reason,
        })));
        if let Some(fi) = &mut self.indexes.file_index {
            fi.insert(relative_path.clone(), file_node);
        }

        if let Some(dir_idx) = self.ensure_directory_chain(&relative_path) {
            self.graph.add_edge(
                dir_idx,
                file_node,
                GraphEdge::structural(EdgeKind::Contains, NodeKind::Directory, NodeKind::File),
            );
        }

        let def_base = self.defs.len() as u32;
        let mut def_nodes = Vec::with_capacity(definitions.len());
        let mut definition_ranges = Vec::with_capacity(definitions.len());

        let graph_defs: Vec<GraphDef> = definitions
            .iter()
            .map(|d| GraphDef::from_canonical(d, &mut self.strings))
            .collect();

        for (i, gdef) in graph_defs.iter().enumerate() {
            let id = DefId(def_base + i as u32);
            let def_node = self.graph.add_node(GraphNode::Definition {
                file_path: file_path.clone(),
                id,
            });
            def_nodes.push(def_node);

            self.indexes.by_fqn.insert(gdef.fqn, def_node);
            self.indexes.by_name.insert(gdef.name, def_node);

            if let Some(parent_fqn) = definitions[i].fqn.parent() {
                let parent_id = self.strings.alloc(parent_fqn);
                self.indexes.nested.insert(parent_id, gdef.name, def_node);
            }
            definition_ranges.push((gdef.range, def_node));

            self.graph.add_edge(
                file_node,
                def_node,
                GraphEdge::structural(EdgeKind::Defines, NodeKind::File, NodeKind::Definition),
            );
        }

        self.indexes.definition_ranges.insert(
            relative_path.clone(),
            DefinitionRangeIndex::from_ranges(definition_ranges),
        );

        let mut defs_by_fqn: FxHashMap<&str, SmallVec<[usize; 1]>> = FxHashMap::default();
        for (i, definition) in definitions.iter().enumerate() {
            defs_by_fqn
                .entry(definition.fqn.as_str())
                .or_default()
                .push(i);
        }
        for (i, definition) in definitions.iter().enumerate() {
            let Some(parents) = definition
                .fqn
                .parent()
                .and_then(|parent_fqn| defs_by_fqn.get(parent_fqn))
            else {
                continue;
            };
            for &j in parents {
                if j != i
                    && let Some(rel) =
                        containment_relationship(graph_defs[j].kind, graph_defs[i].kind)
                {
                    self.graph.add_edge(
                        def_nodes[j],
                        def_nodes[i],
                        GraphEdge { relationship: rel },
                    );
                    break;
                }
            }
        }

        self.defs.extend(graph_defs);

        let mut import_nodes = Vec::with_capacity(imports.len());
        let import_base = self.imports.len() as u32;
        let graph_imports: Vec<GraphImport> = imports
            .iter()
            .map(|imp| GraphImport::from_canonical(imp, &mut self.strings))
            .collect();

        for (i, _) in graph_imports.iter().enumerate() {
            let id = ImportId(import_base + i as u32);
            let imp_node = self.graph.add_node(GraphNode::Import {
                file_path: file_path.clone(),
                id,
            });
            import_nodes.push(imp_node);
            self.graph.add_edge(
                file_node,
                imp_node,
                GraphEdge::structural(EdgeKind::Imports, NodeKind::File, NodeKind::ImportedSymbol),
            );
        }
        self.imports.extend(graph_imports);

        (file_node, def_nodes, import_nodes)
    }

    pub fn drop_construction_indexes(&mut self) {
        self.indexes.drop_construction_indexes();
    }

    pub fn link_anchors(
        &mut self,
        sources: Vec<(NodeIndex, Vec<SectionLinkTarget>)>,
        anchors: &FxHashMap<String, FxHashMap<String, NodeIndex>>,
        inventory: Option<&InventoryFiles>,
    ) -> Vec<PendingFileLink> {
        let mut seen = FxHashSet::default();
        let mut file_links = Vec::new();
        let mut section_file_links = Vec::new();
        for (file_node, targets) in sources {
            for (section, target) in targets {
                let definition = target.anchor.as_ref().and_then(|anchor| {
                    anchors
                        .get(&target.path)
                        .and_then(|by_anchor| by_anchor.get(anchor))
                });
                let Some(&definition) = definition else {
                    if let Some(section) = section
                        && inventory.is_some_and(|files| files.entries.contains(&target.path))
                    {
                        section_file_links.push((section, target.path.clone()));
                    }
                    file_links.push(PendingFileLink {
                        source: self.graph[file_node].path().to_string(),
                        target: target.path,
                    });
                    continue;
                };
                let link_sources = std::iter::once((file_node, NodeKind::File))
                    .chain(section.map(|section| (section, NodeKind::Definition)));
                for (source, source_kind) in link_sources {
                    if seen.insert((source, definition)) {
                        self.graph.add_edge(
                            source,
                            definition,
                            GraphEdge::structural(
                                EdgeKind::Imports,
                                source_kind,
                                NodeKind::Definition,
                            ),
                        );
                    }
                }
            }
        }
        if let Some(inventory) = inventory {
            self.link_sections_to_files(section_file_links, inventory);
        }
        file_links
    }

    fn link_sections_to_files(
        &mut self,
        mut links: Vec<(NodeIndex, String)>,
        inventory: &InventoryFiles,
    ) {
        if links.is_empty() {
            return;
        }
        debug_assert!(
            !self.output.writes_repository_structure(),
            "endpoint File nodes would duplicate the inventory graph's File rows"
        );
        links.sort_unstable();
        links.dedup();
        let mut file_nodes: FxHashMap<String, NodeIndex> = self
            .files()
            .map(|(index, file)| (file.path.clone(), index))
            .collect();
        for (section, path) in links {
            let file = match file_nodes.get(&path) {
                Some(&file) => file,
                None => {
                    let language = inventory.languages.get(&path).copied();
                    let file = self.add_unparsed_file(&path, language, 0, FileReason::None);
                    file_nodes.insert(path, file);
                    file
                }
            };
            self.graph.add_edge(
                section,
                file,
                GraphEdge::structural(EdgeKind::Imports, NodeKind::Definition, NodeKind::File),
            );
        }
    }

    pub fn link_files(&mut self, mut links: Vec<PendingFileLink>) {
        let Some(file_index) = self.indexes.file_index.as_ref() else {
            return;
        };
        links.sort_unstable();
        links.dedup();
        let edges: Vec<(NodeIndex, NodeIndex)> = links
            .iter()
            .filter(|link| link.source != link.target)
            .filter_map(|link| {
                Some((
                    *file_index.get(&link.source)?,
                    *file_index.get(&link.target)?,
                ))
            })
            .collect();
        for (source, target) in edges {
            self.graph.add_edge(
                source,
                target,
                GraphEdge::structural(EdgeKind::Imports, NodeKind::File, NodeKind::File),
            );
        }
    }

    pub fn finalize(&mut self, tracer: &crate::v2::trace::Tracer) {
        let defs = &self.defs;
        let strings = &self.strings;
        let graph = &self.graph;
        let fqn_of = |idx: NodeIndex| -> String {
            match &graph[idx] {
                GraphNode::Definition { id, .. } => {
                    strings.get(defs[id.0 as usize].fqn).to_string()
                }
                _ => String::new(),
            }
        };
        self.indexes.by_name.sort_all(fqn_of);
        self.indexes.by_fqn.sort_all(fqn_of);
        self.link_extends(tracer);
        self.build_ancestor_table(tracer);
    }

    fn build_ancestor_table(&mut self, tracer: &crate::v2::trace::Tracer) {
        let extends_only = EdgeFiltered(
            &self.graph,
            |e: petgraph::graph::EdgeReference<'_, GraphEdge>| {
                e.weight().relationship.edge_kind == EdgeKind::Extends
            },
        );

        let mut bfs: Bfs<NodeIndex, _> = Bfs {
            stack: VecDeque::new(),
            discovered: extends_only.visit_map(),
        };

        for idx in self.graph.node_indices() {
            if !matches!(self.graph[idx], GraphNode::Definition { .. }) {
                continue;
            }
            let has_extends = self
                .graph
                .edges_directed(idx, petgraph::Direction::Outgoing)
                .any(|e| e.weight().relationship.edge_kind == EdgeKind::Extends);
            if !has_extends {
                continue;
            }

            extends_only.reset_map(&mut bfs.discovered);
            bfs.discovered.visit(idx);
            bfs.stack.clear();
            bfs.stack.push_front(idx);

            let mut chain: SmallVec<[NodeIndex; 8]> = SmallVec::new();
            bfs.next(&extends_only);
            while let Some(ancestor) = bfs.next(&extends_only) {
                chain.push(ancestor);
            }
            if !chain.is_empty() {
                let fqn = self.def_fqn(idx).to_string();
                let ancestor_fqns: Vec<String> =
                    chain.iter().map(|&a| self.def_fqn(a).to_string()).collect();
                trace_event!(
                    tracer,
                    AncestorChainBuilt {
                        fqn: fqn,
                        ancestors: ancestor_fqns,
                    }
                );
                self.indexes.ancestors.insert(idx, chain);
            }
        }

        tracer.dump("finalize (extends + ancestors)");
    }

    fn ensure_directory_chain(&mut self, file_path: &str) -> Option<NodeIndex> {
        let dir_index = self.indexes.dir_index.as_mut()?;
        let path = Path::new(file_path);
        let mut parent_dirs: Vec<String> = Vec::new();
        let mut current = path.parent();
        while let Some(dir) = current {
            parent_dirs.push(dir_to_string(dir));
            current = dir.parent();
        }
        parent_dirs.reverse();

        for dir_path in &parent_dirs {
            if !dir_index.contains_key(dir_path) {
                let name = Path::new(dir_path)
                    .file_name()
                    .map(|n| n.to_string_lossy().to_string())
                    .unwrap_or_else(|| dir_path.clone());
                let idx = self
                    .graph
                    .add_node(GraphNode::Directory(Box::new(CanonicalDirectory {
                        path: dir_path.clone(),
                        name,
                    })));
                dir_index.insert(dir_path.clone(), idx);

                if let Some(parent_dir) = Path::new(dir_path).parent() {
                    let parent_str = dir_to_string(parent_dir);
                    if let Some(&parent_idx) = dir_index.get(&parent_str) {
                        self.graph.add_edge(
                            parent_idx,
                            idx,
                            GraphEdge::structural(
                                EdgeKind::Contains,
                                NodeKind::Directory,
                                NodeKind::Directory,
                            ),
                        );
                    }
                }
            }
        }

        let parent_dir = dir_to_string(path.parent()?);
        dir_index.get(&parent_dir).copied()
    }

    pub fn relative_path(&self, file_path: &str) -> String {
        file_path
            .strip_prefix(&self.root_path)
            .map(|p| p.strip_prefix('/').unwrap_or(p))
            .unwrap_or(file_path)
            .to_string()
    }

    pub fn pre_resolve_file_imports(
        &self,
        file_node: NodeIndex,
    ) -> FxHashMap<String, Vec<NodeIndex>> {
        let sep = self.sep();
        let mut map = FxHashMap::default();
        for neighbor in self
            .graph
            .neighbors_directed(file_node, petgraph::Direction::Outgoing)
        {
            let Some(import_id) = self.graph[neighbor].import_id() else {
                continue;
            };
            let imp = &self.imports[import_id.0 as usize];
            if imp.wildcard {
                continue;
            }
            let name = imp.alias.or(imp.name).map(|id| self.str(id)).unwrap_or("");
            if name.is_empty() {
                continue;
            }

            let imp_path = self.str(imp.path);
            let full_fqn = if imp_path.is_empty() {
                name.to_string()
            } else {
                format!("{imp_path}{sep}{name}")
            };

            let Some(fqn_id) = self.strings.find(&full_fqn) else {
                continue;
            };
            let mut defs: Vec<_> = self.indexes.by_fqn.lookup(fqn_id).to_vec();
            if defs.is_empty()
                && !imp_path.is_empty()
                && let Some(path_id) = self.strings.find(imp_path)
            {
                defs = self.indexes.by_fqn.lookup(path_id).to_vec();
            }
            if !defs.is_empty() {
                map.entry(name.to_string()).or_insert(defs);
            }
        }
        map
    }

    pub fn lookup_nested_with_hierarchy(
        &self,
        scope_fqn: &str,
        member_name: &str,
        out: &mut Vec<NodeIndex>,
    ) -> bool {
        let start_nodes = self.resolve_scope_nodes(scope_fqn);
        if start_nodes.is_empty() {
            return false;
        }
        let Some(member_id) = self.strings.find(member_name) else {
            return false;
        };

        for &start in &start_nodes {
            let actual_fqn_id = self.def(start).fqn;
            if self
                .indexes
                .nested
                .lookup_into(actual_fqn_id, member_id, out)
            {
                return true;
            }
            if let Some(chain) = self.indexes.ancestors.get(&start) {
                for &ancestor in chain {
                    let ancestor_fqn_id = self.def(ancestor).fqn;
                    if self
                        .indexes
                        .nested
                        .lookup_into(ancestor_fqn_id, member_id, out)
                    {
                        return true;
                    }
                }
            }
        }
        false
    }

    pub fn lookup_by_receiver_type(
        &self,
        type_name: &str,
        member_name: &str,
        out: &mut Vec<NodeIndex>,
    ) {
        let Some(member_id) = self.strings.find(member_name) else {
            return;
        };
        let candidates = self.indexes.by_name.lookup(member_id);
        let bare_type = type_name
            .rsplit_once(self.sep())
            .map_or(type_name, |(_, t)| t);

        for &idx in candidates {
            if let Some(did) = self.graph[idx].def_id() {
                let gdef = &self.defs[did.0 as usize];
                if let Some(meta) = &gdef.metadata
                    && let Some(rt) = meta.receiver_type
                {
                    let rt_str = self.str(rt);
                    if rt_str == type_name || rt_str == bare_type {
                        out.push(idx);
                    }
                }
            }
        }
    }

    pub fn lookup_nested_from_node_with_hierarchy(
        &self,
        scope_node: NodeIndex,
        member_name: &str,
        out: &mut Vec<NodeIndex>,
    ) -> bool {
        let Some(member_id) = self.strings.find(member_name) else {
            return false;
        };
        let scope_fqn_id = self.def(scope_node).fqn;
        if self
            .indexes
            .nested
            .lookup_into(scope_fqn_id, member_id, out)
        {
            return true;
        }
        if let Some(chain) = self.indexes.ancestors.get(&scope_node) {
            for &ancestor in chain {
                let ancestor_fqn_id = self.def(ancestor).fqn;
                if self
                    .indexes
                    .nested
                    .lookup_into(ancestor_fqn_id, member_id, out)
                {
                    return true;
                }
            }
        }
        false
    }

    pub fn def_in_file(&self, def_idx: NodeIndex, file_path: &str) -> bool {
        self.graph[def_idx].path() == file_path
    }

    pub fn file_node_for_path(&self, file_path: &str) -> Option<NodeIndex> {
        self.indexes.file_index.as_ref()?.get(file_path).copied()
    }

    pub fn enclosing_definition_for_range(
        &self,
        file_path: &str,
        start: u32,
        end: u32,
    ) -> Option<NodeIndex> {
        self.indexes
            .definition_ranges
            .get(file_path)?
            .find_enclosing(start, end)
    }

    pub fn definition_for_range(&self, file_path: &str, start: u32, end: u32) -> Option<NodeIndex> {
        self.indexes
            .definition_ranges
            .get(file_path)?
            .find_enclosing_or_overlapping(start, end)
    }

    pub(crate) fn retain_nearest_copies(
        &self,
        from: NodeIndex,
        imported_dirs: &[&str],
        targets: &mut Vec<NodeIndex>,
    ) {
        if targets.len() < 2 {
            return;
        }
        let fqn_and_dir = |target: NodeIndex| {
            let def_id = self.graph[target].def_id()?;
            Some((
                self.defs[def_id.0 as usize].fqn,
                dir_of(self.graph[target].path()),
            ))
        };
        let mut shared_suffix: FxHashMap<StrId, (&str, usize)> = FxHashMap::default();
        for (fqn, dir) in targets.iter().filter_map(|&t| fqn_and_dir(t)) {
            let (first_dir, suffix_len) = shared_suffix
                .entry(fqn)
                .or_insert((dir, dir_components(dir).count()));
            *suffix_len = (*suffix_len).min(shared_suffix_len(first_dir, dir));
        }
        let from_dir = dir_of(self.graph[from].path());
        let rank = |fqn: StrId, dir: &str| {
            if dir == from_dir || imported_dirs.contains(&dir) {
                return Some(usize::MAX);
            }
            contained_root_depth(dir, shared_suffix[&fqn].1, from_dir)
        };
        let mut best: FxHashMap<StrId, Option<usize>> = FxHashMap::default();
        for (fqn, dir) in targets.iter().filter_map(|&t| fqn_and_dir(t)) {
            let best_rank = best.entry(fqn).or_insert(None);
            *best_rank = (*best_rank).max(rank(fqn, dir));
        }
        targets.retain(|&t| fqn_and_dir(t).is_none_or(|(fqn, dir)| rank(fqn, dir) == best[&fqn]));
    }

    pub fn add_call_edge(&mut self, source_node: NodeIndex, target_node: NodeIndex) {
        let (source_node_kind, source_def_kind) = self.graph[source_node]
            .def_id()
            .map(|id| (NodeKind::Definition, Some(self.defs[id.0 as usize].kind)))
            .unwrap_or((NodeKind::File, None));
        let target_def_kind = self.graph[target_node]
            .def_id()
            .map(|id| self.defs[id.0 as usize].kind);

        self.graph.add_edge(
            source_node,
            target_node,
            GraphEdge {
                relationship: Relationship {
                    edge_kind: EdgeKind::Calls,
                    source_node: source_node_kind,
                    target_node: NodeKind::Definition,
                    source_def_kind,
                    target_def_kind,
                },
            },
        );
    }

    pub fn try_def(&self, idx: NodeIndex) -> Option<&GraphDef> {
        match &self.graph[idx] {
            GraphNode::Definition { id, .. } => Some(&self.defs[id.0 as usize]),
            _ => None,
        }
    }

    pub fn def(&self, idx: NodeIndex) -> &GraphDef {
        self.try_def(idx).unwrap_or_else(|| {
            std::panic::panic_any(crate::v2::error::CodeGraphError::UnexpectedNodeType {
                expected: "Definition",
                got: format!("{:?} at {idx:?}", self.graph[idx]),
            })
        })
    }

    pub fn try_import(&self, idx: NodeIndex) -> Option<&GraphImport> {
        match &self.graph[idx] {
            GraphNode::Import { id, .. } => Some(&self.imports[id.0 as usize]),
            _ => None,
        }
    }

    pub fn import(&self, idx: NodeIndex) -> &GraphImport {
        self.try_import(idx).unwrap_or_else(|| {
            std::panic::panic_any(crate::v2::error::CodeGraphError::UnexpectedNodeType {
                expected: "Import",
                got: format!("{:?} at {idx:?}", self.graph[idx]),
            })
        })
    }

    #[inline]
    pub fn def_name(&self, idx: NodeIndex) -> &str {
        self.strings.get(self.def(idx).name)
    }

    #[inline]
    pub fn def_fqn(&self, idx: NodeIndex) -> &str {
        self.strings.get(self.def(idx).fqn)
    }

    #[inline]
    pub fn def_kind(&self, idx: NodeIndex) -> crate::v2::types::DefKind {
        self.def(idx).kind
    }

    pub fn lookup_fqn(&self, key: &str) -> &[NodeIndex] {
        match self.strings.find(key) {
            Some(id) => self.indexes.by_fqn.lookup(id),
            None => &[],
        }
    }

    pub fn lookup_name(&self, key: &str) -> &[NodeIndex] {
        match self.strings.find(key) {
            Some(id) => self.indexes.by_name.lookup(id),
            None => &[],
        }
    }

    pub fn lookup_top_level_in_directory(&self, directory: &str, name: &str) -> Vec<NodeIndex> {
        let sep = self.sep();
        self.lookup_name(name)
            .iter()
            .copied()
            .filter(|&idx| {
                let path = self.graph[idx].path();
                let Some(def) = self.try_def(idx) else {
                    return false;
                };
                if def.kind == crate::v2::types::DefKind::Method
                    || super::imports::dir_of(path) != directory
                {
                    return false;
                }
                let parent = self
                    .str(def.fqn)
                    .rsplit_once(sep)
                    .map_or("", |(parent, _)| parent);
                !self
                    .lookup_fqn(parent)
                    .iter()
                    .any(|&p| self.graph[p].path() == path)
            })
            .collect()
    }

    pub fn name_exists(&self, key: &str) -> bool {
        self.strings
            .find(key)
            .is_some_and(|id| self.indexes.by_name.contains(id))
    }

    #[inline]
    pub fn ancestors(&self, idx: NodeIndex) -> Option<&[NodeIndex]> {
        self.indexes.ancestors.get(&idx).map(|v| v.as_slice())
    }

    pub fn directories(&self) -> impl Iterator<Item = (NodeIndex, &CanonicalDirectory)> {
        self.graph
            .node_indices()
            .filter_map(|idx| self.graph[idx].as_directory().map(|d| (idx, d)))
    }

    pub fn files(&self) -> impl Iterator<Item = (NodeIndex, &CanonicalFile)> {
        self.graph
            .node_indices()
            .filter_map(|idx| self.graph[idx].as_file().map(|f| (idx, f)))
    }

    fn node_property(&self, idx: NodeIndex, property: &str) -> Option<std::borrow::Cow<'_, str>> {
        use std::borrow::Cow;
        let value = match &self.graph[idx] {
            GraphNode::File(f) => match property {
                "extension" => Some(Cow::Borrowed(f.extension.as_str())),
                "language" => Some(Cow::Borrowed(f.language_name())),
                "reason" => Some(Cow::Owned(f.reason.to_string())),
                _ => None,
            },
            GraphNode::Definition { id, .. } => match property {
                "definition_type" => Some(Cow::Borrowed(self.defs[id.0 as usize].definition_type)),
                _ => None,
            },
            GraphNode::Import { id, .. } => match property {
                "import_type" => Some(Cow::Borrowed(self.imports[id.0 as usize].import_type)),
                _ => None,
            },
            GraphNode::Directory(_) => None,
        };
        value.filter(|v| !v.is_empty())
    }

    pub fn build_node_tags(
        &self,
        tag_properties: &std::collections::HashMap<String, Vec<(String, String)>>,
    ) -> NodeTags {
        type TagKey<'a> = (
            &'static str,
            smallvec::SmallVec<[(u32, std::borrow::Cow<'a, str>); 4]>,
        );

        let mut sets: Vec<Vec<String>> = Vec::new();
        let mut seen: rustc_hash::FxHashMap<TagKey<'_>, u32> = rustc_hash::FxHashMap::default();
        let mut by_node = Vec::with_capacity(self.graph.node_count());
        let mut values: smallvec::SmallVec<[(u32, std::borrow::Cow<'_, str>); 4]> =
            smallvec::SmallVec::new();

        for idx in self.graph.node_indices() {
            let node_kind = match &self.graph[idx] {
                GraphNode::File(_) => Some("File"),
                GraphNode::Definition { .. } => Some("Definition"),
                GraphNode::Import { .. } => Some("ImportedSymbol"),
                GraphNode::Directory(_) => None,
            };
            let props = node_kind.and_then(|kind| tag_properties.get(kind));

            values.clear();
            if let Some(props) = props {
                for (i, (_, prop_name)) in props.iter().enumerate() {
                    if let Some(value) = self.node_property(idx, prop_name) {
                        values.push((i as u32, value));
                    }
                }
            }
            let key: TagKey<'_> = (node_kind.unwrap_or(""), values.clone());

            let id = match seen.get(&key) {
                Some(id) => *id,
                None => {
                    let id = sets.len() as u32;
                    let tags = match props {
                        Some(props) => key
                            .1
                            .iter()
                            .map(|(i, value)| format!("{}:{value}", props[*i as usize].0))
                            .collect(),
                        None => Vec::new(),
                    };
                    sets.push(tags);
                    seen.insert(key, id);
                    id
                }
            };
            by_node.push(id);
        }

        NodeTags { sets, by_node }
    }

    pub fn definitions(&self) -> impl Iterator<Item = (NodeIndex, &Arc<str>, &GraphDef)> {
        self.graph.node_indices().filter_map(|idx| {
            if let GraphNode::Definition { file_path, id } = &self.graph[idx] {
                Some((idx, file_path, &self.defs[id.0 as usize]))
            } else {
                None
            }
        })
    }

    pub fn imports_iter(&self) -> impl Iterator<Item = (NodeIndex, &Arc<str>, &GraphImport)> {
        self.graph.node_indices().filter_map(|idx| {
            if let GraphNode::Import { file_path, id } = &self.graph[idx] {
                Some((idx, file_path, &self.imports[id.0 as usize]))
            } else {
                None
            }
        })
    }

    pub fn edges(&self) -> impl Iterator<Item = (&GraphNode, &GraphNode, &GraphEdge)> {
        self.graph.edge_indices().map(|idx| {
            let (src, tgt) = self.graph.edge_endpoints(idx).unwrap();
            (&self.graph[src], &self.graph[tgt], &self.graph[idx])
        })
    }

    pub fn node_count(&self) -> usize {
        self.graph.node_count()
    }
    pub fn edge_count(&self) -> usize {
        self.graph.edge_count()
    }

    pub fn try_for_each_stored_edge<E>(
        &self,
        mut visit: impl FnMut(EdgeIndex) -> Result<(), E>,
    ) -> Result<(), E> {
        let complete = self.output.writes_repository_structure();
        let mut stored_keys = FxHashSet::default();
        for node in self.graph.node_indices() {
            stored_keys.clear();
            for edge in self.graph.edges(node) {
                let kind = edge.weight().relationship.edge_kind;
                let skipped = !complete && kind.as_ref() == "CONTAINS";
                if skipped || !stored_keys.insert((edge.target(), kind)) {
                    continue;
                }
                visit(edge.id())?;
            }
        }
        Ok(())
    }

    pub fn stored_edge_count(&self) -> usize {
        let mut count = 0;
        let _ = self.try_for_each_stored_edge(|_| {
            count += 1;
            Ok::<(), std::convert::Infallible>(())
        });
        count
    }

    fn link_extends(&mut self, tracer: &crate::v2::trace::Tracer) {
        let mut edges = Vec::new();

        for idx in self.graph.node_indices() {
            if let GraphNode::Definition { id, .. } = &self.graph[idx]
                && let Some(meta) = &self.defs[id.0 as usize].metadata
                && !meta.super_types.is_empty()
            {
                let child_fqn = self.strings.get(self.defs[id.0 as usize].fqn).to_string();
                for &super_id in &meta.super_types {
                    let super_name = self.strings.get(super_id);
                    let mut targets = self.resolve_scope_nodes(super_name).into_vec();
                    targets.retain(|t| *t != idx);
                    self.retain_nearest_copies(idx, &[], &mut targets);
                    if targets.len() > 1 {
                        let child_prefix = format!("{}.", child_fqn);
                        targets.sort_by(|&a, &b| {
                            let a_fqn = self.def_fqn(a);
                            let b_fqn = self.def_fqn(b);
                            let a_nested = a_fqn.starts_with(&child_prefix);
                            let b_nested = b_fqn.starts_with(&child_prefix);
                            a_nested.cmp(&b_nested).then_with(|| {
                                let a_common = common_prefix_len(a_fqn, &child_fqn);
                                let b_common = common_prefix_len(b_fqn, &child_fqn);
                                b_common.cmp(&a_common)
                            })
                        });
                        targets.truncate(1);
                    }
                    let resolved_fqns: Vec<String> = targets
                        .iter()
                        .filter_map(|&t| {
                            self.graph[t]
                                .def_id()
                                .map(|d| self.strings.get(self.defs[d.0 as usize].fqn).to_string())
                        })
                        .collect();
                    trace_event!(
                        tracer,
                        ExtendsLinked {
                            child_fqn: child_fqn.clone(),
                            super_type: super_name.to_string(),
                            resolved_to: resolved_fqns,
                        }
                    );
                    for &target in &targets {
                        edges.push((idx, target));
                    }
                }
            }
        }

        for (child, parent) in edges {
            self.graph.add_edge(
                child,
                parent,
                GraphEdge::structural(
                    EdgeKind::Extends,
                    NodeKind::Definition,
                    NodeKind::Definition,
                ),
            );
        }
    }

    pub fn resolve_scope_nodes(&self, name: &str) -> SmallVec<[NodeIndex; 8]> {
        let Some(name_id) = self.strings.find(name) else {
            return SmallVec::new();
        };
        let by_fqn = self.indexes.by_fqn.lookup(name_id);
        if !by_fqn.is_empty() {
            return SmallVec::from_slice(by_fqn);
        }
        let by_name: SmallVec<[NodeIndex; 8]> = self
            .indexes
            .by_name
            .lookup(name_id)
            .iter()
            .copied()
            .filter(|&idx| {
                self.graph[idx]
                    .def_id()
                    .is_some_and(|d| self.defs[d.0 as usize].kind.is_type_container())
            })
            .collect();
        if !by_name.is_empty() {
            return by_name;
        }
        for sep in &[".", "::"] {
            let segments: Vec<&str> = name.split(sep).collect();
            if segments.len() < 2 {
                continue;
            }
            let Some(first_id) = self.strings.find(segments[0]) else {
                continue;
            };
            let first_matches: SmallVec<[NodeIndex; 8]> = self
                .indexes
                .by_name
                .lookup(first_id)
                .iter()
                .copied()
                .filter(|&idx| {
                    self.graph[idx]
                        .def_id()
                        .is_some_and(|d| self.defs[d.0 as usize].kind.is_type_container())
                })
                .collect();
            if first_matches.is_empty() {
                continue;
            }
            let rest = &segments[1..].join(sep);
            for &node in &first_matches {
                let prefix_fqn = self.def_fqn(node);
                let candidate = format!("{prefix_fqn}{sep}{rest}");
                if let Some(candidate_id) = self.strings.find(&candidate) {
                    let matches = self.indexes.by_fqn.lookup(candidate_id);
                    if !matches.is_empty() {
                        return SmallVec::from_slice(matches);
                    }
                }
            }
        }
        SmallVec::new()
    }

    pub fn assign_ids(&self, project_id: i64, branch: &str) -> Vec<i64> {
        use std::fmt::Write as _;
        let pid = project_id.to_string();
        let mut ids = vec![0i64; self.graph.node_count()];
        let mut range = String::new();
        for idx in self.graph.node_indices() {
            ids[idx.index()] = match &self.graph[idx] {
                GraphNode::Directory(d) => compute_id(&[&pid, branch, "dir", &d.path]),
                GraphNode::File(f) => compute_id(&[&pid, branch, "file", &f.path]),
                GraphNode::Definition { file_path, id } => {
                    let def = &self.defs[id.0 as usize];
                    range.clear();
                    let _ = write!(
                        range,
                        "{}:{}",
                        def.range.byte_offset.0, def.range.byte_offset.1
                    );
                    compute_id(&[
                        &pid,
                        branch,
                        "def",
                        file_path,
                        self.strings.get(def.fqn),
                        &range,
                    ])
                }
                GraphNode::Import { file_path, id } => {
                    let import = &self.imports[id.0 as usize];
                    range.clear();
                    let _ = write!(
                        range,
                        "{}:{}",
                        import.range.byte_offset.0, import.range.byte_offset.1
                    );
                    compute_id(&[
                        &pid,
                        branch,
                        "import",
                        file_path,
                        self.strings.get(import.path),
                        import.name.map(|id| self.strings.get(id)).unwrap_or("*"),
                        &range,
                    ])
                }
            };
        }
        ids
    }
}

impl Default for CodeGraph {
    fn default() -> Self {
        Self::new()
    }
}

fn dir_to_string(dir: &Path) -> String {
    if dir.as_os_str().is_empty() {
        ".".to_string()
    } else {
        dir.to_string_lossy().to_string()
    }
}

fn compute_id(components: &[&str]) -> i64 {
    let mut hasher = FxHasher::default();
    components.hash(&mut hasher);
    (hasher.finish() & 0x7FFF_FFFF_FFFF_FFFF) as i64
}

pub struct RowContext<'a> {
    pub project_id: i64,
    pub branch: &'a str,
    pub commit_sha: &'a str,
}

impl<'a> RowContext<'a> {
    pub fn empty() -> Self {
        Self {
            project_id: 0,
            branch: "",
            commit_sha: "",
        }
    }
}

impl orbit_arrow::RowEnvelope for RowContext<'_> {
    fn write_header(&self, b: &mut BatchBuilder, id: i64) -> Result<(), arrow::error::ArrowError> {
        b.col("id")?.push_int(id)?;
        b.col("project_id")?.push_int(self.project_id)?;
        b.col("branch")?.push_str(self.branch)?;
        b.col("commit_sha")?.push_str(self.commit_sha)?;
        b.col("traversal_path")?.push_str("")?;
        Ok(())
    }

    fn header_specs(&self) -> Vec<ColumnSpec> {
        vec![
            ColumnSpec {
                name: "id".into(),
                col_type: ColumnType::Int,
                nullable: false,
            },
            ColumnSpec {
                name: "project_id".into(),
                col_type: ColumnType::Int,
                nullable: false,
            },
            ColumnSpec {
                name: "branch".into(),
                col_type: ColumnType::Str,
                nullable: false,
            },
            ColumnSpec {
                name: "commit_sha".into(),
                col_type: ColumnType::Str,
                nullable: false,
            },
            ColumnSpec {
                name: "traversal_path".into(),
                col_type: ColumnType::Str,
                nullable: false,
            },
        ]
    }
}

fn write_range(b: &mut BatchBuilder, range: &Range) -> Result<(), arrow::error::ArrowError> {
    b.col("start_line")?.push_int(range.start.line as i64 + 1)?;
    b.col("end_line")?.push_int(range.end.line as i64 + 1)?;
    b.col("start_byte")?.push_int(range.byte_offset.0 as i64)?;
    b.col("end_byte")?.push_int(range.byte_offset.1 as i64)?;
    b.col("start_char")?
        .push_int(range.start.column as i64 + 1)?;
    b.col("end_char")?.push_int(range.end.column as i64 + 1)?;
    Ok(())
}

pub struct DirectoryRow<'a> {
    pub dir: &'a CanonicalDirectory,
    pub id: i64,
}
impl<C: orbit_arrow::RowEnvelope> AsRecordBatch<C> for DirectoryRow<'_> {
    fn write_row(&self, b: &mut BatchBuilder, ctx: &C) -> Result<(), arrow::error::ArrowError> {
        ctx.write_header(b, self.id)?;
        b.col("path")?.push_str(&self.dir.path)?;
        b.col("name")?.push_str(&self.dir.name)?;
        Ok(())
    }
}

pub struct FileRow<'a> {
    pub file: &'a CanonicalFile,
    pub id: i64,
}
impl<C: orbit_arrow::RowEnvelope> AsRecordBatch<C> for FileRow<'_> {
    fn write_row(&self, b: &mut BatchBuilder, ctx: &C) -> Result<(), arrow::error::ArrowError> {
        ctx.write_header(b, self.id)?;
        b.col("path")?.push_str(&self.file.path)?;
        b.col("name")?.push_str(&self.file.name)?;
        b.col("extension")?.push_str(&self.file.extension)?;
        b.col("language")?.push_str(self.file.language_name())?;
        b.col("size_bytes")?.push_int(self.file.size as i64)?;
        b.col("reason")?.push_str(self.file.reason.to_string())?;
        Ok(())
    }
}

pub struct DefinitionRow<'a> {
    pub file_path: &'a str,
    pub def: &'a GraphDef,
    pub pool: &'a StringPool,
    pub id: i64,
}
impl<C: orbit_arrow::RowEnvelope> AsRecordBatch<C> for DefinitionRow<'_> {
    fn write_row(&self, b: &mut BatchBuilder, ctx: &C) -> Result<(), arrow::error::ArrowError> {
        ctx.write_header(b, self.id)?;
        b.col("file_path")?.push_str(self.file_path)?;
        b.col("fqn")?.push_str(self.pool.get(self.def.fqn))?;
        b.col("name")?.push_str(self.pool.get(self.def.name))?;
        b.col("definition_type")?
            .push_str(self.def.definition_type)?;
        write_range(b, &self.def.range)?;
        let front_matter = self
            .def
            .metadata
            .as_ref()
            .and_then(|m| m.front_matter.as_ref());
        for (index, field) in FRONT_MATTER_FIELDS.iter().enumerate() {
            let value = front_matter.map_or("", |values| values[index].as_str());
            b.col(field.column)?.push_str(value)?;
        }
        Ok(())
    }
}

pub struct ImportRow<'a> {
    pub file_path: &'a str,
    pub import: &'a GraphImport,
    pub pool: &'a StringPool,
    pub id: i64,
}
impl<C: orbit_arrow::RowEnvelope> AsRecordBatch<C> for ImportRow<'_> {
    fn write_row(&self, b: &mut BatchBuilder, ctx: &C) -> Result<(), arrow::error::ArrowError> {
        ctx.write_header(b, self.id)?;
        b.col("file_path")?.push_str(self.file_path)?;
        b.col("import_type")?.push_str(self.import.import_type)?;
        b.col("import_path")?
            .push_str(self.pool.get(self.import.path))?;
        b.col("identifier_name")?
            .push_str(self.import.name.map(|id| self.pool.get(id)).unwrap_or(""))?;
        b.col("identifier_alias")?
            .push_str(self.import.alias.map(|id| self.pool.get(id)).unwrap_or(""))?;
        b.col("import_tag")?
            .push_str(self.import.tag.map(|id| self.pool.get(id)).unwrap_or(""))?;
        b.col("import_digest")?
            .push_str(self.import.digest.map(|id| self.pool.get(id)).unwrap_or(""))?;
        write_range(b, &self.import.range)?;
        Ok(())
    }
}

pub type SectionLinkTarget = (Option<NodeIndex>, LinkTarget);

pub struct InventoryFiles {
    pub entries: Arc<FileInventory>,
    pub languages: FxHashMap<String, Language>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct PendingFileLink {
    pub source: String,
    pub target: String,
}

pub struct EdgeRow<'a> {
    pub source_id: i64,
    pub target_id: i64,
    pub edge_kind: &'a str,
    pub source_node_kind: &'a str,
    pub target_node_kind: &'a str,
}

impl AsRecordBatch for EdgeRow<'_> {
    fn write_row(&self, b: &mut BatchBuilder, _ctx: &()) -> Result<(), arrow::error::ArrowError> {
        b.col("source_id")?.push_int(self.source_id)?;
        b.col("source_kind")?.push_str(self.source_node_kind)?;
        b.col("relationship_kind")?.push_str(self.edge_kind)?;
        b.col("target_id")?.push_int(self.target_id)?;
        b.col("target_kind")?.push_str(self.target_node_kind)?;
        b.col("traversal_path")?.push_str("")?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v2::config::Language;
    use crate::v2::types::*;

    fn build_graph(file_path: &str, defs: Vec<CanonicalDefinition>) -> CodeGraph {
        build_graph_multi(vec![(file_path, defs)])
    }

    fn build_graph_multi(files: Vec<(&str, Vec<CanonicalDefinition>)>) -> CodeGraph {
        let mut cg = CodeGraph::new_with_root("/repo".to_string());
        for (path, defs) in &files {
            let ext = path.rsplit_once('.').map(|(_, e)| e).unwrap_or("");
            cg.add_file(path, ext, Language::Python, 100, defs, &[]);
        }
        let tracer = crate::v2::trace::Tracer::new(false);
        cg.finalize(&tracer);
        cg
    }

    fn make_def(name: &str, fqn_parts: &[&str], kind: DefKind) -> CanonicalDefinition {
        CanonicalDefinition {
            definition_type: "Class",
            kind,
            name: name.to_string(),
            fqn: Fqn::from_parts(fqn_parts, "."),
            range: Range::new(Position::new(0, 0), Position::new(10, 0), (0, 100)),
            is_top_level: fqn_parts.len() == 1,
            metadata: None,
        }
    }

    #[test]
    fn a_name_ending_in_a_backslash_still_contains_its_children() {
        let cg = build_graph(
            "/repo/values.py",
            vec![
                make_def("root", &["root"], DefKind::Module),
                make_def(r"win\", &["root", r"win\"], DefKind::Class),
                make_def("child", &["root", r"win\", "child"], DefKind::Method),
            ],
        );

        let fqn = |node: &GraphNode| match node {
            GraphNode::Definition { id, .. } => cg.str(cg.defs[id.0 as usize].fqn).to_string(),
            _ => String::new(),
        };
        let mut containment: Vec<(String, String)> = cg
            .edges()
            .filter(|(_, _, e)| {
                e.relationship.source_node == NodeKind::Definition
                    && e.relationship.target_node == NodeKind::Definition
            })
            .map(|(source, target, _)| (fqn(source), fqn(target)))
            .collect();
        containment.sort();
        assert_eq!(
            containment,
            vec![
                ("root".to_string(), r"root.win\".to_string()),
                (r"root.win\".to_string(), r"root.win\.child".to_string()),
            ]
        );
    }

    #[test]
    fn builds_file_and_directory_nodes() {
        let cg = build_graph_multi(vec![
            ("/repo/src/main.py", vec![]),
            ("/repo/src/utils/helpers.py", vec![]),
        ]);

        let files: Vec<_> = cg.files().map(|(_, f)| &f.path).collect();
        assert_eq!(files.len(), 2);
        assert!(files.contains(&&"src/main.py".to_string()));
        assert!(files.contains(&&"src/utils/helpers.py".to_string()));

        let dir_paths: Vec<_> = cg.directories().map(|(_, d)| d.path.as_str()).collect();
        assert!(dir_paths.contains(&"."));
        assert!(dir_paths.contains(&"src"));
        assert!(dir_paths.contains(&"src/utils"));
    }

    #[test]
    fn builds_directory_containment_edges() {
        let cg = build_graph("/repo/src/utils/helpers.py", vec![]);

        let dir_dir: Vec<_> = cg
            .edges()
            .filter(|(_s, _t, e)| {
                e.relationship.source_node == NodeKind::Directory
                    && e.relationship.target_node == NodeKind::Directory
            })
            .collect();
        assert!(!dir_dir.is_empty());
    }

    #[test]
    fn builds_dir_to_file_edges() {
        let cg = build_graph("/repo/src/main.py", vec![]);

        let dir_file: Vec<_> = cg
            .edges()
            .filter(|(_, _, e)| {
                e.relationship.source_node == NodeKind::Directory
                    && e.relationship.target_node == NodeKind::File
            })
            .collect();
        assert_eq!(dir_file.len(), 1);
        assert_eq!(dir_file[0].0.path(), "src");
        assert_eq!(dir_file[0].1.path(), "src/main.py");
    }

    #[test]
    fn builds_file_to_definition_edges() {
        let cg = build_graph(
            "/repo/main.py",
            vec![make_def("Foo", &["Foo"], DefKind::Class)],
        );

        let file_def: Vec<_> = cg
            .edges()
            .filter(|(_, _, e)| {
                e.relationship.source_node == NodeKind::File
                    && e.relationship.target_node == NodeKind::Definition
            })
            .collect();
        assert_eq!(file_def.len(), 1);
    }

    #[test]
    fn builds_definition_containment_edges() {
        let cg = build_graph(
            "/repo/main.py",
            vec![
                make_def("Foo", &["Foo"], DefKind::Class),
                make_def("bar", &["Foo", "bar"], DefKind::Method),
            ],
        );

        let def_def: Vec<_> = cg
            .edges()
            .filter(|(_, _, e)| {
                e.relationship.source_node == NodeKind::Definition
                    && e.relationship.target_node == NodeKind::Definition
            })
            .collect();
        assert_eq!(def_def.len(), 1);
        assert_eq!(def_def[0].2.relationship.edge_kind, EdgeKind::Defines);
        assert_eq!(
            def_def[0].2.relationship.source_def_kind,
            Some(DefKind::Class)
        );
        assert_eq!(
            def_def[0].2.relationship.target_def_kind,
            Some(DefKind::Method)
        );
    }

    #[test]
    fn no_duplicate_directories() {
        let cg = build_graph_multi(vec![("/repo/src/a.py", vec![]), ("/repo/src/b.py", vec![])]);

        let src_count = cg.directories().filter(|(_, d)| d.path == "src").count();
        assert_eq!(src_count, 1);
    }

    #[test]
    fn resolution_indexes_populated() {
        let cg = build_graph(
            "/repo/main.py",
            vec![
                make_def("Foo", &["Foo"], DefKind::Class),
                make_def("bar", &["Foo", "bar"], DefKind::Method),
            ],
        );

        assert_eq!(cg.lookup_fqn("Foo").len(), 1);
        assert_eq!(cg.lookup_fqn("Foo.bar").len(), 1);
        assert_eq!(cg.lookup_name("Foo").len(), 1);
        assert_eq!(cg.lookup_name("bar").len(), 1);
    }

    fn make_def_at(
        name: &str,
        fqn_parts: &[&str],
        start: usize,
        end: usize,
    ) -> CanonicalDefinition {
        CanonicalDefinition {
            definition_type: "Method",
            kind: DefKind::Function,
            name: name.to_string(),
            fqn: Fqn::from_parts(fqn_parts, "."),
            range: Range::new(Position::new(0, 0), Position::new(10, 0), (start, end)),
            is_top_level: false,
            metadata: None,
        }
    }

    #[test]
    fn assign_ids_distinguishes_definitions_sharing_fqn_in_same_file() {
        let cg = build_graph(
            "/repo/main.go",
            vec![
                make_def_at("Dup", &["main", "Dup"], 100, 120),
                make_def_at("Dup", &["main", "Dup"], 200, 220),
            ],
        );

        let ids = cg.assign_ids(42, "main");
        let def_ids: Vec<i64> = cg
            .definitions()
            .map(|(idx, _, _)| ids[idx.index()])
            .collect();

        assert_eq!(def_ids.len(), 2);
        assert_ne!(def_ids[0], def_ids[1]);
    }

    #[test]
    fn compute_id_is_always_non_negative() {
        let cases: &[&[&str]] = &[
            &[
                "1",
                "main",
                "def",
                "src/lib.rs",
                "lower_traversal_edge_only",
                "100:120",
            ],
            &[
                "42",
                "feature/x",
                "def",
                "internal/foo.go",
                "main.Dup",
                "200:220",
            ],
            &["7", "main", "def", "a.py", "pkg.A.method", "0:5"],
            &["999", "release/1", "branch", "main", "", "0:0"],
        ];
        for components in cases {
            let id = compute_id(components);
            assert!(id >= 0, "compute_id({components:?}) returned {id}");
        }
    }

    #[test]
    fn assign_ids_distinguishes_imports_sharing_path_in_same_file() {
        let import_a = CanonicalImport {
            import_type: "Use",
            binding_kind: ImportBindingKind::Namespace,
            mode: ImportMode::Declarative,
            path: "tonic::codegen".to_string(),
            name: None,
            alias: None,
            scope_fqn: None,
            range: Range::new(Position::new(0, 0), Position::new(0, 20), (100, 120)),
            is_type_only: false,
            wildcard: false,
            ..Default::default()
        };
        let import_b = CanonicalImport {
            range: Range::new(Position::new(0, 0), Position::new(0, 20), (500, 520)),
            ..import_a.clone()
        };

        let mut cg = CodeGraph::new_with_root("/repo".to_string());
        cg.add_file(
            "/repo/gen.rs",
            "rs",
            Language::Python,
            100,
            &[],
            &[import_a, import_b],
        );
        let tracer = crate::v2::trace::Tracer::new(false);
        cg.finalize(&tracer);

        let ids = cg.assign_ids(42, "main");
        let import_ids: Vec<i64> = cg
            .imports_iter()
            .map(|(idx, _, _)| ids[idx.index()])
            .collect();

        assert_eq!(import_ids.len(), 2);
        assert_ne!(import_ids[0], import_ids[1]);
    }

    #[test]
    fn def_on_import_panics_with_typed_unexpected_node_type() {
        use crate::v2::error::CodeGraphError;
        let mut cg = CodeGraph::new_with_root("/repo".to_string());
        let import = CanonicalImport {
            import_type: "NamedImport",
            binding_kind: ImportBindingKind::Named,
            mode: ImportMode::Declarative,
            path: "std::fs".to_string(),
            name: Some("read".to_string()),
            alias: None,
            scope_fqn: None,
            range: Range::new(Position::new(0, 0), Position::new(0, 10), (0, 10)),
            is_type_only: false,
            wildcard: false,
            ..Default::default()
        };
        let (_, _, import_nodes) =
            cg.add_file("/repo/x.rs", "rs", Language::Python, 1, &[], &[import]);
        let import_idx = import_nodes[0];

        let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = cg.def(import_idx);
        }))
        .expect_err("def() on Import index must panic");

        let typed = payload
            .downcast::<CodeGraphError>()
            .expect("panic payload should be a CodeGraphError");
        assert!(matches!(
            *typed,
            CodeGraphError::UnexpectedNodeType {
                expected: "Definition",
                ..
            }
        ));
        assert_eq!(typed.stage(), "graph_node");
    }
}
