use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use crate::base::error::Error;
use crate::pattern::{Shape, Shapes};
use crate::program::{DataSpec, RowShape};
use crate::syntax::parse::{self, Parsed, Rule};
use crate::syntax::yaml::{
    BOOL, ENTRY, MAP, NULL, NUM, SEQ, STR, check, entries, fail, flag, get, locate, rule, str,
    strs, text,
};
use crate::tree::Node;

type R<T> = Result<T, Error>;

pub(crate) struct Modules<'a> {
    pub(crate) pipeline: Node<'a>,
    modules: Vec<Module<'a>>,
    by_name: HashMap<&'a str, usize>,
    scopes: HashMap<usize, Scope<'a>>,
    composed: HashMap<(Option<u8>, usize), Shapes>,
    pub(crate) shared: Vec<usize>,
    pub(crate) sets: Vec<(Vec<usize>, Vec<&'a str>)>,
    pub(crate) guards: Vec<Vec<Node<'a>>>,
}

#[derive(PartialEq)]
enum Applies<'a> {
    All,
    Scopes(Vec<&'a str>),
    Imported,
}

impl Applies<'_> {
    fn selects(&self, scope: Option<&str>) -> bool {
        match self {
            Applies::All => true,
            Applies::Scopes(names) => scope.is_some_and(|l| names.contains(&l)),
            Applies::Imported => false,
        }
    }
}

struct Module<'a> {
    name: &'a str,
    path: &'a str,
    layer: &'a str,
    rank: usize,
    applies: Applies<'a>,
    when: Vec<Node<'a>>,
    imports: Vec<&'a str>,
    top: Node<'a>,
    head: Node<'a>,
}

#[derive(Default, Clone)]
struct Scope<'a> {
    data: BTreeMap<String, DataSpec>,
    shapes: Arc<BTreeMap<String, (usize, Shape)>>,
    overrides: Vec<(String, usize)>,
    fragments: HashMap<&'a str, Node<'a>>,
}

fn section<'a>(top: Node<'a>, key: &str) -> impl Iterator<Item = (&'a str, Node<'a>)> + use<'a> {
    get(top, key).into_iter().flat_map(entries)
}

type Loaded<'a> = (
    Modules<'a>,
    Vec<(Vec<u32>, Vec<(Vec<u32>, usize)>)>,
    Vec<usize>,
);

pub(crate) fn load<'a>(
    pipeline: Node<'a>,
    docs: &[(&'a str, Node<'a>)],
    scopes: &[Option<&str>],
    wholes: &[Vec<&str>],
) -> R<Loaded<'a>> {
    check(pipeline, "pipeline")?;
    let layers = strs(get(pipeline, "layers"));
    let phases: Vec<Node<'a>> = get(pipeline, "phases")
        .into_iter()
        .flat_map(|p| p.children())
        .collect();
    let name_of = |p: &Node<'a>| get(*p, "name").and_then(str);
    let names: Vec<&str> = phases.iter().filter_map(name_of).collect();
    let mut modules = Vec::new();
    for &(path, top) in docs {
        let m = module(&layers, path, top).map_err(|e| e.context(path))?;
        if let Some((phase, at)) = section(top, "stages").find(|(k, _)| !names.contains(k)) {
            return Err(fail(
                at.parent().unwrap_or(at),
                "unknown_phase",
                format!("{path}: stages: no phase {phase}"),
            ));
        }
        modules.push(m);
    }
    let mut by_name = HashMap::new();
    for (at, m) in modules.iter().enumerate() {
        if let Some(other) = by_name.insert(m.name, at) {
            return Err(fail(
                m.head,
                "duplicate_module",
                format!(
                    "{} and {}: two modules named {}",
                    modules[other].path, m.path, m.name
                ),
            ));
        }
    }
    let mut out = Modules {
        pipeline,
        modules,
        by_name,
        scopes: HashMap::new(),
        composed: HashMap::new(),
        shared: Vec::new(),
        sets: Vec::new(),
        guards: Vec::new(),
    };
    let tree_sets: Vec<(&str, Node<'a>)> = get(pipeline, "tree_sets")
        .into_iter()
        .flat_map(entries)
        .collect();
    let walking = |per_input: bool| -> Vec<&'a str> {
        let sets: Vec<&str> = (tree_sets.iter())
            .filter(|(_, kind)| (str(*kind) == Some("per_input")) == per_input)
            .map(|(name, _)| *name)
            .collect();
        (phases.iter())
            .filter(|p| strs(get(**p, "walks")).iter().any(|w| sets.contains(w)))
            .filter_map(name_of)
            .collect()
    };
    let (inputs, whole) = (walking(true), walking(false));
    out.shared = out.linearize(&out.roots(|a| *a == Applies::All))?;
    out.scope_all(&out.shared.clone())?;
    let guarded: Vec<usize> = (0..out.modules.len())
        .filter(|&m| !out.modules[m].when.is_empty())
        .collect();
    out.guards = (guarded.iter())
        .map(|&m| out.modules[m].when.clone())
        .collect();
    let mut routes = Vec::new();
    for &scope in scopes {
        let uses: Vec<u32> = (0..guarded.len() as u32)
            .filter(|&g| out.modules[guarded[g as usize]].applies.selects(scope))
            .collect();
        let mut picks = vec![Vec::new()];
        for &g in &uses {
            let with: Vec<Vec<u32>> = picks.iter().map(|p| [&p[..], &[g]].concat()).collect();
            picks.extend(with);
        }
        let mut variants = Vec::new();
        for active in picks {
            let off = |m: usize| {
                (guarded.iter().position(|&g| g == m))
                    .is_some_and(|g| !active.contains(&(g as u32)))
            };
            let roots: Vec<usize> = (out.roots(|a| a.selects(scope)).into_iter())
                .filter(|&m| !off(m))
                .collect();
            let order = out.linearize(&roots)?;
            let at = match out.sets.iter().position(|(o, _)| *o == order) {
                Some(at) => at,
                None => {
                    out.scope_all(&order)?;
                    out.sets.push((order, inputs.clone()));
                    out.sets.len() - 1
                }
            };
            variants.push((active, at));
        }
        routes.push((uses, variants));
    }
    let mut whole_sets = Vec::new();
    for members in wholes.iter().map(|m| m.as_slice()).chain([&[][..]]) {
        let order = match members {
            [] => out.shared.clone(),
            _ => out.linearize(&out.roots(|a| members.iter().any(|&l| a.selects(Some(l)))))?,
        };
        out.scope_all(&order)?;
        out.sets.push((order, whole.clone()));
        whole_sets.push(out.sets.len() - 1);
    }
    out.compose();
    Ok((out, routes, whole_sets))
}

fn module<'a>(layers: &[&str], path: &'a str, top: Node<'a>) -> R<Module<'a>> {
    if !top.is(MAP) {
        return Err(fail(top, "module_not_mapping", "expected a mapping"));
    }
    check(top, "module")?;
    let head = get(top, "module").expect("checked");
    let name = get(head, "name").and_then(str).expect("checked");
    let layer = get(head, "layer").and_then(str).expect("checked");
    let rank = layers.iter().position(|l| *l == layer).ok_or_else(|| {
        fail(
            get(head, "layer").unwrap_or(head),
            "unknown_layer",
            format!("layer {layer} is not in pipeline.yaml layers"),
        )
    })?;
    let when =
        (get(head, "applies").and_then(|a| get(a, "when"))).map_or_else(Vec::new, |w| {
            match w.is(SEQ) {
                true => w.children().collect(),
                false => vec![w],
            }
        });
    let applies = match get(head, "applies") {
        None => Applies::Imported,
        Some(v) if str(v) == Some("all") => Applies::All,
        Some(v) if v.is(MAP) => {
            check(v, "applies")?;
            let scope = get(v, "scope").expect("checked");
            Applies::Scopes(str(scope).map_or_else(|| strs(Some(scope)), |one| vec![one]))
        }
        Some(v) => return Err(fail(v, "bad_applies", "applies is all or { scope: ... }")),
    };
    Ok(Module {
        name,
        path,
        layer,
        rank,
        applies,
        when,
        imports: strs(get(head, "imports")),
        top,
        head,
    })
}

impl<'a> Modules<'a> {
    fn roots(&self, select: impl Fn(&Applies) -> bool) -> Vec<usize> {
        (0..self.modules.len())
            .filter(|&at| select(&self.modules[at].applies))
            .collect()
    }

    fn named(&self, from: usize, name: &str) -> R<usize> {
        self.by_name.get(name).copied().ok_or_else(|| {
            let m = &self.modules[from];
            fail(
                get(m.head, "imports").unwrap_or(m.head),
                "unknown_import",
                format!("{}: imports {name}, which no module is", m.path),
            )
        })
    }

    fn linearize(&self, roots: &[usize]) -> R<Vec<usize>> {
        let (mut out, mut path) = (Vec::new(), Vec::new());
        for &root in roots {
            self.visit(root, &mut path, &mut out)?;
        }
        out.sort_by_key(|&m| self.modules[m].rank);
        let mut own = None;
        for &m in &out {
            match (self.modules[m].applies == Applies::All, own) {
                (false, None) => own = Some(m),
                (true, Some(own)) => {
                    return Err(fail(
                        self.modules[m].head,
                        "layer_order",
                        format!(
                            "{} applies to every tree, so its layer comes before {}'s",
                            self.modules[m].name, self.modules[own].name
                        ),
                    ));
                }
                _ => {}
            }
        }
        Ok(out)
    }

    fn visit(&self, m: usize, path: &mut Vec<usize>, out: &mut Vec<usize>) -> R<()> {
        if out.contains(&m) {
            return Ok(());
        }
        if let Some(at) = path.iter().position(|&p| p == m) {
            let cycle: Vec<&str> = (path[at..].iter().chain([&m]))
                .map(|&p| self.modules[p].name)
                .collect();
            let head = self.modules[m].head;
            return Err(fail(
                get(head, "imports")
                    .and_then(|v| v.parent())
                    .unwrap_or(head),
                "import_cycle",
                format!("imports cycle: {}", cycle.join(" -> ")),
            ));
        }
        path.push(m);
        for name in &self.modules[m].imports {
            let import = self.named(m, name)?;
            let (me, it) = (&self.modules[m], &self.modules[import]);
            if it.rank > me.rank {
                return Err(fail(
                    get(me.head, "imports").unwrap_or(me.head),
                    "import_later_layer",
                    format!(
                        "{} (layer {}) imports {name} of the later layer {}",
                        me.name, me.layer, it.layer
                    ),
                ));
            }
            self.visit(import, path, out)?;
        }
        path.pop();
        out.push(m);
        Ok(())
    }

    fn scope_all(&mut self, order: &[usize]) -> R<()> {
        order.iter().try_for_each(|&m| self.scope(m).map(drop))
    }

    fn scope(&mut self, m: usize) -> R<Scope<'a>> {
        if let Some(scope) = self.scopes.get(&m) {
            return Ok(scope.clone());
        }
        let (mut scope, mut shapes) = (Scope::default(), BTreeMap::new());
        for name in self.modules[m].imports.clone() {
            let from = self.scope(self.named(m, name)?)?;
            scope.data.extend(from.data);
            shapes.extend(from.shapes.as_ref().clone());
            scope.fragments.extend(from.fragments);
        }
        let module = &self.modules[m];
        let (path, raw) = (module.path, get(module.top, "data"));
        for (k, v) in section(module.top, "data") {
            let spec = data_spec(datum(v)?.0, raw, &scope.data, 0)
                .map_err(|e| locate(v)(e).context(format!("{path}: data {k}")))?;
            scope.data.insert(k.to_owned(), spec);
        }
        for (head, body) in section(module.top, "shapes") {
            let at = |e: Error| locate(body)(e).context(format!("{path}: shape {head}"));
            let key = body.parent().expect("a value sits in an entry");
            let (replaces, shape, params, _) = signature(key).map_err(at)?;
            let src = match (body.kind(), str(body)) {
                (NULL, _) => "",
                (_, Some(src)) => src,
                (_, None) => {
                    return Err(fail(
                        body,
                        "shape_not_template",
                        format!("{path}: shape {shape} is a template string"),
                    ));
                }
            };
            let fail = |code: &'static str, why: String| {
                fail(key, code, format!("{path}: shape {shape}: {why}"))
            };
            match (shapes.get(&shape), replaces) {
                (Some((from, _)), false) => {
                    return Err(fail(
                        "shape_needs_override",
                        format!(
                            "{} has it already; say `override {shape}` to replace it",
                            self.modules[*from].name
                        ),
                    ));
                }
                (None, true) => {
                    return Err(fail("override_of_nothing", "overrides no shape".into()));
                }
                (Some((_, old)), true) if old.params.len() != params.len() => {
                    let takes = old.params.len();
                    return Err(fail(
                        "override_keeps_arity",
                        format!("the shape takes {takes} parameters"),
                    ));
                }
                (Some(&(from, _)), true) => scope.overrides.push((shape.clone(), from)),
                (None, false) => {}
            }
            let body = (!src.trim().is_empty())
                .then(|| rule(Rule::template, "template", body, src))
                .transpose()
                .map_err(at)?;
            shapes.insert(shape, (m, Shape { params, body }));
        }
        scope.shapes = Arc::new(shapes);
        scope.fragments.extend(section(module.top, "fragments"));
        self.scopes.insert(m, scope.clone());
        Ok(scope)
    }

    fn compose(&mut self) {
        let orders = std::iter::once((None, &self.shared))
            .chain((self.sets.iter().enumerate()).map(|(at, (order, _))| (Some(at as u8), order)));
        let mut composed = HashMap::new();
        for (owner, order) in orders {
            for &m in order {
                let mut mine = self.scopes[&m].shapes.as_ref().clone();
                for &o in order {
                    for (name, base) in &self.scopes[&o].overrides {
                        if mine.get(name).is_some_and(|(from, _)| from == base) {
                            mine.insert(name.clone(), self.scopes[&o].shapes[name].clone());
                        }
                    }
                }
                let shapes = mine.into_iter().map(|(k, (_, s))| (k, s)).collect();
                composed.insert((owner, m), shapes);
            }
        }
        self.composed = composed;
    }

    pub(crate) fn shapes(&self, owner: Option<u8>, m: usize) -> &Shapes {
        &self.composed[&(owner, m)]
    }

    pub(crate) fn origin(&self, m: usize) -> String {
        format!("{} ({})", self.modules[m].name, self.modules[m].layer)
    }

    pub(crate) fn path(&self, m: usize) -> &str {
        self.modules[m].path
    }

    pub(crate) fn name(&self, m: usize) -> &str {
        self.modules[m].name
    }

    pub(crate) fn defines(&self, order: &[usize]) -> Vec<(usize, Node<'a>)> {
        (order.iter())
            .flat_map(|&m| {
                get(self.modules[m].top, "define")
                    .into_iter()
                    .flat_map(move |d| d.children().map(move |e| (m, e)))
            })
            .collect()
    }

    pub(crate) fn data(&self, order: &[usize]) -> R<BTreeMap<String, DataSpec>> {
        let (mut data, mut from) = (BTreeMap::new(), HashMap::<&str, usize>::new());
        for &m in order {
            let module = &self.modules[m];
            for (k, raw) in section(module.top, "data") {
                let extend = datum(raw)?.1;
                if let Some(prior) = from.get(k).map(|&o| &self.modules[o])
                    && prior.rank == module.rank
                    && !extend
                {
                    return Err(fail(
                        raw.parent().unwrap_or(raw),
                        "data_set_twice",
                        format!(
                            "data {k}: {} and {} set it in one layer",
                            prior.name, module.name
                        ),
                    ));
                }
                from.insert(k, m);
                match (extend, data.get_mut(k), self.scopes[&m].data[k].clone()) {
                    (true, Some(DataSpec::List(items)), DataSpec::List(more)) => {
                        for item in more {
                            if !items.contains(&item) {
                                items.push(item);
                            }
                        }
                    }
                    (true, Some(_), _) => {
                        return Err(fail(
                            raw,
                            "extend_joins_lists",
                            format!("{}: data {k}: extend joins two lists", module.path),
                        ));
                    }
                    (_, _, value) => {
                        data.insert(k.to_owned(), value);
                    }
                }
            }
        }
        Ok(data)
    }

    pub(crate) fn rows(&self) -> R<Vec<RowShape>> {
        let mut rows: BTreeMap<&str, Vec<String>> = BTreeMap::new();
        for &m in &self.shared {
            let mut mine: Vec<(&str, Node)> = section(self.modules[m].top, "rows").collect();
            mine.sort_by_key(|(k, _)| *k);
            for (name, values) in mine {
                let list = strs(Some(values)).into_iter().map(str::to_owned).collect();
                if rows.insert(name, list).is_some() {
                    return Err(fail(
                        values.parent().unwrap_or(values),
                        "duplicate_rows",
                        format!("rows {name} is defined twice"),
                    ));
                }
            }
        }
        Ok((rows.into_iter())
            .map(|(name, values)| RowShape {
                name: name.to_owned(),
                values,
            })
            .collect())
    }

    pub(crate) fn stages(&self, order: &[usize], phase: &str) -> R<Vec<(usize, Node<'a>)>> {
        let mut list: Vec<(usize, Node<'a>)> = Vec::new();
        for &m in order {
            let Some(at) = get(self.modules[m].top, "stages").and_then(|s| get(s, phase)) else {
                continue;
            };
            let at_origin = format!("{}: {phase}", self.origin(m));
            let mut found = Vec::new();
            match at.kind() {
                MAP => found.extend(at.children()),
                SEQ if at
                    .children()
                    .any(|i| i.is(MAP) && get(i, "stage").is_some()) =>
                {
                    for item in at.children() {
                        self.stage(&at_origin, m, item, &mut found, 0)?;
                    }
                }
                SEQ => found.push(at),
                NULL => {}
                _ => {
                    return Err(fail(
                        at,
                        "bad_section",
                        format!("{at_origin}: expected stages, groups or rewrites"),
                    ));
                }
            }
            let mut previous: Option<usize> = None;
            for stage in found {
                let name = stage_name(stage, phase);
                let replaces = stage.is(MAP) && flag(stage, "override");
                let fail = |code: &'static str, why: String| {
                    fail(
                        stage,
                        code,
                        format!("{}: {phase}: stage {name}: {why}", self.modules[m].path),
                    )
                };
                let existing = list.iter().position(|(_, p)| stage_name(*p, phase) == name);
                match existing {
                    Some(at) if !replaces => {
                        let other = self.modules[list[at].0].name;
                        return Err(match stage.is(ENTRY) {
                            true => fail(
                                "duplicate_group",
                                format!("{other} has a group of this name"),
                            ),
                            false => fail(
                                "stage_needs_override",
                                format!(
                                    "{other} has it already; say `override: true` to replace it"
                                ),
                            ),
                        });
                    }
                    None if replaces => {
                        return Err(fail("override_of_nothing", "overrides no stage".into()));
                    }
                    _ => {}
                }
                let mut at = list.len();
                if let Some(old) = existing.filter(|_| replaces) {
                    list.remove(old);
                    at = old;
                    previous = previous.map(|p| if p > old { p - 1 } else { p });
                }
                let find = |target: &str| {
                    (list
                        .iter()
                        .position(|(_, p)| stage_name(*p, phase) == target))
                    .ok_or_else(|| {
                        fail(
                            "unknown_stage_anchor",
                            format!("names {target}, which no earlier stage is"),
                        )
                    })
                };
                let anchor = |key| {
                    stage
                        .is(MAP)
                        .then(|| get(stage, key).and_then(str))
                        .flatten()
                };
                at = match (anchor("before"), anchor("after")) {
                    (Some(_), Some(_)) => {
                        return Err(fail(
                            "stage_before_and_after",
                            "says both before and after".into(),
                        ));
                    }
                    (Some(target), None) => find(target)?,
                    (None, Some(target)) => find(target)? + 1,
                    (None, None) if replaces => at,
                    (None, None) => previous.map_or(list.len(), |p| p + 1),
                };
                list.insert(at, (m, stage));
                previous = Some(at);
            }
        }
        Ok(list)
    }

    fn fragment(&self, at: &str, m: usize, used: Node<'_>, depth: usize) -> R<Node<'a>> {
        if depth > 16 {
            return Err(fail(
                used,
                "use_too_deep",
                format!("{at}: use is nested too deep"),
            ));
        }
        let name = text(used);
        (self.scopes[&m].fragments.get(name).copied()).ok_or_else(|| {
            fail(
                used,
                "unknown_fragment",
                format!("{at}: unknown fragment {name}"),
            )
        })
    }

    fn stage(
        &self,
        at: &str,
        m: usize,
        item: Node<'a>,
        out: &mut Vec<Node<'a>>,
        depth: usize,
    ) -> R<()> {
        if !item.is(MAP) {
            return Err(fail(
                item,
                "stage_not_mapping",
                format!("{at}: a stage is a mapping"),
            ));
        }
        let Some(used) = get(item, "use") else {
            return check(item, "stage")
                .map(|()| out.push(item))
                .map_err(|e| e.context(at));
        };
        check(item, "use").map_err(|e| e.context(at))?;
        let items = self.fragment(at, m, used, depth)?;
        if !items.is(SEQ) {
            return Err(fail(
                used,
                "fragment_is_list",
                format!("{at}: fragment {} is a list", text(used)),
            ));
        }
        items
            .children()
            .try_for_each(|item| self.stage(at, m, item, out, depth + 1))
    }

    pub(crate) fn pairs(
        &self,
        at: &str,
        m: usize,
        list: Node<'a>,
        depth: usize,
    ) -> R<Vec<Node<'a>>> {
        if !list.is(SEQ) {
            return Err(fail(
                list,
                "expected_pairs",
                format!("{at}: expected a list of pattern: value pairs"),
            ));
        }
        let mut out = Vec::new();
        for item in list.children() {
            let mut kids = item.children().filter(|_| item.is(MAP));
            let (Some(e), None) = (kids.next(), kids.next()) else {
                return Err(fail(
                    item,
                    "bad_pair",
                    format!("{at}: each entry holds one pattern: value pair"),
                ));
            };
            if text(e) != "use" {
                out.push(e);
                continue;
            }
            let v = parse::first(e);
            if !v.is(STR) {
                return Err(fail(
                    v,
                    "use_names_fragment",
                    format!("{at}: use names a fragment"),
                ));
            }
            let pairs = self.fragment(at, m, v, depth)?;
            out.extend(self.pairs(at, m, pairs, depth + 1)?);
        }
        Ok(out)
    }
}

pub(crate) fn stage_name<'a>(n: Node<'a>, phase: &'a str) -> &'a str {
    match n.kind() {
        ENTRY => text(n),
        SEQ => phase,
        _ => get(n, "stage").and_then(str).unwrap_or_default(),
    }
}

pub(crate) fn stage_rules(n: Node<'_>) -> Option<Node<'_>> {
    match n.kind() {
        ENTRY => Some(parse::first(n)),
        SEQ => Some(n),
        _ => get(n, "rewrite"),
    }
}

const FORMS: &[&str] = &[
    "super",
    "first",
    "every",
    "map",
    "union",
    "intersect",
    "difference",
    "group",
    "reach",
    "attr",
    "text",
];

pub(crate) fn signature(e: Node<'_>) -> R<(bool, String, Vec<String>, bool)> {
    let head = text(e);
    let (replaces, written) = match head.strip_prefix("override ") {
        Some(rest) => (true, rest),
        None => (false, head),
    };
    let parsed = rule(Rule::head, "head", e, written)?;
    let mut parts = parsed.root().children();
    let name = parse::text(parts.next().expect("a head names its definition")).to_owned();
    let mut whole = Vec::new();
    let params = parts
        .map(|p| {
            whole.push(parse::rule(parse::first(p)) == Rule::whole);
            parse::text(p.children().last().expect("a parameter name")).to_owned()
        })
        .collect::<Vec<String>>();
    if whole.iter().skip(1).any(|&w| w) {
        return Err(fail(
            e,
            "whole_set_parameter",
            "only the first parameter takes the whole set",
        ));
    }
    if let Some(taken) = std::iter::once(&name)
        .chain(&params)
        .find(|n| FORMS.contains(&n.as_str()))
    {
        return Err(fail(
            e,
            "reserved_name",
            format!("{taken} is a core form and cannot be redefined"),
        ));
    }
    Ok((replaces, name, params, whole.first() == Some(&true)))
}

pub(crate) fn line(n: Node<'_>) -> R<Parsed> {
    rule(Rule::line, "rule", n, text(n).trim())
}

pub(crate) fn lines(n: Node<'_>) -> R<Vec<Parsed>> {
    let src = text(n).trim();
    let lowered = descent(src).map_err(|why| fail(n, "bad_descent", why))?;
    let alternatives = alternatives(lowered.as_deref().unwrap_or(src));
    if lowered.is_none() && alternatives.len() == 1 {
        return Ok(vec![line(n)?]);
    }
    alternatives
        .iter()
        .map(|alt| parse::parse(Rule::line, "rule", alt, crate::syntax::yaml::origin(n)))
        .collect()
}

fn descent(src: &str) -> Result<Option<String>, &'static str> {
    let end = src.find(" when ").unwrap_or(src.len());
    let bytes = src.as_bytes();
    let (mut quote, mut depth) = (None, 0);
    for i in 0..end {
        match (quote, bytes[i]) {
            (Some(q), b) if b == q => quote = None,
            (Some(_), _) => {}
            (None, b @ (b'"' | b'\'')) => quote = Some(b),
            (None, b'(') => depth += 1,
            (None, b')') => depth -= 1,
            (None, b'*') if src[i..].starts_with("**") => {
                if depth != 1 {
                    return Err("a descent sits directly under the rule's root node");
                }
                let slash = i + src[i..].find('/').ok_or("a descent is **/(pattern)")?;
                let stop = src[i + 2..slash].strip_prefix('!');
                let close = balanced(&src[slash + 1..end]).ok_or("a descent is **/(pattern)")?;
                let inner = &src[slash + 1..slash + 1 + close];
                if inner.contains('$') || src[slash + 1 + close..].contains("**") {
                    return Err("a descent holds no captures and appears once");
                }
                if end != src.len() {
                    return Err("a rule with a descent has no when");
                }
                let reach = match stop {
                    Some(stop) => format!("reach($DESCENT, child, '({stop})')"),
                    None => "reach($DESCENT, child)".to_owned(),
                };
                let head = src[..i].trim_end();
                let tail = &src[slash + 1 + close..];
                return Ok(Some(format!(
                    "$DESCENT:{head}{tail} when intersect({reach}, '{inner}')"
                )));
            }
            _ => {}
        }
    }
    Ok(None)
}

fn balanced(src: &str) -> Option<usize> {
    let (mut depth, mut quote) = (0, false);
    for (i, b) in src.bytes().enumerate() {
        match (quote, b) {
            (_, b'"') => quote = !quote,
            (true, _) => {}
            (false, b'(') => depth += 1,
            (false, b')') if depth == 1 => return Some(i + 1),
            (false, b')') => depth -= 1,
            _ => {}
        }
    }
    None
}

pub(crate) fn alternatives(src: &str) -> Vec<String> {
    let end = src.find(" when ").unwrap_or(src.len());
    let bytes = src.as_bytes();
    let mut quote = None;
    for (i, &b) in bytes[..end].iter().enumerate() {
        match (quote, b) {
            (Some(q), _) if b == q => quote = None,
            (Some(_), _) => {}
            (None, b'"' | b'\'') => quote = Some(b),
            (None, b'(') => {
                let len = bytes[i + 1..end]
                    .iter()
                    .position(|&c| !(c.is_ascii_alphanumeric() || matches!(c, b'_' | b'.' | b'|')))
                    .unwrap_or(end - i - 1);
                let head = &src[i + 1..i + 1 + len];
                if head.contains('|') {
                    return head
                        .split('|')
                        .flat_map(|kind| {
                            alternatives(&format!("{}({kind}{}", &src[..i], &src[i + 1 + len..]))
                        })
                        .collect();
                }
            }
            _ => {}
        }
    }
    vec![src.to_owned()]
}

pub(crate) fn expression(n: Node<'_>) -> R<Parsed> {
    rule(Rule::value, "expression", n, text(n))
}

fn datum(v: Node<'_>) -> R<(Node<'_>, bool)> {
    match v.is(MAP) {
        true => {
            let items = get(v, "items")
                .ok_or_else(|| fail(v, "extend_needs_items", "an extended list gives its items"))?;
            Ok((items, flag(v, "extend")))
        }
        false => Ok((v, false)),
    }
}

fn data_spec(
    v: Node<'_>,
    raw: Option<Node<'_>>,
    used: &BTreeMap<String, DataSpec>,
    depth: usize,
) -> R<DataSpec> {
    if depth > 16 {
        return Err(fail(
            v,
            "data_too_deep",
            "data references are nested too deep",
        ));
    }
    Ok(match v.kind() {
        BOOL => DataSpec::Bool(text(v) == "true"),
        NUM => DataSpec::Num(
            (text(v).parse::<u32>()).map_err(|_| fail(v, "bad_number", "a number is a u32"))?,
        ),
        STR => match text(v).strip_prefix('%') {
            Some(r) => match raw.and_then(|raw| get(raw, r)) {
                Some(found) => data_spec(datum(found)?.0, raw, used, depth + 1)?,
                None => (used.get(r).cloned())
                    .ok_or_else(|| fail(v, "unknown_data", format!("unknown data %{r}")))?,
            },
            None => DataSpec::Str(text(v).to_owned()),
        },
        SEQ => {
            let mut out = Vec::new();
            for item in v.children() {
                let spliced = str(item).is_some_and(|s| s.starts_with('%'));
                match (spliced, data_spec(item, raw, used, depth)?) {
                    (true, DataSpec::List(items)) => out.extend(items),
                    (_, one) => out.push(one),
                }
            }
            DataSpec::List(out)
        }
        _ => {
            return Err(fail(
                v,
                "bad_data",
                "data is a bool, number, string or list",
            ));
        }
    })
}
