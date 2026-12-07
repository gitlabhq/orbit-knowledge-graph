use std::sync::Arc;

use rustc_hash::FxHashMap;

use crate::base::{Error, Loc, Val, intern};
use crate::eval::{Body, Case, Cx, Function, Native, Program, Scope};
use crate::load::{self, Y};
use crate::store::{Block, Store};
use crate::tree::NONE;
use crate::{Meter, Stop};

pub struct Pass {
    pub name: String,
    pub before: Option<String>,
    pub after: Option<String>,
    pub repeat: bool,
    pub mounted: bool,
    pub groups: Vec<Arc<Vec<Case>>>,
}

pub struct Phase {
    pub name: String,
    pub walks: Vec<u32>,
    pub children_first: bool,
}

pub struct Plan {
    pub program: Program,
    pub phases: Vec<Phase>,
    pub passes: Vec<Vec<Vec<Pass>>>,
    pub scope_names: Vec<String>,
    pub settings: Vec<FxHashMap<String, Vec<Vec<String>>>>,
    pub failures: FxHashMap<String, String>,
}

struct Module {
    name: String,
    applies: Option<String>,
    imports: Vec<String>,
    y: Y,
}

enum Named {
    Fn(u32, bool),
    List(Y),
}

pub fn plan(
    pipeline: &str,
    modules: &[(&str, &str)],
    natives: &[(String, Native)],
    scopes: &[(String, Vec<String>)],
) -> Result<Plan, Error> {
    let p = load::yaml("pipeline.yaml", pipeline)?;
    let edges = p.get("edges").map(Y::strs).unwrap_or_default();
    let scope_kinds = p
        .get("scopes")
        .map(Y::strs)
        .unwrap_or_default()
        .iter()
        .map(|s| intern(s))
        .collect();
    let phases: Vec<Phase> = p
        .get("phases")
        .map(Y::list)
        .unwrap_or_default()
        .into_iter()
        .map(|ph| Phase {
            name: ph
                .get("name")
                .map(|n| n.str().to_owned())
                .unwrap_or_default(),
            walks: ph
                .get("walks")
                .map(Y::strs)
                .unwrap_or_default()
                .iter()
                .map(|s| intern(s))
                .collect(),
            children_first: ph.get("order").is_some_and(|o| o.str() == "children_first"),
        })
        .collect();
    let mut failures = FxHashMap::default();
    if let Some(f) = p.get("failures") {
        for (k, v) in f.map() {
            match v {
                Y::Map(m) => {
                    failures.extend(m.iter().map(|(a, b)| (a.clone(), b.str().to_owned())))
                }
                _ => {
                    failures.insert(k.clone(), v.str().to_owned());
                }
            }
        }
    }
    let mut mods = Vec::new();
    for (path, text) in modules {
        let y = load::yaml(path, text)?;
        let head = y.get("module").cloned().unwrap_or(Y::Map(Vec::new()));
        let applies = match head.get("applies") {
            Some(Y::Str(s)) if s == "all" => Some(String::new()),
            Some(a @ Y::Map(_)) if a.get("when").is_none() => {
                a.get("scope").map(|s| s.str().to_owned())
            }
            _ => None,
        };
        mods.push(Module {
            name: head
                .get("name")
                .map(|n| n.str().to_owned())
                .unwrap_or_default(),
            applies,
            imports: head.get("imports").map(Y::strs).unwrap_or_default(),
            y,
        });
    }
    let mut functions: Vec<Function> = Vec::new();
    let mut base = Scope::default();
    for (name, f) in natives {
        base.names.insert(intern(name), functions.len() as u32);
        functions.push(Function::Native(*f));
    }
    let mut named: Vec<Vec<(String, Named)>> = Vec::new();
    for m in &mods {
        let mut out = Vec::new();
        for (k, body) in m.y.get("define").map(Y::map).unwrap_or_default() {
            let (ov, name, params) = load::sig(k)?;
            match body {
                Y::List(_) => out.push((name, Named::List(body.clone()))),
                _ => {
                    let d = load::define(&name, params, body)
                        .map_err(|e| Error::new("rule", format!("{}: {name}: {e}", m.name)))?;
                    out.push((name, Named::Fn(functions.len() as u32, ov)));
                    functions.push(Function::Define(d));
                }
            }
        }
        named.push(out);
    }
    let root = intern("ROOT");
    let mut compiled: FxHashMap<usize, Arc<Vec<Case>>> = FxHashMap::default();
    let mut program_scopes = Vec::new();
    let mut passes = Vec::new();
    let mut scope_names = Vec::new();
    let mut settings = Vec::new();
    let all: Vec<(String, Vec<String>)> = std::iter::once((String::new(), Vec::new()))
        .chain(scopes.iter().cloned())
        .collect();
    for (scope, _) in &all {
        let mut order: Vec<usize> = (0..mods.len())
            .filter(|&i| mods[i].applies.as_deref() == Some(""))
            .collect();
        let langs: Vec<usize> = (0..mods.len())
            .filter(|&i| !scope.is_empty() && mods[i].applies.as_deref() == Some(scope.as_str()))
            .collect();
        let mut stack: Vec<String> = langs
            .iter()
            .flat_map(|&i| mods[i].imports.clone())
            .collect();
        let mut shared = Vec::new();
        while let Some(n) = stack.pop() {
            if let Some(i) = mods.iter().position(|m| m.name == n) {
                if !shared.contains(&i) && !langs.contains(&i) {
                    shared.push(i);
                    stack.extend(mods[i].imports.iter().rev().cloned());
                }
            }
        }
        shared.sort();
        order.extend(shared);
        order.extend(langs);
        let mut sc = base.clone();
        let mut lists: FxHashMap<String, &Y> = FxHashMap::default();
        let mut raw: FxHashMap<String, Vec<Y>> = FxHashMap::default();
        for &i in &order {
            for (k, v) in mods[i].y.get("data").map(Y::map).unwrap_or_default() {
                let k = k.strip_prefix("override ").unwrap_or(k).to_owned();
                let prev = raw.get(&k).cloned().unwrap_or_default();
                let mut vals = Vec::new();
                for x in v.list() {
                    match x.str().strip_prefix('%') {
                        Some(r) => match r.strip_prefix("shared.") {
                            Some(_) => vals.extend(prev.iter().cloned()),
                            None => vals.extend(raw.get(r).cloned().unwrap_or_default()),
                        },
                        None => vals.push(x.clone()),
                    }
                }
                raw.insert(k, vals);
            }
            for (name, n) in &named[i] {
                match n {
                    Named::Fn(f, ov) => {
                        let s = intern(name);
                        if let Some(prev) = sc.names.insert(s, *f) {
                            if *ov {
                                sc.names.insert(intern(&format!("shared.{name}")), prev);
                            }
                        }
                    }
                    Named::List(y) => {
                        lists.insert(name.clone(), y);
                    }
                }
            }
        }
        let mut set: FxHashMap<String, Vec<Vec<String>>> = FxHashMap::default();
        for (k, v) in &raw {
            sc.data
                .insert(intern(k), v.iter().map(|x| intern(x.str())).collect());
            set.insert(k.clone(), v.iter().map(|x| x.strs()).collect());
        }
        settings.push(set);
        let mut per_phase = Vec::new();
        for ph in &phases {
            let mut list: Vec<Pass> = Vec::new();
            for &i in &order {
                let Some(ps) = mods[i].y.get("phases").and_then(|p| p.get(&ph.name)) else {
                    continue;
                };
                for pass in ps.list().iter().flat_map(|p| match p {
                    Y::Str(n) => lists.get(n).map_or(Vec::new(), |y| y.list()),
                    _ => vec![*p],
                }) {
                    let mut groups = Vec::new();
                    for r in pass.get("rules").map(Y::list).unwrap_or_default() {
                        rules(
                            r,
                            &lists,
                            &sc,
                            &functions,
                            root,
                            &mut compiled,
                            &mut groups,
                            0,
                        )?;
                    }
                    let field = |k: &str| pass.get(k).map(|v| v.str().to_owned());
                    list.push(Pass {
                        name: field("name").unwrap_or_default(),
                        before: field("before"),
                        after: field("after"),
                        repeat: field("repeat").is_some_and(|v| v == "true"),
                        mounted: field("mounted").is_some_and(|v| v == "true"),
                        groups,
                    });
                }
            }
            per_phase.push(arrange(list));
        }
        passes.push(per_phase);
        program_scopes.push(sc);
        scope_names.push(scope.clone());
    }
    for (i, (_, sees)) in all.iter().enumerate() {
        let mut v: Vec<u32> = sees
            .iter()
            .filter_map(|s| scope_names.iter().position(|n| n == s))
            .map(|x| x as u32)
            .collect();
        v.push(i as u32);
        program_scopes[i].sees = v;
    }
    Ok(Plan {
        program: Program {
            functions,
            scopes: program_scopes,
            edges,
            scope_kinds,
            root,
        },
        phases,
        passes,
        scope_names,
        settings,
        failures,
    })
}

#[allow(clippy::too_many_arguments)]
fn rules(
    r: &Y,
    lists: &FxHashMap<String, &Y>,
    sc: &Scope,
    functions: &[Function],
    root: u32,
    compiled: &mut FxHashMap<usize, Arc<Vec<Case>>>,
    out: &mut Vec<Arc<Vec<Case>>>,
    depth: usize,
) -> Result<(), Error> {
    if depth > 16 {
        return Ok(());
    }
    match r {
        Y::Map(_) if r.get("rules").is_some() => {
            let mut inner = Vec::new();
            rules(
                &r.get("rules").cloned().unwrap_or(Y::List(Vec::new())),
                lists,
                sc,
                functions,
                root,
                compiled,
                &mut inner,
                depth + 1,
            )?;
            out.push(Arc::new(
                inner.iter().flat_map(|g| g.iter().cloned()).collect(),
            ));
        }
        Y::Map(m) => {
            let key = r as *const Y as usize;
            if let Some(c) = compiled.get(&key) {
                out.push(c.clone());
                return Ok(());
            }
            let c = Arc::new(load::cases(m, root)?);
            compiled.insert(key, c.clone());
            out.push(c);
        }
        Y::Str(name) => {
            if let Some(y) = lists.get(name) {
                for x in y.list() {
                    rules(x, lists, sc, functions, root, compiled, out, depth + 1)?;
                }
            } else if let Some(&f) = sc.names.get(&intern(name)) {
                if let Function::Define(d) = &functions[f as usize] {
                    if let Body::Cases(c) = &d.body {
                        out.push(Arc::new(c.clone()));
                    }
                }
            }
        }
        Y::List(l) => {
            for x in l {
                rules(x, lists, sc, functions, root, compiled, out, depth + 1)?;
            }
        }
    }
    Ok(())
}

fn arrange(mut list: Vec<Pass>) -> Vec<Pass> {
    for i in 0..list.len() {
        let (before, after, name) = (
            list[i].before.clone(),
            list[i].after.clone(),
            list[i].name.clone(),
        );
        let Some(at) = list.iter().position(|p| p.name == name) else {
            continue;
        };
        if let Some(b) = before {
            if let Some(j) = list.iter().position(|p| p.name == b) {
                if j < at {
                    let p = list.remove(at);
                    list.insert(j, p);
                }
            }
        }
        if let Some(a) = after {
            if let Some(j) = list.iter().rposition(|p| p.name == a) {
                if j > at {
                    let p = list.remove(at);
                    list.insert(j, p);
                }
            }
        }
    }
    list
}

pub fn walk(
    plan: &Plan,
    store: &mut Store,
    out: &mut Vec<u8>,
    mounts: &mut Vec<(Loc, String, String)>,
    meter: &Meter,
) -> Result<(), Stop> {
    for (pi, phase) in plan.phases.iter().enumerate() {
        let mut seen: Vec<Option<Vec<(Block, u64)>>> = vec![None; store.files.len()];
        let mut chunks = vec![Vec::new(); seen.len()];
        while let Some(f) = (0..seen.len()).find(|&f| {
            phase.walks.contains(&store.files[f].set)
                && seen[f]
                    .as_ref()
                    .is_none_or(|r| r.iter().any(|(b, v)| store.version(*b) != *v))
        }) {
            meter.spend()?;
            let scope = store.files[f].scope as usize;
            let mut reads = Vec::new();
            chunks[f].clear();
            for pass in &plan.passes[scope][pi] {
                if pass.mounted || pass.groups.is_empty() {
                    continue;
                }
                while run_pass(
                    plan,
                    store,
                    &mut chunks[f],
                    mounts,
                    f as u32,
                    scope,
                    pass,
                    phase.children_first,
                    &mut reads,
                ) && pass.repeat
                {}
            }
            seen[f] = Some(reads);
        }
        out.extend(chunks.concat());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_pass(
    plan: &Plan,
    store: &mut Store,
    out: &mut Vec<u8>,
    mounts: &mut Vec<(Loc, String, String)>,
    f: u32,
    scope: usize,
    pass: &Pass,
    children_first: bool,
    reads: &mut Vec<(Block, u64)>,
) -> bool {
    let order = store.files[f as usize].tree.order(children_first);
    let mut changed = false;
    let mut cx = Cx {
        program: &plan.program,
        store,
        anchor: Loc::default(),
        scope,
        reads: vec![Vec::new()],
        busy: Default::default(),
        cyclic: false,
        out,
        mounts,
        steps: 0,
    };
    let root = plan.program.root;
    for n in order {
        for g in &pass.groups {
            let tree = &cx.store.files[f as usize].tree;
            if tree.nodes[n as usize].parent == NONE && tree.root != n {
                break;
            }
            let at = Loc { tree: f, node: n };
            cx.anchor = at;
            let env = vec![(root, Val::Node(at).one())];
            let v = cx.cases(g, &env);
            let new: Vec<u32> = v
                .iter()
                .filter_map(|x| x.loc())
                .filter(|l| l.tree == f)
                .map(|l| l.node)
                .collect();
            if new.is_empty() || new == [n] {
                continue;
            }
            cx.store.tree_mut(f).replace(n, &new);
            changed = true;
            break;
        }
    }
    reads.extend(
        cx.reads
            .pop()
            .into_iter()
            .flatten()
            .filter(|r| matches!(r.0, Block::Edge(..))),
    );
    changed
}
