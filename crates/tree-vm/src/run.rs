use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};

use crate::base::{Error, Loc, Val, intern};
use crate::eval::{Body, Case, Cx, Function, Native, Program, Scope};
use crate::load::{self, Y};
use crate::store::{Block, Edge, Reads, Store};
use crate::term::Elem;
use crate::tree::{NONE, Tree};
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
    pub variants: FxHashMap<u32, Vec<Vec<Elem>>>,
    pub mount_kind: u32,
    pub settings: Vec<FxHashMap<String, Vec<Vec<String>>>>,
    pub failures: FxHashMap<String, String>,
}

struct Module {
    name: String,
    applies: Option<Vec<String>>,
    when: Vec<Elem>,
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
        let applies = head.get("applies");
        let when = applies
            .and_then(|a| a.get("when"))
            .map(Y::strs)
            .unwrap_or_default()
            .iter()
            .map(|s| load::pattern(s))
            .collect::<Result<_, _>>()?;
        let applies = match applies {
            Some(Y::Str(s)) if s == "all" => Some(Vec::new()),
            Some(a) => a.get("scope").map(Y::strs),
            None => None,
        };
        mods.push(Module {
            name: head
                .get("name")
                .map(|n| n.str().to_owned())
                .unwrap_or_default(),
            applies,
            when,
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
    let mut sees_of = Vec::new();
    let mut variants = FxHashMap::default();
    let all: Vec<(String, Vec<String>)> = std::iter::once((String::new(), Vec::new()))
        .chain(scopes.iter().cloned())
        .collect();
    let applies = |i: usize, scope: &str| {
        mods[i]
            .applies
            .as_ref()
            .is_some_and(|a| !scope.is_empty() && a.iter().any(|x| x == scope))
    };
    for (scope, sees) in &all {
        let conds: Vec<usize> = (0..mods.len())
            .filter(|&i| applies(i, scope) && !mods[i].when.is_empty())
            .collect();
        if !conds.is_empty() {
            variants.insert(
                scope_names.len() as u32,
                conds.iter().map(|&i| mods[i].when.clone()).collect(),
            );
        }
        for mask in 0..1usize << conds.len() {
            let mut order: Vec<usize> = (0..mods.len())
                .filter(|&i| mods[i].applies.as_ref().is_some_and(|a| a.is_empty()))
                .collect();
            let langs: Vec<usize> = (0..mods.len())
                .filter(|&i| {
                    applies(i, scope)
                        && conds
                            .iter()
                            .position(|&c| c == i)
                            .is_none_or(|b| mask >> b & 1 == 1)
                })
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
            sees_of.push(sees.clone());
        }
    }
    for (i, sees) in sees_of.iter().enumerate() {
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
        variants,
        mount_kind: intern(
            p.get("modules")
                .and_then(|m| m.get("core"))
                .and_then(|m| m.get("kinds"))
                .and_then(|m| m.get("mount"))
                .map_or("", Y::str),
        ),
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

pub type Mount<'a> = dyn Fn(u32, &str, &str, &str) -> Option<(Tree, u32)> + 'a;

fn cx<'a>(plan: &'a Plan, store: &'a mut Store, out: &'a mut Vec<u8>, scope: usize) -> Cx<'a> {
    Cx {
        program: &plan.program,
        store,
        anchor: Loc::default(),
        scope,
        reads: vec![Default::default()],
        busy: FxHashMap::default(),
        cyclic: usize::MAX,
        out,
        mounts: Vec::new(),
        staged: Vec::new(),
        wrote: Vec::new(),
        steps: 0,
    }
}

pub fn walk(
    plan: &Plan,
    store: &mut Store,
    out: &mut Vec<u8>,
    mount: &Mount<'_>,
    meter: &Meter,
) -> Result<(), Stop> {
    for (&base, conds) in &plan.variants {
        let files: Vec<usize> = (0..store.files.len())
            .filter(|&f| store.files[f].scope == base)
            .collect();
        let mut mask = 0;
        let mut sink = Vec::new();
        let mut c = cx(plan, store, &mut sink, base as usize);
        for (b, terms) in conds.iter().enumerate() {
            let hit = files.iter().any(|&f| {
                let order = c.store.files[f]
                    .tree
                    .order(c.store.files[f].tree.root, false);
                order.into_iter().any(|n| {
                    terms.iter().any(|t| {
                        c.matches(
                            t,
                            Loc {
                                tree: f as u32,
                                node: n,
                            },
                            &mut Vec::new(),
                        )
                    })
                })
            });
            mask |= (hit as u32) << b;
        }
        for f in files {
            store.files[f].scope = base + mask;
        }
    }
    for (pi, phase) in plan.phases.iter().enumerate() {
        let n = store.files.len();
        let mut seen: Vec<Option<Reads>> = vec![None; n];
        let mut chunks = vec![Vec::new(); n];
        let mut wrote: Vec<Vec<_>> = vec![Vec::new(); n];
        loop {
            let stale: Vec<usize> = (0..n)
                .filter(|&f| {
                    phase.walks.contains(&store.files[f].set)
                        && seen[f]
                            .as_ref()
                            .is_none_or(|r| r.iter().any(|(b, v)| store.version(*b) != *v))
                })
                .collect();
            if stale.is_empty() {
                break;
            }
            let mut changes = Vec::new();
            for f in stale {
                meter.spend()?;
                let host = store.files[f].scope as usize;
                let mut reads = Reads::default();
                chunks[f].clear();
                let old = std::mem::take(&mut wrote[f]);
                let mut regions = vec![(NONE, host, None)];
                let mut i = 0;
                while let Some(&(start, scope, outer)) = regions.get(i) {
                    let own = plan.passes[scope][pi].iter().filter(|p| !p.mounted);
                    let hosted = outer
                        .map(|o: usize| plan.passes[o][pi].iter().filter(|p| p.mounted))
                        .into_iter()
                        .flatten();
                    for pass in hosted.chain(own) {
                        while run_pass(
                            plan,
                            store,
                            (&mut chunks[f], &mut wrote[f]),
                            mount,
                            (f as u32, start, scope),
                            pass,
                            phase.children_first,
                            &mut reads,
                        ) && pass.repeat
                        {}
                    }
                    if i == 0 {
                        let mounts = &store.files[f].tree.mounts;
                        regions.extend(mounts.iter().map(|&(m, s)| (m, s as usize, Some(host))));
                    }
                    i += 1;
                }
                let new: FxHashSet<_> = wrote[f].iter().copied().collect();
                let had: FxHashSet<_> = old.iter().copied().collect();
                changes.extend(
                    wrote[f]
                        .iter()
                        .filter(|w| !had.contains(w))
                        .map(|&w| (w, true)),
                );
                changes.extend(
                    old.into_iter()
                        .filter(|w| !new.contains(w))
                        .map(|w| (w, false)),
                );
                seen[f] = Some(reads);
            }
            for ((k, from, e), add) in changes {
                let n = store.owners.entry((k, from, e)).or_default();
                if add {
                    *n += 1;
                    store.link(k, from, e);
                } else {
                    *n = n.saturating_sub(1);
                    if *n == 0 {
                        store.unlink(k, from, e);
                    }
                }
            }
        }
        out.extend(chunks.concat());
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn run_pass(
    plan: &Plan,
    store: &mut Store,
    (out, wrote): (&mut Vec<u8>, &mut Vec<(u16, Loc, Edge)>),
    mount: &Mount<'_>,
    (f, start, scope): (u32, u32, usize),
    pass: &Pass,
    children_first: bool,
    reads: &mut Reads,
) -> bool {
    if pass.groups.is_empty() {
        return false;
    }
    let tree = &store.files[f as usize].tree;
    let order = tree.order(
        if start == NONE { tree.root } else { start },
        children_first,
    );
    let mut changed = false;
    let mut cx = cx(plan, store, out, scope);
    let root = plan.program.root;
    for n in order {
        for g in &pass.groups {
            let tree = &cx.store.files[f as usize].tree;
            let node = &tree.nodes[n as usize];
            if node.parent == NONE && tree.root != n {
                break;
            }
            let kind = node.spec.kind;
            if g.iter()
                .all(|c| c.kinds.as_ref().is_some_and(|k| !k.contains(&kind)))
            {
                continue;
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
            cx.apply_staged();
            cx.store.tree_mut(f).replace(n, &new);
            changed = true;
            break;
        }
        cx.apply_staged();
        for (seat, text, grammar) in std::mem::take(&mut cx.mounts) {
            let name = cx.store.files[seat.tree as usize].tree.name.clone();
            if let Some((t, s)) = mount(scope as u32, &grammar, &name, &text) {
                let tree = cx.store.tree_mut(seat.tree);
                tree.graft(seat.node, plan.mount_kind, &t, s);
            }
        }
    }
    wrote.append(&mut cx.wrote);
    reads.extend(
        cx.reads
            .pop()
            .into_iter()
            .flatten()
            .filter(|r| matches!(r.0, Block::Edge(..))),
    );
    changed
}
