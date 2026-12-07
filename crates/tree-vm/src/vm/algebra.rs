use std::cmp::Ordering;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::id::Id;
use crate::exec::res::{Of, WHOLE};
use crate::modules::text::Attr;
use crate::program::Scratch;
use crate::program::expr::{Each, Expr, Reduce, Step, TextOp};
use crate::program::host::{SETS, UNDER};
use crate::tree::value::{Distinct, Loc, Val, Vals};
use crate::tree::{split, tree_id};
use crate::vm::Vm;

impl Vm<'_> {
    pub(super) fn algebra(&mut self, expr: &Expr, env: &mut [Vals]) -> Vals {
        match expr {
            Expr::Union(parts) => {
                let mut out = Distinct::default();
                for part in parts {
                    out.extend(self.value(part, env));
                }
                out.into_vals()
            }
            Expr::Intersect(parts) => {
                let Some((head, rest)) = parts.split_first() else {
                    return Vals::new();
                };
                let mut out = self.value(head, env);
                for part in rest {
                    if out.is_empty() {
                        break;
                    }
                    let keep: FxHashSet<Val> = self.value(part, env).into_iter().collect();
                    out.retain(|v| keep.contains(v));
                }
                out.into_iter().collect::<Distinct>().into_vals()
            }
            Expr::Difference(a, b) => {
                let a = self.value(a, env);
                if a.is_empty() {
                    return a;
                }
                let drop: FxHashSet<Val> = self.value(b, env).into_iter().collect();
                (self.view.meter.each(a))
                    .filter(|v| !drop.contains(v))
                    .collect::<Distinct>()
                    .into_vals()
            }
            Expr::Each(each, list, slot, body) => {
                self.each(*each, list, usize::from(*slot), body, env)
            }
            Expr::Group { set, key, reduce } => self.group(set, key, reduce, env),
            Expr::Reach {
                start,
                step,
                each,
                depth,
                by,
                stop,
            } => {
                let keys: Vec<u32> = match by {
                    Some(by) => (self.value(by, env).into_iter())
                        .filter_map(|k| self.text(k))
                        .collect(),
                    None => Vec::new(),
                };
                match *step {
                    Step::Index(ix, region) => {
                        let from: Vec<Loc> = self
                            .value(start, env)
                            .iter()
                            .filter_map(|v| v.loc())
                            .collect();
                        self.lookup(region, ix, &from, &keys, *stop)
                    }
                    step => self.reach(start, step, &keys, each.as_ref(), *depth, *stop, env),
                }
            }
            Expr::Matches(set, ix, keep) => {
                let set = self.value(set, env);
                self.matches_pattern(&set, *ix, *keep)
            }
            Expr::Text(value, op) => self.text_op(value, op, env),
            Expr::Attr(set, attr) => self.attr(set, *attr, env),
            _ => unreachable!("not an algebra form"),
        }
    }

    fn bind(&mut self, env: &mut [Vals], slot: usize, vals: Vals, body: &Expr) -> Vals {
        env[slot] = vals;
        self.value(body, env)
    }

    fn each(
        &mut self,
        each: Each,
        list: &Expr,
        slot: usize,
        body: &Expr,
        env: &mut [Vals],
    ) -> Vals {
        let list = self.value(list, env);
        let saved = std::mem::take(&mut env[slot]);
        let mut out = Distinct::default();
        for &v in &list {
            let alive = match each {
                Each::Map => self.view.meter.tick(),
                _ => !self.view.meter.killed(),
            };
            if !alive {
                env[slot] = saved;
                return Vals::new();
            }
            let got = self.bind(env, slot, v.one(), body);
            match each {
                Each::First if !got.is_empty() => {
                    env[slot] = saved;
                    return got;
                }
                Each::First => {}
                Each::Map => out.extend(got),
            }
        }
        env[slot] = saved;
        out.into_vals()
    }

    fn group(
        &mut self,
        set: &Expr,
        key: &(u16, Box<Expr>),
        reduce: &Reduce,
        env: &mut [Vals],
    ) -> Vals {
        let set = self.value(set, env);
        let kslot = usize::from(key.0);
        let saved = std::mem::take(&mut env[kslot]);
        let mut at: FxHashMap<u32, usize> = FxHashMap::default();
        let mut groups: Vec<Distinct> = Vec::new();
        for &v in &set {
            if !self.view.meter.tick() {
                env[kslot] = saved;
                return Vals::new();
            }
            for k in self.bind(env, kslot, v.one(), &key.1) {
                let Some(k) = self.text(k) else { continue };
                let n = *at.entry(k).or_insert_with(|| {
                    groups.push(Distinct::default());
                    groups.len() - 1
                });
                groups[n].push(v);
            }
        }
        env[kslot] = saved;
        let mut out = Distinct::default();
        for group in groups {
            let members = group.into_vals();
            match reduce {
                Reduce::Only if members.len() == 1 => out.push(members[0]),
                Reduce::Only => {}
                Reduce::Count => out.push(Val::Int(members.len() as u32)),
                Reduce::Each(slot, body) => {
                    let slot = usize::from(*slot);
                    let saved = std::mem::take(&mut env[slot]);
                    out.extend(self.bind(env, slot, members, body));
                    env[slot] = saved;
                }
                Reduce::Min(slot, body) | Reduce::Max(slot, body) => {
                    let want = match reduce {
                        Reduce::Min(..) => Ordering::Less,
                        _ => Ordering::Greater,
                    };
                    let slot = usize::from(*slot);
                    let saved = std::mem::take(&mut env[slot]);
                    let mut best: Option<(Val, Option<Val>)> = None;
                    for &m in &members {
                        let by = self.bind(env, slot, m.one(), body).first().copied();
                        if best.is_none_or(|(_, b)| self.order(by, b) == want) {
                            best = Some((m, by));
                        }
                    }
                    env[slot] = saved;
                    out.extend(best.map(|(m, _)| m));
                }
            }
        }
        out.into_vals()
    }

    fn order(&self, a: Option<Val>, b: Option<Val>) -> Ordering {
        let names = &self.symbols().syms;
        let name = |v| self.text(v).map_or("", |s| names.name(s));
        match (a, b) {
            (Some(Val::Int(a)), Some(Val::Int(b))) => a.cmp(&b),
            (Some(a), Some(b)) => name(a).cmp(name(b)),
            (a, b) => b.is_none().cmp(&a.is_none()).reverse(),
        }
    }

    fn reach(
        &mut self,
        start: &Expr,
        step: Step,
        keys: &[u32],
        each: Option<&(u16, Box<Expr>)>,
        depth: Option<u32>,
        stop: Option<u32>,
        env: &mut [Vals],
    ) -> Vals {
        let start = self.value(start, env);
        let mut seen: FxHashSet<Val> = FxHashSet::default();
        let mut frontier: Vec<Loc> = start.iter().filter_map(|v| v.loc()).collect();
        let saved = each.map(|(slot, _)| std::mem::take(&mut env[usize::from(*slot)]));
        let (mut all, mut found) = (Distinct::default(), Vals::new());
        let mut level = 0;
        while !frontier.is_empty() && depth.is_none_or(|d| level < d) {
            level += 1;
            let mut next = Vals::new();
            for at in std::mem::take(&mut frontier) {
                if !self.view.meter.tick() {
                    next.clear();
                    break;
                }
                self.step(step, keys, at, &mut |v| {
                    if seen.insert(v) {
                        next.push(v);
                    }
                });
            }
            frontier = match stop {
                None => next.iter().filter_map(|v| v.loc()).collect(),
                Some(ix) => (self.matches_pattern(&next, ix, false).iter())
                    .filter_map(|v| v.loc())
                    .collect(),
            };
            match each {
                Some((slot, body)) if !next.is_empty() => {
                    found = self.bind(env, usize::from(*slot), next, body);
                    if !found.is_empty() {
                        break;
                    }
                }
                _ => all.extend(next),
            }
        }
        match (each, saved) {
            (Some((slot, _)), Some(saved)) => {
                env[usize::from(*slot)] = saved;
                found
            }
            _ => all.into_vals(),
        }
    }

    fn step(&mut self, step: Step, keys: &[u32], at: Loc, out: &mut dyn FnMut(Val)) {
        let node = |l: Loc| Val::Node(l);
        match step {
            Step::By(kind, slot) => {
                for &k in keys {
                    let found = self.by_value(slot, kind, at, k);
                    found
                        .iter()
                        .filter(|&&l| self.sees(l))
                        .map(|&l| node(l))
                        .for_each(&mut *out);
                }
            }
            Step::Edge(kind, key) => self.follow(kind, key, at).map(node).for_each(out),
            Step::Index(..) => unreachable!("an index step is a lookup"),
            Step::Parent => self
                .cursor(at)
                .parent()
                .map(|c| node(c.into()))
                .into_iter()
                .for_each(out),
            Step::Child => self
                .cursor(at)
                .children()
                .map(|c| node(c.into()))
                .for_each(out),
            Step::Scope => self.scope(at).map(node).into_iter().for_each(out),
            Step::Field(field) => (self.cursor(at).children())
                .filter(|k| k.node().field == field)
                .map(|c| node(c.into()))
                .for_each(out),
        }
    }

    fn attr(&mut self, set: &Expr, attr: Attr, env: &mut [Vals]) -> Vals {
        let set = self.value(set, env);
        let symbols = self.symbols();
        (self.view.meter.each(&set))
            .filter_map(|v| v.loc())
            .filter_map(|at| attr.of(self.cursor(at), symbols))
            .collect::<Distinct>()
            .into_vals()
    }

    pub(crate) fn lookup(
        &mut self,
        region: u32,
        ix: u32,
        from: &[Loc],
        keys: &[u32],
        stop: Option<u32>,
    ) -> Vals {
        let mut out = Distinct::default();
        if let Some(set) = region.checked_sub(SETS) {
            let set = self.bound(set);
            let Some(entries) = self.entries(Of::Set(set), ix) else {
                return Vals::new();
            };
            for &key in keys {
                for &found in self
                    .view
                    .meter
                    .each(entries.get(&(WHOLE, key)).into_iter().flatten())
                {
                    if self.sees(found) {
                        out.push(Val::Node(found));
                    }
                }
            }
            return out.into_vals();
        }
        let whole = region == UNDER;
        for &at in from {
            let s = split(at.ti).0;
            let Some(entries) = self.entries(Of::Slot(s), ix) else {
                break;
            };
            let anchor = if whole { WHOLE } else { at };
            let root = at.ti == tree_id(s, 0) && at.node == Id::new(0);
            for &key in keys {
                for &loc in self
                    .view
                    .meter
                    .each(entries.get(&(anchor, key)).into_iter().flatten())
                {
                    let between: Vals = self
                        .cursor(loc)
                        .ancestors()
                        .map(Loc::from)
                        .take_while(|&a| a != at)
                        .map(Val::Node)
                        .collect();
                    let under =
                        !whole || root || between.len() < self.cursor(loc).ancestors().count();
                    let open =
                        stop.is_none_or(|ix| self.matches_pattern(&between, ix, true).is_empty());
                    if under && open {
                        out.push(Val::Node(loc));
                    }
                }
            }
        }
        out.into_vals()
    }

    pub(super) fn matches_pattern(&mut self, set: &Vals, ix: u32, keep: bool) -> Vals {
        let rules = &self.view.engine.image.plan.indexes[ix as usize];
        let mut w = Scratch::new(
            rules
                .iter()
                .map(|r| r.pattern.slots.len())
                .max()
                .unwrap_or(1),
        );
        let mut out = Distinct::default();
        for &v in set {
            let Some(at) = v.loc() else { continue };
            if !self.view.meter.tick() {
                return Vals::new();
            }
            let c = self.cursor(at);
            let fits = |r: &&crate::plan::IndexRule| {
                r.pattern.kinds.iter().any(|&k| k == 0 || k == c.kind())
            };
            if rules
                .iter()
                .filter(fits)
                .any(|r| self.matches(&mut w, &r.pattern, c, &[]))
                == keep
            {
                out.push(v);
            }
        }
        out.into_vals()
    }

    fn text_op(&mut self, value: &Expr, op: &TextOp, env: &mut [Vals]) -> Vals {
        let vals = self.value(value, env);
        let syms = &self.symbols().syms;
        let intern = |s: &str| (!s.is_empty()).then(|| Val::Sym(syms.intern(s)));
        let texts: SmallVec<[u32; 2]> = vals.iter().filter_map(|&v| self.text(v)).collect();
        let arg = |vm: &mut Self, e: &Expr, env: &mut [Vals]| {
            let v = vm.value(e, env);
            v.first()
                .and_then(|&v| vm.text(v))
                .map_or("", |s| syms.name(s))
        };
        let out: Distinct = match op {
            TextOp::Match(re) => {
                let re = &self.view.engine.image.runtime.regexes[*re as usize];
                return (vals.iter())
                    .filter(|&&v| self.text(v).is_some_and(|s| re.is_match(syms.name(s))))
                    .copied()
                    .collect();
            }
            TextOp::Sym => texts.iter().map(|&s| Val::Sym(s)).collect(),
            TextOp::Lower => texts
                .iter()
                .filter_map(|&s| intern(&syms.name(s).to_lowercase()))
                .collect(),
            TextOp::Count => return Val::Int(vals.len() as u32).one(),
            TextOp::Length => (texts.iter())
                .map(|&s| Val::Int(syms.name(s).len() as u32))
                .collect(),
            TextOp::Regex(re, with) => {
                let with = arg(self, with, env);
                let re = &self.view.engine.image.runtime.regexes[*re as usize];
                texts
                    .iter()
                    .filter_map(|&s| intern(&re.replace_all(syms.name(s), with)))
                    .collect()
            }
            TextOp::Split(sep) => {
                let sep = arg(self, sep, env);
                (texts.iter())
                    .flat_map(|&s| {
                        syms.name(s)
                            .split(sep)
                            .filter_map(intern)
                            .collect::<Vec<_>>()
                    })
                    .collect()
            }
            TextOp::Strip(prefix) => {
                let prefix = arg(self, prefix, env);
                texts
                    .iter()
                    .filter_map(|&s| {
                        let s = syms.name(s);
                        intern(s.strip_prefix(prefix).unwrap_or(s))
                    })
                    .collect()
            }
            TextOp::Join(sep) => {
                let sep = arg(self, sep, env);
                let parts: Vec<&str> = (texts.iter().map(|&s| syms.name(s)))
                    .filter(|s| !s.is_empty())
                    .collect();
                intern(&parts.join(sep)).into_iter().collect()
            }
        };
        out.into_vals()
    }
}
