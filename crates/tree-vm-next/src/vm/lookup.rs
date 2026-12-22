use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::hash;
use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val, Vals, dedup, kind_bit};
use crate::program::Outcome;
use crate::session::{
    DepKey, LookupQuery, LookupSlice, LookupTable, Session, SubtreeSlice, SyncBatch, SyncRow,
};
use crate::tree::Tree;
use crate::vm::cx::{BoundPlan, Cx, DepFrame};

const BATCH_CHUNK: usize = 16;

#[derive(Clone, Copy)]
pub enum LookupKey<'a> {
    None,
    Eager(&'a [Sym]),
    Lazy(Val),
}

pub struct LookupSpec<'a> {
    pub site: u64,
    pub target: &'a [Val],
    pub pat: Val,
    pub by: Option<Val>,
    pub key: LookupKey<'a>,
    pub stop: Option<Val>,
    pub stop_kinds: &'a [Sym],
}

fn query_signature(scope: usize, site: u64, head: Val, query: &LookupQuery) -> u64 {
    hash(&(site, head, scope as u32, query))
}

fn collect_buckets<S: AsRef<[Loc]>>(
    out: &mut Vals,
    want: Option<&[Sym]>,
    buckets: &FxHashMap<Sym, S>,
) {
    for key in want.unwrap_or(&[Sym::EMPTY]) {
        if let Some(locs) = buckets.get(key) {
            out.extend(locs.as_ref().iter().copied().map(Val::Node));
        }
    }
}

struct Matcher<'a> {
    query: &'a LookupQuery,
    expected_kinds: Option<&'a [Sym]>,
    keyed: bool,
    buckets: FxHashMap<Sym, Vec<Loc>>,
}

impl<'a> Matcher<'a> {
    fn halted(&self, cx: &mut Cx<'_>, loc: Loc, root_loc: Loc, kind: Sym) -> bool {
        loc != root_loc
            && (self.query.stop_kinds.contains(&kind)
                || self.query.stop.as_ref().is_some_and(|(sp, caps)| {
                    let bp = cx.s.stack.len();
                    cx.s.stack.extend_from_slice(caps);
                    cx.match_pat_raw(*sp, bp, caps.len(), loc)
                }))
    }

    fn collect(&mut self, cx: &mut Cx<'_>, loc: Loc, kind: Sym) {
        if self
            .expected_kinds
            .is_some_and(|kinds| !kinds.contains(&kind))
        {
            return;
        }
        let pat = &cx.plan.program.pats[self.query.pat as usize];
        let bp = cx.s.stack.len();
        let caps_len = self.query.pat_caps.len();
        let locals = pat.locals as usize;
        cx.s.stack.extend_from_slice(&self.query.pat_caps);
        let Some(st) = cx.match_pat_slots(
            self.query.pat,
            bp,
            caps_len,
            loc,
            (pat.up_depth > 0).then_some(loc),
            true,
        ) else {
            cx.s.stack.truncate(bp);
            return;
        };
        if !self.keyed {
            cx.s.stack.truncate(bp);
            self.buckets.entry(Sym::EMPTY).or_default().push(loc);
            return;
        }
        if pat.root_slot != u16::MAX && !st.has(pat.root_slot) {
            cx.s.stack[bp + pat.root_slot as usize] = Val::Node(loc).one();
        }
        let key_vals = match &self.query.by {
            Some((by_func, by_caps)) => {
                let cap_args: SmallVec<[Vals; 4]> = cx.s.stack[bp + caps_len..bp + locals].into();
                cx.s.stack.truncate(bp);
                cx.call_closure_raw(*by_func, by_caps, &cap_args)
            }
            None => {
                let found = (caps_len..locals)
                    .rev()
                    .find(|&s| s != pat.root_slot as usize && cx.s.stack[bp + s].len() == 1)
                    .map_or_else(|| Val::Node(loc).one(), |s| cx.s.stack[bp + s].clone());
                cx.s.stack.truncate(bp);
                found
            }
        };
        for key_val in key_vals {
            let bucket = self.buckets.entry(cx.symbol(key_val)).or_default();
            if bucket.last() != Some(&loc) {
                bucket.push(loc);
            }
        }
    }
}

fn scan_subtree(
    cx: &mut Cx<'_>,
    query: &LookupQuery,
    root_loc: Loc,
    keyed: bool,
) -> FxHashMap<Sym, Vec<Loc>> {
    let pat = &cx.plan.program.pats[query.pat as usize];
    let expected_kinds = pat.expected_kinds.as_deref();
    let kind_mask = expected_kinds.map_or(0, |ks| ks.iter().fold(0u32, |a, &k| a | kind_bit(k)));
    let might_match = |tree: &Tree, id: u32| {
        kind_mask == 0
            || tree
                .subtree_mask
                .get(id as usize)
                .is_none_or(|&m| m & kind_mask != 0)
    };
    if !might_match(cx.tree(root_loc.tree), root_loc.node) {
        return FxHashMap::default();
    }
    let frozen_tree = (!(root_loc.tree == cx.cur_item && !cx.local_clean()))
        .then(|| cx.tree_arc(root_loc.tree))
        .filter(|t| t.is_frozen());
    let mut matcher = Matcher {
        query,
        expected_kinds,
        keyed,
        buckets: FxHashMap::default(),
    };

    if let Some(tree) = frozen_tree {
        cx.read_key(DepKey::Tree(root_loc.tree));
        let mut cur = root_loc.node;
        let end = tree.nodes[root_loc.node as usize].end;
        while cur < end {
            if !cx.tick(1) {
                break;
            }
            if !might_match(&tree, cur) {
                cur = tree.nodes[cur as usize].end;
                continue;
            }
            let loc = Loc::new(root_loc.tree, cur);
            let kind = tree.kind(cur);
            cur = if matcher.halted(cx, loc, root_loc, kind) {
                tree.nodes[cur as usize].end
            } else {
                cur + 1
            };
            matcher.collect(cx, loc, kind);
        }
        return matcher.buckets;
    }

    let mut stack = vec![root_loc];
    while let Some(loc) = stack.pop() {
        if !cx.tick(1) {
            break;
        }
        let kind = cx.node_kind(loc);
        if !matcher.halted(cx, loc, root_loc, kind) {
            let mark = stack.len();
            let tree = cx.tree(loc.tree);
            stack.extend(
                tree.kids(loc.node)
                    .filter(|&kid| might_match(tree, kid))
                    .map(|kid| Loc::new(loc.tree, kid)),
            );
            stack[mark..].reverse();
        }
        matcher.collect(cx, loc, kind);
    }
    matcher.buckets
}

#[inline]
fn lookup_group(plan: &BoundPlan, session: &Session, scope: usize) -> u32 {
    let sees_all = plan.program.scope_sees[scope].len() == plan.program.scope_sees.len();
    if sees_all {
        0
    } else {
        session.scope_group(scope as u32)
    }
}

fn is_fresh(table: &LookupTable, plan: &BoundPlan, session: &Session, phase: u16) -> bool {
    let group = lookup_group(plan, session, table.scope);
    table.built_phase.is_some_and(|built| {
        !(table.has_extra && built != phase)
            && (table.verified_at == session.rel.rev
                || (!table.has_extra
                    && table.set_ver == session.rel.version(DepKey::Set(table.set_sym, group))))
    })
}

impl<'a> Cx<'a> {
    fn extract_query(&self, spec: &LookupSpec<'_>) -> Option<LookupQuery> {
        let cap = |val: Val, code: bool| match val {
            Val::Code(h) if code => Some(&self.s.captures[h as usize]),
            Val::Pat(h) if !code => Some(&self.s.captures[h as usize]),
            _ => None,
        };
        let p = cap(spec.pat, false)?;
        Some(LookupQuery {
            pat: p.id,
            pat_caps: p.caps.clone(),
            by: spec
                .by
                .and_then(|v| cap(v, true))
                .map(|c| (c.id, c.caps.clone())),
            stop: spec
                .stop
                .and_then(|v| cap(v, false))
                .map(|c| (c.id, c.caps.clone())),
            stop_kinds: SmallVec::from_slice(spec.stop_kinds),
        })
    }

    fn resolve_key<'b>(
        &mut self,
        key: LookupKey<'b>,
        cache: &'b mut Option<SmallVec<[Sym; 2]>>,
    ) -> Option<&'b [Sym]> {
        match key {
            LookupKey::None => None,
            LookupKey::Eager(keys) => Some(keys),
            LookupKey::Lazy(code) => {
                if cache.is_none() {
                    let vals = self.call_code(code, &[]);
                    let syms = vals
                        .into_iter()
                        .filter(|&v| v != Val::Stop)
                        .map(|v| self.symbol(v))
                        .collect();
                    *cache = Some(syms);
                }
                cache.as_deref()
            }
        }
    }

    pub fn lookup(&mut self, spec: &LookupSpec<'_>) -> Vals {
        let Some(query) = self.extract_query(spec) else {
            return Vals::new();
        };
        let mut out = Vals::new();
        let cached = self.track_deps;
        let stat_slot = self.plan.func_count() as u32;
        let keyed = !matches!(spec.key, LookupKey::None);
        let mut lazy_keys: Option<SmallVec<[Sym; 2]>> = None;

        for val in spec.target.iter().copied().filter(|&v| v != Val::Stop) {
            if cached && let Val::Str(set_sym) = val {
                let table_id = query_signature(self.scope, spec.site, val, &query);
                let group = lookup_group(self.plan, self.session, self.scope);
                let slot = self.session.rel.lookup_table(table_id, || LookupTable {
                    set_sym,
                    scope: self.scope,
                    query: query.clone(),
                    verified_at: 0,
                    built_phase: None,
                    last_used_phase: AtomicU16::new(self.phase_idx),
                    set_ver: 0,
                    keyed,
                    has_extra: false,
                    per_tree: FxHashMap::default(),
                    buckets: FxHashMap::default(),
                    in_flight: None,
                });
                let rebuilt = sync_table(self, &slot, None);
                let empty = {
                    let table = slot.read().expect("lookup_table");
                    table
                        .last_used_phase
                        .store(self.phase_idx, Ordering::Relaxed);
                    table.buckets.is_empty()
                };
                if keyed && empty {
                    self.read_key(DepKey::LookupKey(table_id, Sym::EMPTY));
                } else {
                    let want = self.resolve_key(spec.key, &mut lazy_keys);
                    match want {
                        None => self.read_key(DepKey::Set(set_sym, group)),
                        Some(keys) => keys
                            .iter()
                            .for_each(|&k| self.read_key(DepKey::LookupKey(table_id, k))),
                    }
                    if !empty {
                        collect_buckets(
                            &mut out,
                            want,
                            &slot.read().expect("lookup_table").buckets,
                        );
                    }
                }
                self.record(
                    stat_slot,
                    if rebuilt == 0 {
                        Outcome::Hit
                    } else {
                        Outcome::Miss
                    },
                    0,
                );
                continue;
            }

            let Some(root_loc) = val.loc().filter(|_| cached) else {
                for loc in self.roots(&[val]) {
                    let buckets = scan_subtree(self, &query, loc, keyed);
                    if !buckets.is_empty() {
                        let want = self.resolve_key(spec.key, &mut lazy_keys);
                        collect_buckets(&mut out, want, &buckets);
                    }
                }
                continue;
            };

            let cache_id = query_signature(self.scope, spec.site, Val::Node(root_loc), &query);
            let tree_ver = self.dep_version(DepKey::Tree(root_loc.tree));
            let tree_dirty = root_loc.tree == self.cur_item && self.s.mutated;
            let hit = self.s.local_subtrees.get(&cache_id).cloned().or_else(|| {
                (!tree_dirty)
                    .then(|| self.session.ephemeral_get::<SubtreeSlice>(cache_id))
                    .flatten()
                    .filter(|slice| {
                        slice.ver == tree_ver
                            && slice.deps.iter().all(|&(dep_key, ver)| {
                                !self.dep_dirty(dep_key) && self.dep_version(dep_key) == ver
                            })
                    })
            });

            let (slice, outcome) = match hit {
                Some(cached_slice) => (cached_slice, Outcome::Hit),
                None => {
                    let frame = self.push_dep_frame();
                    let buckets = scan_subtree(self, &query, root_loc, keyed);
                    let mut deps = self.take_deps(frame);
                    let tainted = tree_dirty || deps.keys().any(|&dep_key| self.dep_dirty(dep_key));
                    deps.remove(&DepKey::Tree(root_loc.tree));
                    let built = Arc::new(SubtreeSlice {
                        ver: tree_ver,
                        buckets: buckets
                            .into_iter()
                            .map(|(k, locs)| (k, locs.into_boxed_slice()))
                            .collect(),
                        deps: deps.into_iter().collect(),
                    });
                    if tainted {
                        self.s.local_subtrees.insert(cache_id, Arc::clone(&built));
                    } else {
                        self.session
                            .ephemeral_put(cache_id, &built, built.approx_bytes());
                    }
                    (built, Outcome::Miss)
                }
            };
            self.record(stat_slot, outcome, 0);
            self.read_key(DepKey::Tree(root_loc.tree));
            for &(dep_key, _) in &slice.deps {
                self.read_key(dep_key);
            }
            if !slice.buckets.is_empty() {
                let want = self.resolve_key(spec.key, &mut lazy_keys);
                collect_buckets(&mut out, want, &slice.buckets);
            }
        }
        dedup(out)
    }
}

pub fn sync_stale_lookups(plan: &BoundPlan, phase_idx: usize, session: &mut Session) {
    let phase = phase_idx as u16;
    let stale_slots: Vec<_> = session
        .rel
        .lookup_tables
        .read()
        .expect("lookup_tables")
        .iter()
        .filter_map(|(&table_id, slot)| {
            let table = slot.read().expect("lookup_table");
            (!is_fresh(&table, plan, session, phase)).then(|| (table_id, slot.clone(), table.scope))
        })
        .collect();
    for (table_id, slot, scope) in stale_slots {
        let was_empty = slot.read().expect("lookup_table").buckets.is_empty();
        let mut cx = Cx::new(plan, session, u32::MAX, phase, scope, true, None, None);
        let mut touched = FxHashSet::default();
        sync_table(&mut cx, &slot, Some(&mut touched));
        if was_empty && !touched.is_empty() {
            touched.insert(Sym::EMPTY);
        }
        for key_sym in touched {
            session.rel.bump(DepKey::LookupKey(table_id, key_sym));
        }
    }
}

fn drop_tree(table: &mut LookupTable, mut touched: Option<&mut FxHashSet<Sym>>, tree_id: u32) {
    let Some(old) = table.per_tree.remove(&tree_id) else {
        return;
    };
    for &key_sym in &old.keys {
        if let Some(t) = touched.as_deref_mut() {
            t.insert(key_sym);
        }
        if let Some(bucket) = table.buckets.get_mut(&key_sym) {
            bucket.retain(|loc| loc.tree != tree_id);
            if bucket.is_empty() {
                table.buckets.remove(&key_sym);
            }
        }
    }
}

fn merge_batch(
    table: &mut LookupTable,
    dead_trees: &[u32],
    built: Vec<SyncRow>,
    (rev, phase, set_ver): (u32, u16, u32),
    touched: Option<&mut FxHashSet<Sym>>,
) -> usize {
    let existed = table.built_phase.is_some();
    let mut touched = touched.filter(|_| existed);
    let rebuilt = dead_trees.len() + built.len();
    if !existed || rebuilt > 0 {
        for &tree_id in dead_trees {
            drop_tree(table, touched.as_deref_mut(), tree_id);
        }
        for (tree_id, ver, buckets, deps) in built {
            if existed {
                drop_tree(table, touched.as_deref_mut(), tree_id);
            }
            let keys: Box<[Sym]> = buckets.keys().copied().collect();
            for (key_sym, locs) in buckets {
                if let Some(t) = touched.as_deref_mut() {
                    t.insert(key_sym);
                }
                table.buckets.entry(key_sym).or_default().extend(locs);
            }
            table
                .per_tree
                .insert(tree_id, LookupSlice { ver, keys, deps });
        }
        table.has_extra = table.per_tree.values().any(|slice| !slice.deps.is_empty());
        table.set_ver = set_ver;
    }
    table.verified_at = rev;
    table.built_phase = Some(phase);
    rebuilt
}

fn scan_one(
    cx: &Cx<'_>,
    query: &LookupQuery,
    keyed: bool,
    phase: u16,
    &(tree_id, root, ver): &(u32, u32, u32),
) -> SyncRow {
    let mut sub = Cx::new(
        cx.plan, cx.session, tree_id, phase, cx.scope, true, None, None,
    );
    let buckets = scan_subtree(&mut sub, query, Loc::new(tree_id, root), keyed);
    let mut deps = sub.take_deps(DepFrame::default());
    deps.retain(|key, _| !matches!(*key, DepKey::Tree(t) | DepKey::Tag(t, _) if t == tree_id));
    (tree_id, ver, buckets, deps.into_iter().collect())
}

struct PanicWake<'a>(&'a SyncBatch);

impl Drop for PanicWake<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.signal_done();
        }
    }
}

fn run_batch(
    cx: &Cx<'_>,
    slot: &RwLock<LookupTable>,
    batch: &SyncBatch,
    touched: Option<&mut FxHashSet<Sym>>,
) -> usize {
    let _wake = PanicWake(batch);
    let (mut local_results, mut local_count, total) = (Vec::new(), 0, batch.todo.len());
    loop {
        let start = batch.next.fetch_add(BATCH_CHUNK, Ordering::Relaxed);
        if start >= total {
            break;
        }
        let end = (start + BATCH_CHUNK).min(total);
        for entry in &batch.todo[start..end] {
            if !cx.session.aborted() {
                local_results.push(scan_one(cx, &batch.query, batch.keyed, batch.phase, entry));
            }
        }
        local_count += end - start;
    }
    if local_count > 0 {
        if !local_results.is_empty() {
            batch.results.lock().expect("results").extend(local_results);
        }
        if batch.done.fetch_add(local_count, Ordering::AcqRel) + local_count == total {
            let built = std::mem::take(&mut *batch.results.lock().expect("results"));
            let mut table = slot.write().expect("lookup_table");
            let meta = (batch.rev, batch.phase, batch.set_ver);
            let res = merge_batch(&mut table, &batch.dead_trees, built, meta, touched);
            table.in_flight = None;
            drop(table);
            batch.signal_done();
            return res;
        }
    }
    let (lock, cv) = &batch.finished;
    let mut done = lock.lock().expect("finished");
    while !*done {
        done = cv.wait(done).expect("finished");
    }
    1
}

fn sync_table(
    cx: &mut Cx<'_>,
    slot: &RwLock<LookupTable>,
    touched: Option<&mut FxHashSet<Sym>>,
) -> usize {
    let rel = &cx.session.rel;
    let phase = cx.phase_idx;
    let existing = {
        let table = slot.read().expect("lookup_table");
        if is_fresh(&table, cx.plan, cx.session, phase) {
            return 0;
        }
        table.in_flight.clone()
    };
    if let Some(batch) = existing {
        return run_batch(cx, slot, &batch, touched);
    }

    let plan = {
        let mut table = slot.write().expect("lookup_table");
        if is_fresh(&table, cx.plan, cx.session, phase) {
            return 0;
        }
        if let Some(batch) = table.in_flight.clone() {
            Err(batch)
        } else {
            let group = lookup_group(cx.plan, cx.session, table.scope);
            let set_ver = rel.version(DepKey::Set(table.set_sym, group));
            let mut live_trees = FxHashSet::default();
            let mut todo = Vec::new();
            for (tree_id, root, ver) in cx
                .session
                .set_members(table.set_sym, &cx.plan.program.scope_sees[cx.scope])
            {
                live_trees.insert(tree_id);
                let stale = table.per_tree.get(&tree_id).is_none_or(|slice| {
                    slice.ver != ver
                        || slice
                            .deps
                            .iter()
                            .any(|&(dep_key, dep_ver)| cx.dep_version(dep_key) != dep_ver)
                });
                if stale {
                    todo.push((tree_id, root, ver));
                }
            }
            let dead_trees: Vec<u32> = table
                .per_tree
                .keys()
                .copied()
                .filter(|tree_id| !live_trees.contains(tree_id))
                .collect();
            if todo.is_empty() {
                return merge_batch(
                    &mut table,
                    &dead_trees,
                    Vec::new(),
                    (rel.rev, phase, set_ver),
                    touched,
                );
            }
            if rayon::current_thread_index().is_none() {
                Ok((todo, dead_trees, table.query.clone(), table.keyed, set_ver))
            } else {
                let batch = Arc::new(SyncBatch {
                    todo,
                    dead_trees,
                    query: table.query.clone(),
                    keyed: table.keyed,
                    rev: rel.rev,
                    phase,
                    set_ver,
                    next: AtomicUsize::new(0),
                    done: AtomicUsize::new(0),
                    results: Mutex::new(Vec::new()),
                    finished: (Mutex::new(false), Condvar::new()),
                });
                table.in_flight = Some(batch.clone());
                Err(batch)
            }
        }
    };

    match plan {
        Err(batch) => run_batch(cx, slot, &batch, touched),
        Ok((todo, dead, query, keyed, set_ver)) => {
            let scan = |e: &(u32, u32, u32)| {
                (!cx.session.aborted()).then(|| scan_one(cx, &query, keyed, phase, e))
            };
            let built: Vec<_> = if todo.len() >= 256 {
                todo.par_iter().filter_map(scan).collect()
            } else {
                todo.iter().filter_map(scan).collect()
            };
            let mut table = slot.write().expect("lookup_table");
            merge_batch(&mut table, &dead, built, (rel.rev, phase, set_ver), touched)
        }
    }
}
