use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::hash;
use crate::base::symbols::Sym;
use crate::base::val::{Loc, Val, Vals, dedup, kind_bit};
use crate::program::Outcome;
use crate::session::{
    DepKey, LookupQuery, LookupSlice, LookupTable, Rel, Session, SubtreeSlice, SyncBatch, SyncRow,
};
use crate::tree::Tree;
use crate::vm::cx::{BoundPlan, Cx, DepFrame};
use crate::vm::pattern::PatState;

const BATCH_CHUNK: usize = 16;

pub struct LookupSpec<'a> {
    pub site: u64,
    pub target: &'a [Val],
    pub pat: Val,
    pub by: Option<Val>,
    pub key: Option<&'a [Sym]>,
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
    up_depth: usize,
    expected_kinds: Option<&'a [Sym]>,
    keyed: bool,
    buckets: FxHashMap<Sym, Vec<Loc>>,
}

impl<'a> Matcher<'a> {
    fn halted(&self, cx: &mut Cx<'_>, loc: Loc, root_loc: Loc, kind: Sym) -> bool {
        if loc == root_loc {
            return false;
        }
        if self.query.stop_kinds.contains(&kind) {
            return true;
        }
        self.query
            .stop
            .as_ref()
            .is_some_and(|(sp, caps)| cx.match_pat_direct(*sp, caps, loc))
    }

    fn collect(&mut self, cx: &mut Cx<'_>, loc: Loc, kind: Sym) {
        if self
            .expected_kinds
            .is_some_and(|kinds| !kinds.contains(&kind))
        {
            return;
        }
        let Some(anc) = cx.up(loc, self.up_depth) else {
            return;
        };
        let pat = &cx.plan.program.pats[self.query.pat as usize];
        let bp = cx.s.stack.len();
        let caps_len = self.query.pat_caps.len();
        let locals = pat.locals as usize;
        cx.s.stack.extend_from_slice(&self.query.pat_caps);
        cx.s.stack.resize_with(bp + locals, Vals::new);
        let mut st = PatState::new(bp, pat.root_slot, caps_len);
        if self.up_depth > 0 && pat.root_slot != u16::MAX {
            cx.s.stack[bp + pat.root_slot as usize] = Val::Node(loc).one();
            st.bound |= 1u128 << pat.root_slot;
        }
        if !cx.match_elem(&pat.elem, anc, &mut st) {
            cx.s.stack.truncate(bp);
            return;
        }
        if !self.keyed {
            cx.s.stack.truncate(bp);
            self.buckets.entry(Sym::EMPTY).or_default().push(loc);
            return;
        }
        if pat.root_slot != u16::MAX && ((st.bound >> pat.root_slot) & 1 == 0) {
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
    let kind_mask = expected_kinds.map_or(0, |ks| ks.iter().fold(0u64, |a, &k| a | kind_bit(k)));
    let might_match = |tree: &Tree, id: u32| {
        kind_mask == 0
            || tree
                .subtree_mask
                .get(id as usize)
                .is_none_or(|&m| m & kind_mask != 0)
    };
    if !might_match(&cx.tree(root_loc.tree), root_loc.node) {
        return FxHashMap::default();
    }
    let frozen_tree = (!(root_loc.tree == cx.cur_item && cx.local_tree.is_some()))
        .then(|| cx.tree_arc(root_loc.tree))
        .filter(|t| t.is_frozen());
    let mut matcher = Matcher {
        query,
        up_depth: pat.up_depth as usize,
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
                    .filter(|&kid| might_match(&tree, kid))
                    .map(|kid| Loc::new(loc.tree, kid)),
            );
            stack[mark..].reverse();
        }
        matcher.collect(cx, loc, kind);
    }
    matcher.buckets
}

fn is_fresh(table: &LookupTable, rel: &Rel, phase: u16) -> bool {
    table.built_phase.is_some_and(|built| {
        !(table.has_extra && built != phase)
            && (table.verified_at == rel.rev
                || (!table.has_extra && table.set_ver == rel.version(DepKey::Set(table.set_sym))))
    })
}

impl<'a> Cx<'a> {
    fn extract_query(&self, spec: &LookupSpec<'_>) -> Option<LookupQuery> {
        let Val::Pat(pat_h) = spec.pat else {
            return None;
        };
        let bp = &self.s.pats[pat_h as usize];
        let by = spec.by.and_then(|v| match v {
            Val::Code(h) => Some((
                self.s.closures[h as usize].func,
                self.s.closures[h as usize].caps.clone(),
            )),
            _ => None,
        });
        let stop = spec.stop.and_then(|v| match v {
            Val::Pat(h) => Some((
                self.s.pats[h as usize].pat,
                self.s.pats[h as usize].caps.clone(),
            )),
            _ => None,
        });
        Some(LookupQuery {
            pat: bp.pat,
            pat_caps: bp.caps.clone(),
            by,
            stop,
            stop_kinds: SmallVec::from_slice(spec.stop_kinds),
        })
    }

    pub fn lookup(&mut self, spec: &LookupSpec<'_>) -> Vals {
        let Some(query) = self.extract_query(spec) else {
            return Vals::new();
        };
        let mut out = Vals::new();
        let cached = self.track_deps;
        let stat_slot = self.plan.func_count() as u32;
        let keyed = spec.key.is_some();

        for val in spec.target.iter().copied().filter(|&v| v != Val::Stop) {
            if cached && let Val::Str(set_sym) = val {
                let table_id = query_signature(self.scope, spec.site, val, &query);
                let slot = self.session.rel.lookup_table(table_id, || LookupTable {
                    set_sym,
                    scope: self.scope,
                    query: query.clone(),
                    verified_at: 0,
                    built_phase: None,
                    set_ver: 0,
                    keyed,
                    has_extra: false,
                    per_tree: FxHashMap::default(),
                    buckets: FxHashMap::default(),
                    in_flight: None,
                });
                let (rebuilt, _) = sync_table(self, &slot);
                match spec.key {
                    None => self.read_key(DepKey::Set(set_sym)),
                    Some(keys) => keys
                        .iter()
                        .for_each(|&k| self.read_key(DepKey::lookup_key(table_id, k))),
                }
                collect_buckets(
                    &mut out,
                    spec.key,
                    &slot.read().expect("lookup_table").buckets,
                );
                let outcome = if rebuilt == 0 {
                    Outcome::Hit
                } else {
                    Outcome::Miss
                };
                self.record(stat_slot, outcome, 0);
                continue;
            }

            let Some(root_loc) = val.loc().filter(|_| cached) else {
                for loc in self.roots(&[val]) {
                    let buckets = scan_subtree(self, &query, loc, keyed);
                    collect_buckets(&mut out, spec.key, &buckets);
                }
                continue;
            };

            let cache_id = query_signature(self.scope, spec.site, Val::Node(root_loc), &query);
            let tree_ver = self.dep_version(DepKey::Tree(root_loc.tree));
            let tree_dirty = root_loc.tree == self.cur_item && self.s.mutated;
            let hit = self.s.local_subtrees.get(&cache_id).cloned().or_else(|| {
                (!tree_dirty)
                    .then(|| self.session.rel.subtrees.get(cache_id))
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
                    let stored = if tainted {
                        self.s.local_subtrees.insert(cache_id, Arc::clone(&built));
                        built
                    } else {
                        let bytes = built.approx_bytes();
                        self.session
                            .rel
                            .subtrees
                            .insert_clean(cache_id, built, bytes)
                    };
                    (stored, Outcome::Miss)
                }
            };
            self.record(stat_slot, outcome, 0);
            self.read_key(DepKey::Tree(root_loc.tree));
            for &(dep_key, _) in &slice.deps {
                self.read_key(dep_key);
            }
            collect_buckets(&mut out, spec.key, &slice.buckets);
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
            (!is_fresh(&table, &session.rel, phase)).then(|| (table_id, slot.clone(), table.scope))
        })
        .collect();
    for (table_id, slot, scope) in stale_slots {
        let mut cx = Cx::new(plan, session, u32::MAX, phase, scope, true);
        let (_, touched_keys) = sync_table(&mut cx, &slot);
        for key_sym in touched_keys {
            session.rel.bump(DepKey::lookup_key(table_id, key_sym));
        }
    }
}

fn drop_tree(table: &mut LookupTable, touched: &mut FxHashSet<Sym>, tree_id: u32) {
    let Some(old) = table.per_tree.remove(&tree_id) else {
        return;
    };
    for &key_sym in &old.keys {
        touched.insert(key_sym);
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
    rev: u32,
    phase: u16,
    set_ver: u32,
) -> (usize, FxHashSet<Sym>) {
    let existed = table.built_phase.is_some();
    let rebuilt = dead_trees.len() + built.len();
    let mut touched = FxHashSet::default();
    if !existed || rebuilt > 0 {
        for &tree_id in dead_trees {
            drop_tree(table, &mut touched, tree_id);
        }
        for (tree_id, ver, buckets, deps) in built {
            drop_tree(table, &mut touched, tree_id);
            let keys: Box<[Sym]> = buckets.keys().copied().collect();
            for (key_sym, locs) in buckets {
                touched.insert(key_sym);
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
    (
        rebuilt,
        if existed {
            touched
        } else {
            FxHashSet::default()
        },
    )
}

fn scan_one(cx: &Cx<'_>, batch: &SyncBatch, &(tree_id, root, ver): &(u32, u32, u32)) -> SyncRow {
    let mut sub = Cx::new(cx.plan, cx.session, tree_id, batch.phase, cx.scope, true);
    let buckets = scan_subtree(&mut sub, &batch.query, Loc::new(tree_id, root), batch.keyed);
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

fn finish_batch(
    slot: &RwLock<LookupTable>,
    batch: &SyncBatch,
    built: Vec<SyncRow>,
) -> (usize, FxHashSet<Sym>) {
    let res = {
        let mut table = slot.write().expect("lookup_table");
        let merged = merge_batch(
            &mut table,
            &batch.dead_trees,
            built,
            batch.rev,
            batch.phase,
            batch.set_ver,
        );
        table.in_flight = None;
        merged
    };
    batch.signal_done();
    res
}

fn run_batch(
    cx: &Cx<'_>,
    slot: &RwLock<LookupTable>,
    batch: &SyncBatch,
) -> (usize, FxHashSet<Sym>) {
    let _wake = PanicWake(batch);
    let total = batch.todo.len();
    let session = cx.session;

    if rayon::current_thread_index().is_none() {
        let built: Vec<SyncRow> = if total >= 256 {
            batch
                .todo
                .par_iter()
                .filter_map(|entry| (!session.aborted()).then(|| scan_one(cx, batch, entry)))
                .collect()
        } else {
            batch
                .todo
                .iter()
                .take_while(|_| !session.aborted() && !cx.is_cut())
                .map(|entry| scan_one(cx, batch, entry))
                .collect()
        };
        return finish_batch(slot, batch, built);
    }

    let mut local_results = Vec::new();
    let mut local_count = 0usize;
    loop {
        let start = batch.next.fetch_add(BATCH_CHUNK, Ordering::Relaxed);
        if start >= total {
            break;
        }
        let end = (start + BATCH_CHUNK).min(total);
        for entry in &batch.todo[start..end] {
            if !session.aborted() {
                local_results.push(scan_one(cx, batch, entry));
            }
        }
        local_count += end - start;
    }

    if local_count > 0 {
        if !local_results.is_empty() {
            batch
                .results
                .lock()
                .expect("sync_batch results")
                .extend(local_results);
        }
        if batch.done.fetch_add(local_count, Ordering::AcqRel) + local_count == total {
            let built = std::mem::take(&mut *batch.results.lock().expect("sync_batch results"));
            return finish_batch(slot, batch, built);
        }
    }

    let (lock, cv) = &batch.finished;
    let mut done = lock.lock().expect("sync_batch finished");
    while !*done {
        done = cv.wait(done).expect("sync_batch finished");
    }
    (1, FxHashSet::default())
}

fn sync_table(cx: &mut Cx<'_>, slot: &RwLock<LookupTable>) -> (usize, FxHashSet<Sym>) {
    let rel = &cx.session.rel;
    let phase = cx.phase_idx;
    let existing = {
        let table = slot.read().expect("lookup_table");
        if is_fresh(&table, rel, phase) {
            return (0, FxHashSet::default());
        }
        table.in_flight.clone()
    };
    if let Some(batch) = existing {
        return run_batch(cx, slot, &batch);
    }

    let batch = {
        let mut table = slot.write().expect("lookup_table");
        if is_fresh(&table, rel, phase) {
            return (0, FxHashSet::default());
        }
        if let Some(batch) = table.in_flight.clone() {
            batch
        } else {
            let set_ver = rel.version(DepKey::Set(table.set_sym));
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
                return merge_batch(&mut table, &dead_trees, Vec::new(), rel.rev, phase, set_ver);
            }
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
            batch
        }
    };

    run_batch(cx, slot, &batch)
}
