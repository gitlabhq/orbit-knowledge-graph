use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::base::arena::hash;
use crate::base::val::{Loc, Val, Vals, dedup, kind_bit};
use crate::ir::{Env, Outcome, QuerySpec, StoredQuery, root_path};
use crate::session::{DepKey, LookupSlice, LookupTable, Session, SubtreeSlice, SyncBatch, SyncRow};
use crate::tree::Tree;
use crate::vm::cx::{BoundPlan, Cx, DepFrame};

const BATCH_CHUNK: usize = 16;

fn query_signature(cx: &Cx<'_>, site: u64, free: &[u32], env: &Env, head: Val) -> u64 {
    let mut parts: SmallVec<[Val; 4]> =
        SmallVec::from_slice(&[Val::Int(site as i64), head, Val::Int(cx.scope as i64)]);
    for (name, vals) in env
        .iter()
        .filter(|entry| entry.0 != cx.plan.ir.root && free.contains(&entry.0))
    {
        parts.push(Val::Sym(*name));
        parts.extend(vals.iter().copied());
        parts.push(Val::Stop);
    }
    hash(&parts)
}

fn collect_buckets<S: AsRef<[Loc]>>(
    out: &mut Vals,
    want: Option<&[u32]>,
    buckets: &FxHashMap<u32, S>,
) {
    for key in want.unwrap_or(&[0]) {
        if let Some(locs) = buckets.get(key) {
            out.extend(locs.as_ref().iter().copied().map(Val::Node));
        }
    }
}

fn scan_subtree(
    cx: &mut Cx<'_>,
    spec: &QuerySpec<'_>,
    env: &Env,
    root_loc: Loc,
    keyed: bool,
) -> FxHashMap<u32, Vec<Loc>> {
    let root_var = cx.plan.ir.root;
    let (up_depth, expected_kinds) =
        root_path(spec.pattern, root_var, &cx.plan.ir.scopes[cx.scope].data);
    let kind_mask = expected_kinds.as_ref().map_or(0, |kinds| {
        kinds.iter().fold(0u64, |acc, &k| acc | kind_bit(k))
    });
    let subtree_might_match = |tree: &Tree, node_id: u32| {
        kind_mask == 0
            || tree
                .subtree_mask
                .get(node_id as usize)
                .is_none_or(|&mask| mask & kind_mask != 0)
    };
    let mut buckets = FxHashMap::<u32, Vec<Loc>>::default();
    if !subtree_might_match(cx.tree(root_loc.tree), root_loc.node) {
        return buckets;
    }
    let mut local_env: Env = env
        .iter()
        .filter(|entry| entry.0 != root_var && spec.free.contains(&entry.0))
        .cloned()
        .collect();
    let env_base = local_env.len();
    let scoped = spec.depth == 1;
    let mut stack = vec![root_loc];

    while let Some(loc) = stack.pop() {
        let kind = cx.node(loc).kind();
        local_env.truncate(env_base);
        let halted = loc != root_loc
            && ((scoped && cx.plan.ir.scope_kinds.contains(&kind))
                || spec
                    .stop
                    .is_some_and(|stop_pat| cx.matches(stop_pat, loc, &mut local_env)));
        if !halted {
            let mark = stack.len();
            let tree = cx.tree(loc.tree);
            stack.extend(
                tree.kids(loc.node)
                    .filter(|&kid| subtree_might_match(tree, kid))
                    .map(|kid| Loc::new(loc.tree, kid)),
            );
            stack[mark..].reverse();
        }
        local_env.truncate(env_base);
        if up_depth > 0 {
            local_env.push((root_var, Val::Node(loc).one()));
        }
        if expected_kinds
            .as_ref()
            .is_some_and(|kinds| !kinds.contains(&kind))
            || !cx
                .up(loc, up_depth)
                .is_some_and(|anc| cx.matches(spec.pattern, anc, &mut local_env))
        {
            continue;
        }
        if !keyed {
            buckets.entry(0).or_default().push(loc);
            continue;
        }
        if !local_env.iter().any(|entry| entry.0 == root_var) {
            local_env.push((root_var, Val::Node(loc).one()));
        }
        let key_vals = match spec.by {
            Some(by_expr) => cx.eval(by_expr, &mut local_env),
            None => local_env
                .iter()
                .rev()
                .find(|entry| entry.0 != root_var && entry.1.len() == 1)
                .map_or(Val::Node(loc).one(), |entry| entry.1.clone()),
        };
        for key_val in key_vals {
            let bucket = buckets.entry(cx.symbol(key_val)).or_default();
            if bucket.last() != Some(&loc) {
                bucket.push(loc);
            }
        }
    }
    buckets
}

fn is_fresh(table: &LookupTable, rev: u32, phase: u16, set_ver: u32) -> bool {
    table.built_phase != u16::MAX
        && !(table.has_extra && table.built_phase != phase)
        && (table.verified_at == rev || (table.set_ver == set_ver && !table.has_extra))
}

impl<'a> Cx<'a> {
    pub fn lookup(&mut self, spec: &QuerySpec<'_>, env: &mut Env) -> Vals {
        let mut out = Vals::new();
        let cached = self.track_deps;
        let lookup_stat_slot = self.plan.func_count() as u32;
        let keyed = spec.key.is_some();

        for val in spec.target.iter().copied().filter(|&v| v != Val::Stop) {
            if cached && let Val::Sym(set_sym) = val {
                let table_id = query_signature(self, spec.site, spec.free, env, val);
                let slot = self.session.rel.lookup_table(table_id, || LookupTable {
                    set_sym,
                    scope: self.scope,
                    query: StoredQuery {
                        pattern: Arc::clone(spec.pattern),
                        by: spec.by.cloned(),
                        depth: spec.depth,
                        stop: spec.stop.cloned(),
                        free: spec.free.to_vec(),
                    },
                    env: env.clone(),
                    verified_at: 0,
                    built_phase: u16::MAX,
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
                    Some(keys) => {
                        for &key_sym in keys {
                            self.read_key(DepKey::lookup_key(table_id, key_sym));
                        }
                    }
                }
                collect_buckets(
                    &mut out,
                    spec.key,
                    &slot.read().expect("lookup_table").buckets,
                );
                self.record(
                    lookup_stat_slot,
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
                    let buckets = scan_subtree(self, spec, env, loc, keyed);
                    collect_buckets(&mut out, spec.key, &buckets);
                }
                continue;
            };

            let cache_id = query_signature(self, spec.site, spec.free, env, Val::Node(root_loc));
            let tree_ver = self.dep_version(DepKey::Tree(root_loc.tree));
            let valid = |slice: &Arc<SubtreeSlice>| {
                slice.ver == tree_ver
                    && slice
                        .deps
                        .iter()
                        .all(|&(dep_key, ver)| self.dep_version(dep_key) == ver)
            };
            let hit = self
                .s
                .local_subtrees
                .get(&cache_id)
                .cloned()
                .filter(&valid)
                .or_else(|| self.session.rel.subtrees.get(cache_id).filter(&valid));

            let (slice, was_hit) = match hit {
                Some(cached_slice) => (cached_slice, true),
                None => {
                    let frame = self.push_dep_frame();
                    let buckets = scan_subtree(self, spec, env, root_loc, keyed);
                    let mut deps = self.take_deps(frame);
                    let tainted = deps.keys().any(|&dep_key| self.local_delta(dep_key) != 0);
                    deps.remove(&DepKey::Tree(root_loc.tree));
                    let built = Arc::new(SubtreeSlice {
                        ver: tree_ver,
                        buckets: buckets
                            .into_iter()
                            .map(|(k, locs)| (k, locs.into_boxed_slice()))
                            .collect(),
                        deps: deps.drain().collect(),
                    });
                    if tainted {
                        self.s.local_subtrees.insert(cache_id, built.clone());
                    } else {
                        self.session.rel.subtrees.put(cache_id, built.clone());
                    }
                    (built, false)
                }
            };
            self.read_key(DepKey::Tree(root_loc.tree));
            for &(dep_key, _) in &slice.deps {
                self.read_key(dep_key);
            }
            self.record(
                lookup_stat_slot,
                if was_hit { Outcome::Hit } else { Outcome::Miss },
                0,
            );
            collect_buckets(&mut out, spec.key, &slice.buckets);
        }
        dedup(out)
    }
}

pub fn sync_stale_lookups(plan: &BoundPlan, phase_idx: usize, session: &mut Session) {
    let stale_slots: Vec<_> = session
        .rel
        .lookup_tables
        .read()
        .expect("lookup_tables")
        .iter()
        .filter_map(|(&table_id, slot)| {
            let table = slot.read().expect("lookup_table");
            let set_ver = session.rel.version(DepKey::Set(table.set_sym));
            (!is_fresh(&table, session.rel.rev, phase_idx as u16, set_ver))
                .then(|| (table_id, slot.clone(), table.scope))
        })
        .collect();
    for (table_id, slot, scope) in stale_slots {
        let mut cx = Cx::new(plan, session, u32::MAX, phase_idx as u16, scope, true);
        let (_, touched_keys) = sync_table(&mut cx, &slot);
        for key_sym in touched_keys {
            session.rel.bump(DepKey::lookup_key(table_id, key_sym));
        }
    }
}

fn drop_tree(table: &mut LookupTable, touched: &mut FxHashSet<u32>, tree_id: u32) {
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
    existed: bool,
    rev: u32,
    phase: u16,
    set_ver: u32,
) -> (usize, FxHashSet<u32>) {
    let mut rebuilt = 0usize;
    let mut touched = FxHashSet::default();
    if !existed || !dead_trees.is_empty() || !built.is_empty() {
        for &tree_id in dead_trees {
            rebuilt += 1;
            drop_tree(table, &mut touched, tree_id);
        }
        for (tree_id, ver, buckets, deps) in built {
            rebuilt += 1;
            drop_tree(table, &mut touched, tree_id);
            let mut keys = Vec::with_capacity(buckets.len());
            for (key_sym, locs) in buckets {
                touched.insert(key_sym);
                keys.push(key_sym);
                table.buckets.entry(key_sym).or_default().extend(locs);
            }
            table.per_tree.insert(
                tree_id,
                LookupSlice {
                    ver,
                    keys: keys.into_boxed_slice(),
                    deps,
                },
            );
        }
        table.has_extra = table.per_tree.values().any(|slice| !slice.deps.is_empty());
        table.set_ver = set_ver;
    }
    table.verified_at = rev;
    table.built_phase = phase;
    let changed_keys = if existed {
        touched
    } else {
        FxHashSet::default()
    };
    (rebuilt, changed_keys)
}

fn scan_one(
    cx: &Cx<'_>,
    batch: &SyncBatch,
    spec: &QuerySpec<'_>,
    &(tree_id, root, ver): &(u32, u32, u32),
    no_crag: bool,
) -> SyncRow {
    let mut sub = Cx::new(cx.plan, cx.session, u32::MAX, batch.phase, cx.scope, true);
    sub.s.no_crag = no_crag;
    let buckets = scan_subtree(
        &mut sub,
        spec,
        &batch.env,
        Loc::new(tree_id, root),
        batch.keyed,
    );
    let mut deps = sub.take_deps(DepFrame::ZERO);
    deps.retain(|key, _| !matches!(*key, DepKey::Tree(t) | DepKey::Tag(t, _) if t == tree_id));
    (tree_id, ver, buckets, deps.drain().collect::<Box<[_]>>())
}

struct BatchGuard<'a> {
    batch: &'a SyncBatch,
    completed: bool,
}

impl Drop for BatchGuard<'_> {
    fn drop(&mut self) {
        if !self.completed && std::thread::panicking() {
            let (lock, cv) = &self.batch.finished;
            if let Ok(mut done) = lock.lock() {
                *done = true;
                cv.notify_all();
            }
        }
    }
}

fn run_batch(
    cx: &Cx<'_>,
    slot: &RwLock<LookupTable>,
    batch: &SyncBatch,
) -> (usize, FxHashSet<u32>) {
    let mut guard = BatchGuard {
        batch,
        completed: false,
    };
    let spec = batch.query.as_spec();
    let total = batch.todo.len();
    let session = cx.session;

    if rayon::current_thread_index().is_none() {
        let built: Vec<SyncRow> = if total >= 256 {
            batch
                .todo
                .par_iter()
                .filter_map(|entry| {
                    (!session.aborted()).then(|| scan_one(cx, batch, &spec, entry, true))
                })
                .collect()
        } else {
            batch
                .todo
                .iter()
                .take_while(|_| !session.aborted() && !cx.is_cut())
                .map(|entry| scan_one(cx, batch, &spec, entry, false))
                .collect()
        };
        let res = {
            let mut table = slot.write().expect("lookup_table");
            let merged = merge_batch(
                &mut table,
                &batch.dead_trees,
                built,
                batch.existed,
                batch.rev,
                batch.phase,
                batch.set_ver,
            );
            table.in_flight = None;
            merged
        };
        let (lock, cv) = &batch.finished;
        *lock.lock().expect("sync_batch finished") = true;
        cv.notify_all();
        guard.completed = true;
        return res;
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
                local_results.push(scan_one(cx, batch, &spec, entry, true));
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
        let done = batch.done.fetch_add(local_count, Ordering::AcqRel) + local_count;
        if done == total {
            let built = std::mem::take(&mut *batch.results.lock().expect("sync_batch results"));
            let res = {
                let mut table = slot.write().expect("lookup_table");
                let merged = merge_batch(
                    &mut table,
                    &batch.dead_trees,
                    built,
                    batch.existed,
                    batch.rev,
                    batch.phase,
                    batch.set_ver,
                );
                table.in_flight = None;
                merged
            };
            let (lock, cv) = &batch.finished;
            *lock.lock().expect("sync_batch finished") = true;
            cv.notify_all();
            guard.completed = true;
            return res;
        }
    }

    let (lock, cv) = &batch.finished;
    let mut done = lock.lock().expect("sync_batch finished");
    while !*done {
        done = cv.wait(done).expect("sync_batch finished");
    }
    guard.completed = true;
    (1, FxHashSet::default())
}

fn sync_table(cx: &mut Cx<'_>, slot: &RwLock<LookupTable>) -> (usize, FxHashSet<u32>) {
    let rev = cx.session.rel.rev;
    let phase = cx.phase_idx;
    let existing = {
        let table = slot.read().expect("lookup_table");
        let set_ver = cx.session.rel.version(DepKey::Set(table.set_sym));
        if is_fresh(&table, rev, phase, set_ver) {
            return (0, FxHashSet::default());
        }
        table.in_flight.clone()
    };
    if let Some(batch) = existing {
        return run_batch(cx, slot, &batch);
    }

    let batch = {
        let mut table = slot.write().expect("lookup_table");
        let set_ver = cx.session.rel.version(DepKey::Set(table.set_sym));
        if is_fresh(&table, rev, phase, set_ver) {
            return (0, FxHashSet::default());
        }
        if let Some(batch) = table.in_flight.clone() {
            batch
        } else {
            let members: Vec<_> = cx
                .session
                .set_members(table.set_sym, &cx.plan.ir.scopes[cx.scope].sees)
                .collect();
            let existed = table.built_phase != u16::MAX;
            let live_trees: FxHashSet<u32> =
                members.iter().map(|&(tree_id, _, _)| tree_id).collect();
            let dead_trees: Vec<u32> = table
                .per_tree
                .keys()
                .copied()
                .filter(|tree_id| !live_trees.contains(tree_id))
                .collect();
            let todo: Vec<_> = members
                .iter()
                .copied()
                .filter(|&(tree_id, _, ver)| {
                    table.per_tree.get(&tree_id).is_none_or(|slice| {
                        slice.ver != ver
                            || slice
                                .deps
                                .iter()
                                .any(|&(dep_key, dep_ver)| cx.dep_version(dep_key) != dep_ver)
                    })
                })
                .collect();
            if todo.is_empty() {
                return merge_batch(
                    &mut table,
                    &dead_trees,
                    Vec::new(),
                    existed,
                    rev,
                    phase,
                    set_ver,
                );
            }
            let batch = Arc::new(SyncBatch {
                todo,
                dead_trees,
                query: table.query.clone(),
                env: table.env.clone(),
                keyed: table.keyed,
                existed,
                rev,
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
