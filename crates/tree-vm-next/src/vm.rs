use std::borrow::Cow;
use std::io::Write;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rayon::prelude::*;
use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

use crate::crag::{Crag, Deps, Effects, MemoKey};
use crate::load::{Pass, Phase, Plan};
use crate::rel::{DepKey, Edge, Rel};
use crate::term::{self, Call, Elem, Env, Expr};
use crate::tree::{NONE, Tree};
use crate::val::{Loc, TRUE, Val, Vals, dedup, hash_vals_128, intern, live, resolve};

/// Low-level byte sink for `emit(...)`. Clients decide how to parse/store (Arrow, ClickHouse, TSV, etc.).
pub trait OutputSink: Send + Sync {
    fn write_bytes(&self, bytes: &[u8]);
}

#[derive(Default)]
pub struct VecSink(pub Mutex<Vec<u8>>);

impl OutputSink for VecSink {
    fn write_bytes(&self, bytes: &[u8]) {
        self.0.lock().expect("sink").extend_from_slice(bytes);
    }
}

pub struct FileSink(Mutex<std::io::BufWriter<std::fs::File>>);

impl FileSink {
    pub fn create(path: &std::path::Path) -> std::io::Result<Self> {
        Ok(FileSink(Mutex::new(std::io::BufWriter::new(
            std::fs::File::create(path)?,
        ))))
    }
    pub fn flush(&self) -> std::io::Result<()> {
        self.0.lock().expect("sink").flush()
    }
}

impl OutputSink for FileSink {
    fn write_bytes(&self, bytes: &[u8]) {
        let _ = self.0.lock().expect("sink").write_all(bytes);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    Hit,
    Miss,
    Cycle,
}

pub enum Event<'a> {
    PhaseEnd {
        phase: &'a str,
        mode: &'a str,
        items: usize,
        laps: usize,
        edges: usize,
        memos: usize,
        hits: u64,
        misses: u64,
        cycles: u64,
        rss_mb: u64,
        ns: u64,
    },
    Lap {
        phase: &'a str,
        lap: usize,
        stale: usize,
        flips: usize,
        ns: u64,
    },
    EvalSummary {
        phase: &'a str,
        rows: &'a [(u32, u8, u64, u64)],
    },
    ItemCut {
        phase: &'a str,
        file: &'a str,
        reason: &'a str,
        ms: u64,
    },
}

/// Simple out-of-loop observability sink.
pub trait EventSink: Send + Sync {
    fn on(&self, event: Event<'_>);
}

pub struct NoopSink;
impl EventSink for NoopSink {
    fn on(&self, _: Event<'_>) {}
}

type EvalAgg = FxHashMap<(u32, u32, u8), (u64, u64)>;

/// TSV observability sink: writes `phases.tsv`, `laps.tsv`, and aggregated `evals.tsv`.
pub struct TsvEventSink {
    phases: Mutex<std::io::BufWriter<std::fs::File>>,
    laps: Mutex<std::io::BufWriter<std::fs::File>>,
    evals: Mutex<EvalAgg>,
    evals_path: std::path::PathBuf,
}

impl TsvEventSink {
    pub fn new(dir: &std::path::Path) -> std::io::Result<Self> {
        std::fs::create_dir_all(dir)?;
        let mut phases = std::io::BufWriter::new(std::fs::File::create(dir.join("phases.tsv"))?);
        writeln!(
            phases,
            "phase\tmode\titems\tlaps\tedges\tmemos\thits\tmisses\tcycles\trss_mb\tms"
        )?;
        let mut laps = std::io::BufWriter::new(std::fs::File::create(dir.join("laps.tsv"))?);
        writeln!(laps, "phase\tlap\tstale\tflips\tms")?;
        Ok(TsvEventSink {
            phases: Mutex::new(phases),
            laps: Mutex::new(laps),
            evals: Mutex::new(FxHashMap::default()),
            evals_path: dir.join("evals.tsv"),
        })
    }

    pub fn flush(&self) -> std::io::Result<()> {
        self.phases.lock().expect("phases").flush()?;
        self.laps.lock().expect("laps").flush()?;
        let mut w = std::io::BufWriter::new(std::fs::File::create(&self.evals_path)?);
        writeln!(w, "phase\tfunc\toutcome\tcalls\tms")?;
        let mut rows: Vec<_> = self
            .evals
            .lock()
            .expect("evals")
            .iter()
            .map(|(&(p, f, o), &(c, ns))| (resolve(p), resolve(f), o, c, ns))
            .collect();
        rows.sort_by_key(|a| std::cmp::Reverse(a.4));
        for (p, f, o, c, ns) in rows {
            let tag = match o {
                0 => "hit",
                1 => "miss",
                _ => "cycle",
            };
            writeln!(w, "{p}\t{f}\t{tag}\t{c}\t{:.3}", ns as f64 / 1e6)?;
        }
        w.flush()
    }
}

impl EventSink for TsvEventSink {
    fn on(&self, event: Event<'_>) {
        match event {
            Event::PhaseEnd {
                phase,
                mode,
                items,
                laps,
                edges,
                memos,
                hits,
                misses,
                cycles,
                rss_mb,
                ns,
            } => {
                let mut w = self.phases.lock().expect("phases");
                let _ = writeln!(
                    w,
                    "{phase}\t{mode}\t{items}\t{laps}\t{edges}\t{memos}\t{hits}\t{misses}\t{cycles}\t{rss_mb}\t{:.3}",
                    ns as f64 / 1e6
                );
                let _ = w.flush();
            }
            Event::Lap {
                phase,
                lap,
                stale,
                flips,
                ns,
            } => {
                let mut w = self.laps.lock().expect("laps");
                let _ = writeln!(
                    w,
                    "{phase}\t{lap}\t{stale}\t{flips}\t{:.3}",
                    ns as f64 / 1e6
                );
                let _ = w.flush();
            }
            Event::EvalSummary { phase, rows } => {
                let p = intern(phase);
                let mut map = self.evals.lock().expect("evals");
                for &(f, o, calls, ns) in rows {
                    let e = map.entry((p, f, o)).or_default();
                    e.0 += calls;
                    e.1 += ns;
                }
            }
            Event::ItemCut {
                phase,
                file,
                reason,
                ms,
            } => {
                let mut w = self.laps.lock().expect("laps");
                let _ = writeln!(w, "{phase}\tCUT:{reason}\t{file}\t0\t{ms}");
                let _ = w.flush();
            }
        }
    }
}

pub type Native = fn(&mut Cx<'_>, &Call, &Env) -> Vals;
pub type MountFn<'a> = dyn Fn(u32, &str, &str, &str) -> Option<(Tree, u32)> + Sync + 'a;

#[derive(Debug, Clone)]
pub enum Body {
    Expr(Expr),
    Cases(Vec<Case>),
}

#[derive(Debug, Clone)]
pub struct Case {
    pub name: String,
    pub term: Elem,
    pub depth: usize,
    pub body: Expr,
}

#[derive(Debug, Clone)]
pub struct Define {
    pub name: String,
    pub name_sym: u32,
    pub params: Vec<u32>,
    pub body: Body,
    pub memo: bool,
}

pub enum Function {
    Native(Native),
    Define(Define),
}

#[derive(Default, Clone)]
pub struct Scope {
    pub names: FxHashMap<u32, u32>,
    pub data: FxHashMap<u32, Vals>,
    pub sees: Vec<u32>,
}

pub struct Program {
    pub functions: Vec<Function>,
    pub scopes: Vec<Scope>,
    pub edges: Vec<String>,
    pub attrs: Vec<String>,
    pub scope_kinds: Vec<u32>,
    pub root: u32,
}

#[derive(Clone)]
pub struct Item {
    pub tree: Tree,
    pub set: u32,
    pub scope: u32,
    pub base_scope: u32,
    pub version: u32,
    pub alive: bool,
    /// True once all leading local `Rewrite` phases have run on this item's current version.
    pub rewritten: bool,
}

pub fn rss_mb() -> u64 {
    let pid = std::process::id().to_string();
    std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok()?.trim().parse::<u64>().ok())
        .map_or(0, |kb| kb / 1024)
}

/// Persistent incremental VM state: Trees + Keyed Z-Set Relations + Red-Green CRAG Memos.
#[derive(Clone, Default)]
pub struct State {
    pub items: Vec<Item>,
    pub rel: Rel,
    pub crag: Crag,
    pub bits: Arc<[u32]>,
    pub item_deps: FxHashMap<(usize, u32), Deps>,
    pub item_out: FxHashMap<(usize, u32), Box<[u8]>>,
    pub reference_mode: bool,
    /// Optional cap on memos held in `Crag` (0 = unlimited). When hit between items, `Crag` resets safely.
    pub max_memos: usize,
    /// If true, drop phase-local memos at each phase boundary (for low-RAM cold monolith runs).
    pub drop_phase_memos: bool,
    /// Record per-function timing/counts inside `Cx` (zero locks; flushed once per phase).
    pub observe_evals: bool,
    /// Per-item wall-time budget in milliseconds (0 = unlimited). Cuts pathological outliers cleanly.
    pub item_budget_ms: u64,
    /// Per-item emitted edge cap (0 = unlimited).
    pub max_item_edges: usize,
    /// Cooperative abort flag set by timeout/RSS watchdog.
    pub abort: Option<Arc<AtomicBool>>,
}

impl State {
    #[inline]
    pub fn aborted(&self) -> bool {
        self.abort
            .as_ref()
            .is_some_and(|a| a.load(Ordering::Relaxed))
    }
    pub fn add_tree(&mut self, mut tree: Tree, set: u32, scope: u32) -> u32 {
        let id = self.items.len() as u32;
        let root = tree.root;
        tree.bits = self.bits.clone();
        tree.set_tag(root, intern("root"), TRUE);
        self.items.push(Item {
            tree,
            set,
            scope,
            base_scope: scope,
            version: 1,
            alive: true,
            rewritten: false,
        });
        self.rel.bump(DepKey::Tree(id));
        self.rel.bump(DepKey::Set(set));
        id
    }

    /// Incrementally replaces one item's tree in-place, retracting its old edges & marking it dirty.
    pub fn replace_tree(&mut self, id: u32, mut tree: Tree) {
        self.rel.retract_item(id);
        let item = &mut self.items[id as usize];
        let root = tree.root;
        tree.bits = self.bits.clone();
        tree.set_tag(root, intern("root"), TRUE);
        item.tree = tree;
        item.scope = item.base_scope;
        item.version += 1;
        item.alive = true;
        item.rewritten = false;
        let set = item.set;
        self.item_deps.retain(|&(_, f), _| f != id);
        self.item_out.retain(|&(_, f), _| f != id);
        self.rel.bump(DepKey::Tree(id));
        self.rel.bump_all_tags(id);
        self.rel.bump(DepKey::Set(set));
    }

    /// Incrementally removes an item, retracting its edges and marking its set dirty.
    pub fn remove_tree(&mut self, id: u32) {
        self.rel.retract_item(id);
        let item = &mut self.items[id as usize];
        item.alive = false;
        item.version += 1;
        let set = item.set;
        self.item_deps.retain(|&(_, f), _| f != id);
        self.item_out.retain(|&(_, f), _| f != id);
        self.rel.bump(DepKey::Tree(id));
        self.rel.bump_all_tags(id);
        self.rel.bump(DepKey::Set(set));
    }
}

/// Read-only execution configuration shared across `Cx` instances.
#[derive(Clone, Copy, Default)]
pub struct CxCfg<'a> {
    pub reference_mode: bool,
    pub observe_evals: bool,
    pub edge_only_deps: bool,
    pub item_budget_ms: u64,
    pub max_item_edges: usize,
    pub abort: Option<&'a AtomicBool>,
}

const LAP_SHARDS: usize = 64;
const LAP_SHARD_CAP: usize = 24_000;

struct SharedEntry {
    val: Box<[Val]>,
    effects: Effects,
    dep_keys: Box<[(DepKey, u32)]>,
}

/// Lap-scoped, 64-shard cross-file memo table shared across all parallel worker threads.
/// Valid for the entire lap because `&Rel` is immutable during a parallel lap.
pub struct SharedLapCache {
    shards: [std::sync::RwLock<FxHashMap<MemoKey, Arc<SharedEntry>>>; LAP_SHARDS],
}

impl Default for SharedLapCache {
    fn default() -> Self {
        SharedLapCache {
            shards: std::array::from_fn(|_| std::sync::RwLock::new(FxHashMap::default())),
        }
    }
}

impl SharedLapCache {
    #[inline]
    fn shard(&self, key: &MemoKey) -> &std::sync::RwLock<FxHashMap<MemoKey, Arc<SharedEntry>>> {
        use std::hash::BuildHasher;
        &self.shards[(rustc_hash::FxBuildHasher.hash_one(key) as usize) & (LAP_SHARDS - 1)]
    }
    #[inline]
    fn get(&self, key: &MemoKey) -> Option<Arc<SharedEntry>> {
        self.shard(key).read().expect("lap cache").get(key).cloned()
    }
    fn insert(&self, key: MemoKey, entry: SharedEntry) {
        let mut g = self.shard(&key).write().expect("lap cache");
        if g.len() >= LAP_SHARD_CAP {
            g.clear();
        }
        g.insert(key, Arc::new(entry));
    }
}

/// Evaluation context for a single item/pass execution.
/// Borrows `items` and `rel` immutably so fixpoint laps run in parallel across all cores!
pub struct Cx<'a> {
    pub program: &'a Program,
    pub items: &'a [Item],
    pub rel: &'a Rel,
    pub crag: &'a mut Crag,
    pub shared_lap: Option<&'a SharedLapCache>,
    /// Present ONLY when mutating `cur_item`'s tree topology (local `Rewrite` phases).
    pub local_tree: Option<&'a mut Tree>,
    pub cur_item: u32,
    pub mutated_tree: bool,
    /// Buffers tag writes to `cur_item` during immutable `Fixpoint` laps.
    pub tag_overlay: FxHashMap<(u32, u32), Val>,
    pub tag_overlay_ver: FxHashMap<u32, u32>,
    pub local_overlay_rev: u32,
    pub local_subtrees: FxHashMap<u64, (u32, Arc<crate::rel::SubtreeCache>)>,
    pub phase_idx: u16,
    pub scope: usize,
    pub anchor: Loc,
    pub track_deps: bool,
    pub edge_only_deps: bool,
    pub reference_mode: bool,
    pub observe_evals: bool,
    pub max_item_edges: usize,
    pub abort: Option<&'a AtomicBool>,
    pub deps_stack: Vec<Deps>,
    pub spare_deps: Vec<Deps>,
    pub open: FxHashMap<MemoKey, usize>,
    pub busy: Vec<(Vals, bool)>,
    pub low: usize,
    pub verifying: FxHashSet<u32>,
    pub wrote: Vec<Edge>,
    pub out: Vec<u8>,
    pub staged: Vec<(Loc, u32)>,
    pub staged_tags: Vec<(Loc, u32, Val)>,
    pub holders: Vec<u32>,
    pub mounts: Vec<(Loc, String, String)>,
    pub hits: u64,
    pub misses: u64,
    pub cycles: u64,
    pub steps: u64,
    pub deadline: Option<Instant>,
    pub cut: bool,
    pub cut_reason: &'static str,
    pub eval_stats: FxHashMap<(u32, u8), (u64, u64)>,
}

impl<'a> Cx<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        program: &'a Program,
        items: &'a [Item],
        rel: &'a Rel,
        crag: &'a mut Crag,
        shared_lap: Option<&'a SharedLapCache>,
        local_tree: Option<&'a mut Tree>,
        cur_item: u32,
        phase_idx: u16,
        scope: usize,
        track_deps: bool,
        cfg: CxCfg<'a>,
    ) -> Self {
        let deadline = (cfg.item_budget_ms > 0)
            .then(|| Instant::now() + Duration::from_millis(cfg.item_budget_ms));
        Cx {
            program,
            items,
            rel,
            crag,
            shared_lap,
            local_tree,
            cur_item,
            mutated_tree: false,
            tag_overlay: FxHashMap::default(),
            tag_overlay_ver: FxHashMap::default(),
            local_overlay_rev: 0,
            local_subtrees: FxHashMap::default(),
            phase_idx,
            scope,
            anchor: Loc::default(),
            track_deps,
            edge_only_deps: cfg.edge_only_deps,
            reference_mode: cfg.reference_mode,
            observe_evals: cfg.observe_evals,
            max_item_edges: cfg.max_item_edges,
            abort: cfg.abort,
            deps_stack: vec![Deps::default()],
            spare_deps: Vec::new(),
            open: FxHashMap::default(),
            busy: Vec::new(),
            low: usize::MAX,
            verifying: FxHashSet::default(),
            wrote: Vec::new(),
            out: Vec::new(),
            staged: Vec::new(),
            staged_tags: Vec::new(),
            holders: Vec::new(),
            mounts: Vec::new(),
            hits: 0,
            misses: 0,
            cycles: 0,
            steps: 0,
            deadline,
            cut: false,
            cut_reason: "",
            eval_stats: FxHashMap::default(),
        }
    }

    #[inline]
    pub fn aborted(&self) -> bool {
        self.abort.is_some_and(|a| a.load(Ordering::Relaxed))
    }

    #[inline]
    pub fn push_deps(&mut self) {
        let mut d = self.spare_deps.pop().unwrap_or_default();
        d.clear();
        self.deps_stack.push(d);
    }

    #[inline]
    pub fn recycle_deps(&mut self, mut d: Deps) {
        if self.spare_deps.len() < 32 && d.keys.capacity() <= 64 && d.memos.capacity() <= 64 {
            d.clear();
            self.spare_deps.push(d);
        }
    }

    #[inline]
    pub fn record_eval(&mut self, func_sym: u32, outcome: Outcome, ns: u64) {
        if !self.observe_evals {
            return;
        }
        let o = match outcome {
            Outcome::Hit => 0,
            Outcome::Miss => 1,
            Outcome::Cycle => 2,
        };
        let e = self.eval_stats.entry((func_sym, o)).or_default();
        e.0 += 1;
        e.1 += ns;
    }

    #[inline]
    pub fn dep_version(&self, k: DepKey) -> u32 {
        let base = self.rel.version(k);
        if let DepKey::Tag(t, tk) = k
            && t == self.cur_item
            && let Some(&delta) = self.tag_overlay_ver.get(&tk)
        {
            return base.wrapping_add(delta);
        }
        base
    }

    #[inline]
    pub fn read_key(&mut self, k: DepKey) {
        if !self.track_deps {
            return;
        }
        if self.edge_only_deps
            && !matches!(k, DepKey::Edge(..) | DepKey::KindPhases(..))
            && (self.tag_overlay_ver.is_empty()
                || !matches!(k, DepKey::Tag(t, _) if t == self.cur_item))
        {
            return;
        }
        let v = self.dep_version(k);
        if let Some(top) = self.deps_stack.last_mut() {
            top.record_key(k, v);
        }
    }

    #[inline]
    pub fn read_memo(&mut self, id: u32) {
        if !self.track_deps {
            return;
        }
        if let Some(m) = self.crag.get(id) {
            let (ser, chg) = (m.serial, m.changed_at);
            if let Some(top) = self.deps_stack.last_mut() {
                top.record_memo(id, ser, chg);
            }
        }
    }

    #[inline]
    pub fn tree(&self, ti: u32) -> &Tree {
        if ti == self.cur_item
            && let Some(ref local) = self.local_tree
        {
            return local;
        }
        &self.items[ti as usize].tree
    }

    #[inline]
    pub fn local_tree_mut(&mut self, ti: u32) -> &mut Tree {
        debug_assert_eq!(ti, self.cur_item);
        self.local_tree
            .as_deref_mut()
            .expect("tree mutation only allowed in Rewrite phases")
    }

    #[inline]
    pub fn node_kind(&mut self, at: Loc) -> u32 {
        self.read_key(DepKey::Tree(at.tree));
        self.tree(at.tree).nodes[at.node as usize].spec.kind
    }

    #[inline]
    pub fn node_tag(&mut self, at: Loc, k: u32) -> Option<Val> {
        if k == crate::val::NAMED || k == crate::val::LABELLED {
            self.read_key(DepKey::Tree(at.tree));
            return self.tree(at.tree).tag(at.node, k);
        }
        self.read_key(DepKey::Tag(at.tree, k));
        if at.tree == self.cur_item
            && let Some(&v) = self.tag_overlay.get(&(at.node, k))
        {
            return Some(v);
        }
        self.tree(at.tree).tag(at.node, k)
    }

    pub fn set_tag(&mut self, at: Loc, k: u32, v: Val) {
        if at.tree == self.cur_item
            && let Some(ref mut local) = self.local_tree
        {
            if local.tag(at.node, k) != Some(v) {
                local.set_tag(at.node, k, v);
            }
            return;
        }
        debug_assert_eq!(at.tree, self.cur_item);
        let prev = self
            .tag_overlay
            .get(&(at.node, k))
            .copied()
            .or_else(|| self.tree(at.tree).tag(at.node, k));
        if prev != Some(v) {
            self.tag_overlay.insert((at.node, k), v);
            *self.tag_overlay_ver.entry(k).or_default() += 1;
            self.local_overlay_rev = self.local_overlay_rev.wrapping_add(1);
        }
    }

    pub fn edges(&mut self, kind: u16, at: Loc, slot: usize) -> SmallVec<[&Edge; 4]> {
        let max_p = self.phase_idx;
        if self.track_deps {
            self.read_key(DepKey::KindPhases(kind, max_p));
            let phases = self.rel.visible_phases(kind, max_p);
            for p in phases {
                self.read_key(DepKey::Edge(p, at, kind, slot as u32));
            }
        }
        self.rel.edges(kind, at, slot, max_p)
    }

    pub fn link(&mut self, kind: u16, from: Loc, to: Loc, attrs: Box<[Val]>) {
        self.wrote.push(Edge {
            kind,
            from,
            to,
            attrs,
        });
    }

    pub fn up(&mut self, at: Loc, depth: usize) -> Option<Loc> {
        self.read_key(DepKey::Tree(at.tree));
        let t = self.tree(at.tree);
        let mut cur = at.node;
        for _ in 0..depth {
            cur = t.nodes[cur as usize].parent;
            if cur == NONE {
                return None;
            }
        }
        Some(Loc::new(at.tree, cur))
    }

    /// O(1) enclosing scope lookup on frozen trees; parent-walk fallback while mutating.
    pub fn owner(&mut self, at: Loc) -> Loc {
        self.read_key(DepKey::Tree(at.tree));
        let t = self.tree(at.tree);
        if let Some(&o) = t.owner.get(at.node as usize) {
            return Loc::new(at.tree, o);
        }
        let mut n = at.node;
        while !self
            .program
            .scope_kinds
            .contains(&t.nodes[n as usize].spec.kind)
            && t.nodes[n as usize].parent != NONE
        {
            n = t.nodes[n as usize].parent;
        }
        Loc::new(at.tree, n)
    }

    pub fn text(&mut self, v: Val) -> Cow<'_, str> {
        match v {
            Val::Sym(s) => resolve(s).into(),
            Val::Int(i) => i.to_string().into(),
            Val::Node(l) | Val::Type(l) => {
                self.read_key(DepKey::Tree(l.tree));
                self.tree(l.tree).text(l.node).into()
            }
            Val::Stop => "".into(),
        }
    }

    pub fn symbol(&mut self, v: Val) -> u32 {
        match v {
            Val::Sym(s) => s,
            other => intern(&self.text(other)),
        }
    }

    pub fn arg(&mut self, c: &Call, i: usize, env: &Env) -> Vals {
        c.args.get(i).map_or_else(Vals::new, |e| self.eval(e, env))
    }

    pub fn named<'c>(&self, c: &'c Call, name: &str) -> Option<&'c Expr> {
        let n = intern(name);
        c.named.iter().find(|x| x.0 == n).map(|x| &x.1)
    }

    pub fn sym(&mut self, c: &Call, i: usize, env: &Env) -> &'static str {
        let v = self.arg(c, i, env);
        resolve(v.first().map_or(intern(""), |x| self.symbol(*x)))
    }

    pub fn apply(&mut self, c: &Call, i: usize, env: &Env, x: Vals) -> Vals {
        c.args
            .get(i)
            .map_or_else(Vals::new, |e| self.apply_expr(e, env, x))
    }

    pub fn apply_expr(&mut self, e: &Expr, env: &Env, x: Vals) -> Vals {
        match e {
            Expr::Lambda(p, body) => {
                let mut env = env.clone();
                env.push((*p, x));
                self.eval(body, &env)
            }
            other => self.eval(other, env),
        }
    }

    pub fn apply_staged(&mut self) {
        for (at, k, v) in std::mem::take(&mut self.staged_tags) {
            self.set_tag(at, k, v);
        }
        for (at, holder) in std::mem::take(&mut self.staged) {
            let has_kids = self.tree(at.tree).nodes[holder as usize].first != NONE;
            if has_kids {
                self.mutated_tree = true;
                let t = self.local_tree_mut(at.tree);
                while t.nodes[holder as usize].first != NONE {
                    t.splice(t.nodes[holder as usize].first, at.node, NONE);
                }
            }
            let (flags, moved_tags, bits) = {
                let t = self.local_tree_mut(at.tree);
                let flags = t.nodes[holder as usize].spec.flags
                    & !(crate::tree::NAMED_FLAG | crate::tree::MOUNTED_FLAG | crate::tree::SYNTH);
                t.nodes[holder as usize].spec.flags &= !flags;
                let moved = t.tags.remove(&holder).unwrap_or_default();
                (flags, moved, t.bits.clone())
            };
            if flags != 0 {
                let mut f = flags;
                while f != 0 {
                    let bit_idx = f.trailing_zeros();
                    f &= f - 1;
                    if let Some(&k) = bits.get((bit_idx - 1) as usize) {
                        self.set_tag(at, k, TRUE);
                    }
                }
            }
            for (k, v) in moved_tags {
                self.set_tag(at, k, v);
            }
            self.holders.push(holder);
        }
    }

    pub fn eval(&mut self, e: &Expr, env: &Env) -> Vals {
        self.steps += 1;
        if self.steps & 4095 == 0 {
            if self.aborted() {
                self.cut = true;
                self.cut_reason = "abort";
            } else if self.deadline.is_some_and(|d| Instant::now() >= d) {
                self.cut = true;
                self.cut_reason = "timeout";
            } else if self.max_item_edges > 0 && self.wrote.len() > self.max_item_edges {
                self.cut = true;
                self.cut_reason = "edges";
            }
        }
        if self.cut {
            return Vals::new();
        }
        match e {
            Expr::Var(v) => term::get(env, *v).cloned().unwrap_or_default(),
            Expr::Lit(v) => v.clone(),
            Expr::Or(alts) => {
                for a in alts {
                    let v = self.eval(a, env);
                    if !v.is_empty() {
                        return v;
                    }
                }
                Vals::new()
            }
            Expr::Lambda(..) => Vals::new(),
            Expr::Term(t) => {
                let at = self.anchor;
                let mut out = Vec::new();
                term::build(self, at, t, env, &mut out);
                out.into_iter()
                    .map(|n| Val::Node(Loc::new(at.tree, n)))
                    .collect()
            }
            Expr::Call(c) => {
                let Some(&f) = self.program.scopes[self.scope].names.get(&c.f) else {
                    return Vals::new();
                };
                match &self.program.functions[f as usize] {
                    Function::Native(n) => n(self, c, env),
                    Function::Define(d) => {
                        let args: SmallVec<[Vals; 4]> =
                            (0..c.args.len()).map(|i| self.arg(c, i, env)).collect();
                        self.call_define(d, f, args)
                    }
                }
            }
        }
    }

    /// Salsa Red-Green verification with in-place Early Cutoff!
    pub fn verify_memo(&mut self, id: u32, serial: u32) -> bool {
        if self.reference_mode {
            return false;
        }
        let rev = self.rel.rev;
        let Some(m) = self.crag.get(id) else {
            return false;
        };
        if m.serial != serial {
            return false;
        }
        if m.verified_at == rev && self.tag_overlay_ver.is_empty() {
            return true;
        }
        if !self.verifying.insert(id) {
            return false;
        }
        let keys_ok = m.dep_keys.iter().all(|&(k, v)| self.dep_version(k) == v);
        if !keys_ok {
            self.verifying.remove(&id);
            return false;
        }
        let children: SmallVec<[(u32, u32, u32); 8]> = m.dep_memos.iter().copied().collect();
        for (cid, cser, observed_chg) in children {
            let green = stacker::maybe_grow(1 << 16, 1 << 22, || {
                if self.verify_memo(cid, cser) {
                    return self
                        .crag
                        .get(cid)
                        .is_some_and(|c| c.serial == cser && c.changed_at == observed_chg);
                }
                if self.track_deps && self.recompute_memo(cid, cser) {
                    return self.crag.get(cid).is_some_and(|c| {
                        c.serial == cser && c.verified_at == rev && c.changed_at == observed_chg
                    });
                }
                false
            });
            if !green {
                self.verifying.remove(&id);
                return false;
            }
        }
        self.verifying.remove(&id);
        if self.tag_overlay_ver.is_empty() {
            self.crag.mark_verified(id, serial, rev);
        }
        true
    }

    fn recompute_memo(&mut self, cid: u32, cser: u32) -> bool {
        let Some(m) = self.crag.get(cid) else {
            return false;
        };
        if m.serial != cser
            || m.key.func == u32::MAX
            || (m.key.func & 0x8000_0000) != 0
            || m.key.phase != self.phase_idx
        {
            return false;
        }
        let key = m.key.clone();
        if self.open.contains_key(&key) {
            return false;
        }
        let Function::Define(d) = &self.program.functions[key.func as usize] else {
            return false;
        };
        let Some(Val::Int(scope)) = key.args.first().copied() else {
            return false;
        };
        if !d.params.is_empty() && key.args.get(1) == Some(&Val::Stop) {
            return false;
        }
        if key
            .args
            .iter()
            .any(|v| matches!(v, Val::Node(l) if l.tree == u32::MAX))
        {
            return false;
        }
        let mut args: SmallVec<[Vals; 4]> = SmallVec::new();
        let mut cur = Vals::new();
        for &v in &key.args[1..] {
            if v == Val::Stop {
                args.push(std::mem::take(&mut cur));
            } else {
                cur.push(v);
            }
        }
        if args.len() != d.params.len() {
            return false;
        }
        let saved_scope = std::mem::replace(&mut self.scope, scope as usize);
        let (wm, om) = (self.wrote.len(), self.out.len());
        self.push_deps();
        let _ = self.eval_define(d, &args, key, false);
        if let Some(d) = self.deps_stack.pop() {
            self.recycle_deps(d);
        }
        self.wrote.truncate(wm);
        self.out.truncate(om);
        self.scope = saved_scope;
        true
    }

    pub fn verify_deps(&mut self, deps: &Deps) -> bool {
        if self.reference_mode {
            return false;
        }
        if deps.keys.iter().any(|(&k, &v)| self.dep_version(k) != v) {
            return false;
        }
        if deps.memos.is_empty() {
            return true;
        }
        let rev = self.rel.rev;
        let memos: Vec<(u32, u32, u32)> = deps
            .memos
            .iter()
            .map(|(&id, &(ser, chg))| (id, ser, chg))
            .collect();
        for (id, ser, chg) in memos {
            let green = if self.verify_memo(id, ser) {
                self.crag
                    .get(id)
                    .is_some_and(|m| m.serial == ser && m.changed_at == chg)
            } else if self.recompute_memo(id, ser) {
                self.crag
                    .get(id)
                    .is_some_and(|m| m.serial == ser && m.verified_at == rev && m.changed_at == chg)
            } else {
                false
            };
            if !green {
                return false;
            }
        }
        true
    }

    fn make_key(&self, func: u32, args: &[Vals]) -> MemoKey {
        let mut flat: SmallVec<[Val; 4]> = SmallVec::new();
        flat.push(Val::Int(self.scope as i64));
        for a in args {
            if a.len() <= 4 {
                flat.extend_from_slice(a);
            } else {
                let h = hash_vals_128(a);
                flat.push(Val::Node(Loc::new(u32::MAX, a.len() as u32)));
                flat.push(Val::Int(h as i64));
                flat.push(Val::Int((h >> 64) as i64));
            }
            flat.push(Val::Stop);
        }
        MemoKey {
            phase: self.phase_idx,
            func,
            args: flat,
        }
    }

    fn is_shareable(&self, args: &[Vals]) -> bool {
        self.shared_lap.is_some()
            && self.tag_overlay_ver.is_empty()
            && !args.iter().any(|a| {
                a.len() <= 4
                    && a.iter()
                        .any(|v| v.loc().is_some_and(|l| l.tree == self.cur_item))
            })
    }

    fn memo_lookup(&mut self, key: &MemoKey, share: bool, name_sym: u32) -> Option<Vals> {
        if !self.track_deps || self.reference_mode {
            return None;
        }
        if share
            && let Some(shared) = self.shared_lap
            && let Some(entry) = shared.get(key)
        {
            if let Some(top) = self.deps_stack.last_mut() {
                for &(k, v) in &entry.dep_keys {
                    top.record_key(k, v);
                }
            }
            if !entry.effects.is_empty() {
                self.wrote.extend(entry.effects.edges.iter().cloned());
                self.out.extend_from_slice(&entry.effects.out);
            }
            self.hits += 1;
            self.record_eval(name_sym, Outcome::Hit, 0);
            return Some(Vals::from_slice(&entry.val));
        }
        if let Some(id) = self.crag.find(key) {
            let serial = self.crag.get(id).expect("memo").serial;
            if self.verify_memo(id, serial) {
                self.read_memo(id);
                let m = self.crag.get(id).expect("memo");
                if !m.effects.is_empty() {
                    self.wrote.extend(m.effects.edges.iter().cloned());
                    self.out.extend_from_slice(&m.effects.out);
                }
                let vals = self.crag.vals_of(id);
                self.hits += 1;
                self.record_eval(name_sym, Outcome::Hit, 0);
                return Some(vals);
            }
        }
        None
    }

    #[allow(clippy::too_many_arguments)]
    fn memo_store(
        &mut self,
        key: MemoKey,
        vals: &Vals,
        wm: usize,
        om: usize,
        depth: usize,
        mut deps: Deps,
        share: bool,
    ) {
        let overlay_touched = !self.tag_overlay_ver.is_empty()
            && deps.keys.keys().any(|k| {
                matches!(*k, DepKey::Tag(t, tk) if t == self.cur_item && self.tag_overlay_ver.contains_key(&tk))
            });
        let current = !self.track_deps
            || (!overlay_touched && deps.keys.iter().all(|(&k, &v)| self.dep_version(k) == v));
        if self.track_deps && !self.reference_mode && !self.cut && self.low >= depth && current {
            self.low = usize::MAX;
            let effects = Effects {
                edges: self.wrote[wm..].into(),
                out: self.out[om..].into(),
            };
            if share && let Some(shared) = self.shared_lap {
                self.crag.flatten_deps(&mut deps);
                if let Some(top) = self.deps_stack.last_mut() {
                    for (&k, &v) in &deps.keys {
                        top.record_key(k, v);
                    }
                }
                let dep_keys = if deps.keys.is_empty() {
                    Box::default()
                } else {
                    deps.keys.drain().collect()
                };
                shared.insert(
                    key,
                    SharedEntry {
                        val: vals.iter().copied().collect(),
                        effects,
                        dep_keys,
                    },
                );
            } else {
                let rev = self.rel.rev;
                let id =
                    self.crag
                        .upsert(key, vals.iter().copied().collect(), effects, &mut deps, rev);
                self.read_memo(id);
            }
            self.recycle_deps(deps);
        } else if let Some(top) = self.deps_stack.last_mut() {
            top.merge_from(deps);
        } else {
            self.recycle_deps(deps);
        }
    }

    fn eval_body(&mut self, d: &Define, args: &[Vals]) -> Vals {
        let mut env: Env = d.params.iter().copied().zip(args.iter().cloned()).collect();
        match &d.body {
            Body::Expr(e) => self.eval(e, &env),
            Body::Cases(cs) => self.cases(cs.iter(), &mut env),
        }
    }

    fn call_define(&mut self, d: &Define, f: u32, mut args: SmallVec<[Vals; 4]>) -> Vals {
        if !d.memo {
            if args.is_empty() || args[0].len() == 1 {
                return self.eval_body(d, &args);
            }
            let first = args[0].clone();
            let mut out = Vals::new();
            for v in first {
                args[0] = v.one();
                out.extend(self.eval_body(d, &args));
            }
            return dedup(out);
        }
        if args.is_empty() || args[0].len() == 1 {
            return self.invoke_define(d, f, &args);
        }
        let first = args[0].clone();
        if first.len() > 4
            && self.track_deps
            && !self.reference_mode
            && self.tag_overlay_ver.is_empty()
        {
            let share = self.is_shareable(&args[1..]);
            let bkey = self.make_key(f | 0x8000_0000, &args);
            if let Some(hit) = self.memo_lookup(&bkey, share, d.name_sym) {
                return hit;
            }
            let (wm, om) = (self.wrote.len(), self.out.len());
            let saved_low = std::mem::replace(&mut self.low, usize::MAX);
            let depth = self.busy.len();
            self.push_deps();
            let mut out = Vals::new();
            for v in first {
                args[0] = v.one();
                out.extend(self.invoke_define(d, f, &args));
            }
            let out = dedup(out);
            let deps = self.deps_stack.pop().unwrap_or_default();
            self.memo_store(bkey, &out, wm, om, depth, deps, share);
            self.low = self.low.min(saved_low);
            return out;
        }
        let mut out = Vals::new();
        for v in first {
            args[0] = v.one();
            out.extend(self.invoke_define(d, f, &args));
        }
        dedup(out)
    }

    fn invoke_define(&mut self, d: &Define, f: u32, args: &[Vals]) -> Vals {
        let share = self.is_shareable(args);
        let key = self.make_key(f, args);
        if let Some(&depth) = self.open.get(&key) {
            self.busy[depth].1 = true;
            self.low = self.low.min(depth);
            self.cycles += 1;
            self.record_eval(d.name_sym, Outcome::Cycle, 0);
            return self.busy[depth].0.clone();
        }
        if let Some(hit) = self.memo_lookup(&key, share, d.name_sym) {
            return hit;
        }
        let t0 = (self.observe_evals && (self.misses & 15 == 0)).then(Instant::now);
        let vals = self.eval_define(d, args, key, share);
        self.misses += 1;
        let ns = t0.map_or(0, |t| (t.elapsed().as_nanos() as u64) * 16);
        self.record_eval(d.name_sym, Outcome::Miss, ns);
        vals
    }

    fn eval_define(&mut self, d: &Define, args: &[Vals], key: MemoKey, share: bool) -> Vals {
        let (wm, om) = (self.wrote.len(), self.out.len());
        let saved_low = std::mem::replace(&mut self.low, usize::MAX);
        let depth = self.busy.len();
        self.open.insert(key.clone(), depth);
        self.busy.push((Vals::new(), false));
        let (vals, deps) = stacker::maybe_grow(1 << 16, 1 << 22, || {
            loop {
                self.wrote.truncate(wm);
                self.out.truncate(om);
                self.push_deps();
                let got = self.eval_body(d, args);
                let deps = self.deps_stack.pop().unwrap_or_default();
                if !self.busy[depth].1 || self.busy[depth].0 == got || self.cut {
                    break (got, deps);
                }
                self.busy[depth] = (got, false);
                self.recycle_deps(deps);
            }
        });
        self.busy.pop();
        self.open.remove(&key);
        self.memo_store(key, &vals, wm, om, depth, deps, share);
        self.low = self.low.min(saved_low);
        vals
    }

    pub fn cases<'c>(&mut self, cases: impl IntoIterator<Item = &'c Case>, env: &mut Env) -> Vals {
        let at = env.first().and_then(|v| v.1.first().copied());
        let mark = env.len();
        for c in cases {
            env.truncate(mark);
            let ok = match at.and_then(Val::loc) {
                Some(l) => self
                    .up(l, c.depth)
                    .is_some_and(|a| term::matches(self, &c.term, a, env)),
                None => matches!(c.term, Elem::Any),
            };
            if ok {
                let v = self.eval(&c.body, env);
                if !v.is_empty() {
                    env.truncate(mark);
                    return live(&v);
                }
            }
        }
        env.truncate(mark);
        Vals::new()
    }
}

pub fn run_pipeline(
    plan: &Plan,
    state: &mut State,
    mount: &MountFn<'_>,
    out_sink: &dyn OutputSink,
    events: &dyn EventSink,
) {
    for (&base, conds) in &plan.variants {
        let files: Vec<u32> = (0..state.items.len() as u32)
            .filter(|&f| {
                state.items[f as usize].alive && state.items[f as usize].base_scope == base
            })
            .collect();
        let mut mask = 0;
        let cfg = CxCfg {
            reference_mode: state.reference_mode,
            observe_evals: state.observe_evals,
            edge_only_deps: false,
            item_budget_ms: state.item_budget_ms,
            max_item_edges: state.max_item_edges,
            abort: state.abort.as_deref(),
        };
        let mut cx = Cx::new(
            &plan.program,
            &state.items,
            &state.rel,
            &mut state.crag,
            None,
            None,
            u32::MAX,
            0,
            base as usize,
            false,
            cfg,
        );
        for (b, terms) in conds.iter().enumerate() {
            let hit = files.iter().any(|&f| {
                let order = cx.tree(f).order(cx.tree(f).root);
                order.into_iter().any(|n| {
                    terms
                        .iter()
                        .any(|t| term::matches(&mut cx, t, Loc::new(f, n), &mut Default::default()))
                })
            });
            mask |= (hit as u32) << b;
        }
        drop(cx);
        for f in files {
            let item = &mut state.items[f as usize];
            if item.scope != base + mask {
                item.scope = base + mask;
                item.rewritten = false;
            }
        }
    }

    let mut pi = 0;
    while pi < plan.phases.len() {
        if state.aborted() {
            break;
        }
        if plan.phases[pi].local_rewrite {
            let mut end = pi + 1;
            while end < plan.phases.len()
                && plan.phases[end].local_rewrite
                && plan.phases[end].walks == plan.phases[pi].walks
            {
                end += 1;
            }
            run_local_rewrite_group(plan, pi..end, state, mount, events);
            pi = end;
        } else {
            run_fixpoint_phase(plan, pi, state, mount, out_sink, events);
            pi += 1;
        }
    }

    for item in &mut state.items {
        if item.alive {
            item.rewritten = true;
        }
    }
}

fn run_local_rewrite_group(
    plan: &Plan,
    range: std::ops::Range<usize>,
    state: &mut State,
    mount: &MountFn<'_>,
    events: &dyn EventSink,
) {
    let walks = &plan.phases[range.start].walks;
    let label: String = range
        .clone()
        .map(|i| plan.phases[i].name.as_str())
        .collect::<Vec<_>>()
        .join("+");
    let t0 = Instant::now();
    let targets: Vec<u32> = (0..state.items.len() as u32)
        .filter(|&f| {
            let it = &state.items[f as usize];
            it.alive && !it.rewritten && walks.contains(&it.set)
        })
        .collect();
    if targets.is_empty() {
        return;
    }

    let mut work: Vec<(u32, Item)> = targets
        .iter()
        .map(|&f| {
            (
                f,
                std::mem::replace(&mut state.items[f as usize], dummy_item()),
            )
        })
        .collect();

    let scope_kinds = &plan.program.scope_kinds;
    let can_compact: Vec<bool> = targets
        .iter()
        .map(|&f| !state.rel.has_edge_refs(f))
        .collect();

    let cfg = CxCfg {
        reference_mode: false,
        observe_evals: false,
        edge_only_deps: false,
        item_budget_ms: state.item_budget_ms,
        max_item_edges: 0,
        abort: state.abort.as_deref(),
    };
    let empty_rel = Rel::default();
    work.par_iter_mut()
        .zip(can_compact.par_iter())
        .for_each(|((ti, item), &compact_ok)| {
            if cfg.abort.is_some_and(|a| a.load(Ordering::Relaxed)) {
                return;
            }
            let item_t0 = Instant::now();
            let host = item.scope as usize;
            let mut local_crag = Crag::default();
            let mut cut_reason = "";
            for pi in range.clone() {
                let phase = &plan.phases[pi];
                let mut cx = Cx::new(
                    &plan.program,
                    &[],
                    &empty_rel,
                    &mut local_crag,
                    None,
                    Some(&mut item.tree),
                    0,
                    pi as u16,
                    host,
                    false,
                    cfg,
                );
                run_item_regions(&mut cx, plan, mount, 0, host, pi, phase);
                if cx.cut {
                    cut_reason = cx.cut_reason;
                    break;
                }
            }
            if !cut_reason.is_empty() && cut_reason != "abort" {
                events.on(Event::ItemCut {
                    phase: &label,
                    file: &item.tree.name,
                    reason: cut_reason,
                    ms: item_t0.elapsed().as_millis() as u64,
                });
            }
            if compact_ok {
                item.tree.compact(*ti, scope_kinds);
            } else {
                item.tree.freeze(scope_kinds);
            }
        });

    let count = work.len();
    for (ti, item) in work {
        state.items[ti as usize] = item;
    }
    events.on(Event::PhaseEnd {
        phase: &label,
        mode: "rewrite",
        items: count,
        laps: 1,
        edges: state.rel.edge_count(),
        memos: state.crag.len(),
        hits: 0,
        misses: 0,
        cycles: 0,
        rss_mb: rss_mb(),
        ns: t0.elapsed().as_nanos() as u64,
    });
}

struct ItemResult {
    f: u32,
    deps: Deps,
    wrote: Vec<Edge>,
    out: Vec<u8>,
    tag_overlay: FxHashMap<(u32, u32), Val>,
    eval_stats: FxHashMap<(u32, u8), (u64, u64)>,
    hits: u64,
    misses: u64,
    cycles: u64,
    mutated_tree: bool,
    cut_reason: &'static str,
    ms: u64,
}

impl Cx<'_> {
    fn into_result(mut self, f: u32, t0: Instant) -> ItemResult {
        let deps = self.deps_stack.pop().unwrap_or_default();
        let was_cut = self.cut;
        ItemResult {
            f,
            deps,
            wrote: if was_cut { Vec::new() } else { self.wrote },
            out: if was_cut { Vec::new() } else { self.out },
            tag_overlay: if was_cut {
                FxHashMap::default()
            } else {
                self.tag_overlay
            },
            eval_stats: self.eval_stats,
            hits: self.hits,
            misses: self.misses,
            cycles: self.cycles,
            mutated_tree: self.mutated_tree,
            cut_reason: self.cut_reason,
            ms: t0.elapsed().as_millis() as u64,
        }
    }
}

fn run_fixpoint_phase(
    plan: &Plan,
    pi: usize,
    state: &mut State,
    mount: &MountFn<'_>,
    out_sink: &dyn OutputSink,
    events: &dyn EventSink,
) {
    let phase = &plan.phases[pi];
    let t0 = Instant::now();
    for item in &mut state.items {
        if item.alive {
            item.tree.freeze(&plan.program.scope_kinds);
        }
    }

    let n = state.items.len();
    let (mut laps, mut total_items, mut hits, mut misses, mut cycles) = (0, 0, 0u64, 0u64, 0u64);
    let mut phase_evals: FxHashMap<(u32, u8), (u64, u64)> = FxHashMap::default();
    let bounded = state.max_memos > 0 || state.drop_phase_memos;

    loop {
        if state.aborted() {
            break;
        }
        let lap_t0 = Instant::now();
        laps += 1;

        let all_leaf = !state.reference_mode
            && (0..n as u32).all(|f| {
                state
                    .item_deps
                    .get(&(pi, f))
                    .is_none_or(|d| d.memos.is_empty())
            });
        let stale: Vec<u32> = if all_leaf {
            let (rel, items, item_deps) = (&state.rel, &state.items, &state.item_deps);
            (0..n as u32)
                .into_par_iter()
                .filter(|&f| {
                    let it = &items[f as usize];
                    it.alive
                        && phase.walks.contains(&it.set)
                        && item_deps
                            .get(&(pi, f))
                            .is_none_or(|d| d.keys.iter().any(|(&k, &v)| rel.version(k) != v))
                })
                .collect()
        } else {
            let cfg = CxCfg {
                reference_mode: state.reference_mode,
                observe_evals: state.observe_evals,
                edge_only_deps: state.drop_phase_memos,
                item_budget_ms: state.item_budget_ms,
                max_item_edges: state.max_item_edges,
                abort: state.abort.as_deref(),
            };
            (0..n as u32)
                .filter(|&f| {
                    let it = &state.items[f as usize];
                    if !it.alive || !phase.walks.contains(&it.set) {
                        return false;
                    }
                    if cfg.reference_mode {
                        return true;
                    }
                    let Some(deps) = state.item_deps.get(&(pi, f)) else {
                        return true;
                    };
                    if deps.keys.iter().any(|(&k, &v)| state.rel.version(k) != v) {
                        return true;
                    }
                    if deps.memos.is_empty() {
                        return false;
                    }
                    let deps = deps.clone();
                    let mut vcx = Cx::new(
                        &plan.program,
                        &state.items,
                        &state.rel,
                        &mut state.crag,
                        None,
                        None,
                        f,
                        pi as u16,
                        it.scope as usize,
                        true,
                        cfg,
                    );
                    let green = vcx.verify_deps(&deps);
                    hits += vcx.hits;
                    misses += vcx.misses;
                    cycles += vcx.cycles;
                    for (k, (c, ns)) in vcx.eval_stats {
                        let e = phase_evals.entry(k).or_default();
                        e.0 += c;
                        e.1 += ns;
                    }
                    !green
                })
                .collect()
        };

        if stale.is_empty() {
            break;
        }
        total_items += stale.len();
        let mut deltas = Vec::new();
        let use_parallel = stale.len() >= 16 && !state.reference_mode && !phase.mutates_tree;

        let apply_result =
            |state: &mut State,
             res: ItemResult,
             deltas: &mut Vec<(u32, bool)>,
             hits: &mut u64,
             misses: &mut u64,
             cycles: &mut u64,
             phase_evals: &mut FxHashMap<(u32, u8), (u64, u64)>| {
                let f = res.f;
                if !res.cut_reason.is_empty() && res.cut_reason != "abort" {
                    events.on(Event::ItemCut {
                        phase: &phase.name,
                        file: &state.items[f as usize].tree.name,
                        reason: res.cut_reason,
                        ms: res.ms,
                    });
                }
                if !res.tag_overlay.is_empty() {
                    let mut touched = FxHashSet::default();
                    let tree = &mut state.items[f as usize].tree;
                    for ((node, k), v) in res.tag_overlay {
                        tree.set_tag(node, k, v);
                        touched.insert(k);
                    }
                    for k in touched {
                        state.rel.bump(DepKey::Tag(f, k));
                    }
                }
                let mut deps = res.deps;
                for (k, v) in deps.keys.iter_mut() {
                    if matches!(*k, DepKey::Tree(t) | DepKey::Tag(t, _) if t == f) {
                        *v = state.rel.version(*k);
                    }
                }
                *hits += res.hits;
                *misses += res.misses;
                *cycles += res.cycles;
                for (k, (c, ns)) in res.eval_stats {
                    let e = phase_evals.entry(k).or_default();
                    e.0 += c;
                    e.1 += ns;
                }
                if !res.out.is_empty() || state.item_out.contains_key(&(pi, f)) {
                    state.item_out.insert((pi, f), res.out.into_boxed_slice());
                }
                deltas.extend(state.rel.diff_item(pi as u16, f, &res.wrote));
                state.item_deps.insert((pi, f), deps);
            };

        if use_parallel {
            let shared_lap = SharedLapCache::default();
            let cfg = CxCfg {
                reference_mode: state.reference_mode,
                observe_evals: state.observe_evals,
                edge_only_deps: state.drop_phase_memos,
                item_budget_ms: state.item_budget_ms,
                max_item_edges: state.max_item_edges,
                abort: state.abort.as_deref(),
            };
            let (items, rel) = (&state.items, &state.rel);
            let results: Vec<ItemResult> = stale
                .par_iter()
                .map_init(Crag::default, |local_crag, &f| {
                    let item_t0 = Instant::now();
                    let host = items[f as usize].scope as usize;
                    let mut cx = Cx::new(
                        &plan.program,
                        items,
                        rel,
                        local_crag,
                        Some(&shared_lap),
                        None,
                        f,
                        pi as u16,
                        host,
                        true,
                        cfg,
                    );
                    if cfg.abort.is_some_and(|a| a.load(Ordering::Relaxed)) {
                        cx.cut = true;
                        cx.cut_reason = "abort";
                    } else {
                        run_item_regions(&mut cx, plan, mount, f, host, pi, phase);
                    }
                    let mut res = cx.into_result(f, item_t0);
                    local_crag.flatten_deps(&mut res.deps);
                    local_crag.clear();
                    res
                })
                .collect();
            for res in results {
                apply_result(
                    state,
                    res,
                    &mut deltas,
                    &mut hits,
                    &mut misses,
                    &mut cycles,
                    &mut phase_evals,
                );
            }
        } else {
            for &f in &stale {
                if state.aborted() {
                    break;
                }
                let item_t0 = Instant::now();
                let host = state.items[f as usize].scope as usize;
                let mut swapped_tree = phase
                    .mutates_tree
                    .then(|| std::mem::take(&mut state.items[f as usize].tree));
                let cfg = CxCfg {
                    reference_mode: state.reference_mode,
                    observe_evals: state.observe_evals,
                    edge_only_deps: state.drop_phase_memos,
                    item_budget_ms: state.item_budget_ms,
                    max_item_edges: state.max_item_edges,
                    abort: state.abort.as_deref(),
                };
                let mut res = {
                    let mut cx = Cx::new(
                        &plan.program,
                        &state.items,
                        &state.rel,
                        &mut state.crag,
                        None,
                        swapped_tree.as_mut(),
                        f,
                        pi as u16,
                        host,
                        true,
                        cfg,
                    );
                    run_item_regions(&mut cx, plan, mount, f, host, pi, phase);
                    cx.into_result(f, item_t0)
                };
                if let Some(mut tree) = swapped_tree {
                    if res.mutated_tree {
                        tree.freeze(&plan.program.scope_kinds);
                        let item = &mut state.items[f as usize];
                        item.version += 1;
                        let set = item.set;
                        state.rel.bump(DepKey::Tree(f));
                        state.rel.bump(DepKey::Set(set));
                    }
                    state.items[f as usize].tree = tree;
                }
                if bounded {
                    state.crag.flatten_deps(&mut res.deps);
                    if state.max_memos > 0 && state.crag.len() >= state.max_memos {
                        state.crag.clear();
                    }
                }
                apply_result(
                    state,
                    res,
                    &mut deltas,
                    &mut hits,
                    &mut misses,
                    &mut cycles,
                    &mut phase_evals,
                );
            }
        }
        let flips = state.rel.commit(&deltas);
        events.on(Event::Lap {
            phase: &phase.name,
            lap: laps,
            stale: stale.len(),
            flips,
            ns: lap_t0.elapsed().as_nanos() as u64,
        });
        if flips == 0 {
            break;
        }
    }

    for f in 0..n as u32 {
        if state.items[f as usize].alive
            && let Some(bytes) = state.item_out.get(&(pi, f))
            && !bytes.is_empty()
        {
            out_sink.write_bytes(bytes);
        }
    }

    if !phase_evals.is_empty() {
        let rows: Vec<(u32, u8, u64, u64)> = phase_evals
            .into_iter()
            .map(|((f, o), (c, ns))| (f, o, c, ns))
            .collect();
        events.on(Event::EvalSummary {
            phase: &phase.name,
            rows: &rows,
        });
    }

    let memos_now = state.crag.len();
    if state.drop_phase_memos {
        state.crag.clear();
        state.item_deps.clear();
        state.item_out.clear();
    }
    events.on(Event::PhaseEnd {
        phase: &phase.name,
        mode: "fixpoint",
        items: total_items,
        laps,
        edges: state.rel.edge_count(),
        memos: memos_now,
        hits,
        misses,
        cycles,
        rss_mb: rss_mb(),
        ns: t0.elapsed().as_nanos() as u64,
    });
}

fn run_item_regions(
    cx: &mut Cx<'_>,
    plan: &Plan,
    mount: &MountFn<'_>,
    f: u32,
    host: usize,
    pi: usize,
    phase: &Phase,
) {
    let mut regions = vec![(NONE, host, None)];
    let mut ran = FxHashSet::default();
    let mut i = 0;
    while let Some(&(start, scope, outer)) = regions.get(i) {
        let at = Loc::new(f, start);
        for (scope, m) in outer.map(|o| (o, true)).into_iter().chain([(scope, false)]) {
            let passes = plan.passes[scope][pi].iter().filter(|p| p.mounted == m);
            for pass in passes.filter(|p| ran.insert((start, &p.name))) {
                cx.scope = scope;
                while !cx.cut && run_pass(cx, plan, mount, at, pass, phase) && pass.repeat {}
            }
        }
        if i == 0 {
            let mounts = cx.tree(f).mounts.clone();
            regions.extend(mounts.into_iter().map(|(m, s)| (m, s as usize, Some(host))));
        }
        i += 1;
    }
}

fn run_pass(
    cx: &mut Cx<'_>,
    plan: &Plan,
    mount: &MountFn<'_>,
    at: Loc,
    pass: &Pass,
    phase: &Phase,
) -> bool {
    let (f, start, scope) = (at.tree, at.node, cx.scope);
    let t = cx.tree(f);
    if pass.any_kind.is_empty() && (t.kind_mask & pass.kind_mask) == 0 {
        return false;
    }
    if pass.any_kind.is_empty()
        && !t
            .nodes
            .iter()
            .any(|n| pass.by_kind.contains_key(&n.spec.kind))
    {
        return false;
    }
    let start = if start == NONE { t.root } else { start };
    let mut n = t.begin(start, !phase.bottom_up);
    let mut changed = false;
    if cx.local_tree.is_some() {
        let len = cx.tree(f).nodes.len();
        cx.local_tree_mut(f).born = vec![0; len / 64 + 1];
    }
    let (root, mut env) = (plan.program.root, Env::new());

    while n != NONE && !cx.cut {
        let t = cx.tree(f);
        let kind = t.nodes[n as usize].spec.kind;
        let skip = (cx.local_tree.is_some()
            && t.born
                .get(n as usize / 64)
                .is_none_or(|w| (w >> (n % 64)) & 1 == 1))
            || t.mounted(n);
        let cases = pass.by_kind.get(&kind).unwrap_or(&pass.any_kind);
        let mut next = None;
        for run in cases.chunk_by(|a, b| a.0 == b.0).filter(|_| !skip) {
            let g = &pass.groups[run[0].0];
            let loc = Loc::new(f, n);
            cx.anchor = loc;
            env.clear();
            env.push((root, Val::Node(loc).one()));
            let v = cx.cases(run.iter().map(|&(_, c)| &g[c]), &mut env);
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
            cx.mutated_tree = true;
            cx.local_tree_mut(f).replace(n, &new);
            next = Some(new[0]);
            changed = true;
            break;
        }
        cx.apply_staged();
        for (seat, text, grammar) in std::mem::take(&mut cx.mounts) {
            let name = cx.tree(seat.tree).name.clone();
            if let Some((sub, s)) = mount(scope as u32, &grammar, &name, &text) {
                cx.mutated_tree = true;
                cx.local_tree_mut(seat.tree)
                    .graft(seat.node, plan.mount_kind, &sub, s);
            }
        }
        let t = cx.tree(f);
        n = match next {
            Some(r) if phase.bottom_up => t.step(r, start, false),
            Some(r) => r,
            None => t.step(n, start, !phase.bottom_up),
        };
    }
    changed
}

fn dummy_item() -> Item {
    Item {
        tree: Tree::default(),
        set: 0,
        scope: 0,
        base_scope: 0,
        version: 0,
        alive: false,
        rewritten: false,
    }
}
