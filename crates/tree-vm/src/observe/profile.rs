use std::cell::RefCell;
use std::fmt::{self, Write as _};
use std::hash::{BuildHasher as _, Hash};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use rustc_hash::{FxBuildHasher, FxHashMap};
use thread_local::ThreadLocal;

use crate::base::id::Id;
use crate::observe::tsv::{STREAMS, Stream, Tsv};
use crate::observe::{Event, MemoOp, Observer, Outcome};
use crate::program::expr::IndexSpec;
use crate::program::host::Entry;
use crate::program::{Key, Labels};
use crate::sentinel::{Axis, Stop};
use crate::tree::value::{Val, Vals};

const MAX_DEPTH: usize = 48;
const ROOT: u32 = u32::MAX;

const METRICS: [&str; 16] = [
    "calls",
    "hits",
    "misses",
    "cycles",
    "stored",
    "never_reused",
    "bytes",
    "self_ms",
    "dist_64",
    "dist_1k",
    "dist_16k",
    "dist_more",
    "incl_ms",
    "cycle_hits",
    "scanned",
    "matched",
];
const CALLS: usize = 0;
const HITS: usize = 1;
const MISSES: usize = 2;
const CYCLES: usize = 3;
const STORED: usize = 4;
const NEVER_REUSED: usize = 5;
const BYTES: usize = 6;
const SELF: usize = 7;
const DIST: usize = 8;
const INCL: usize = 12;
const CYCLE_HITS: usize = 13;
const SCANNED: usize = 14;
const MATCHED: usize = 15;

type Row = [u64; METRICS.len()];

struct Table<K>(FxHashMap<K, Row>);

impl<K: Hash + Eq> Table<K> {
    fn at(&mut self, key: K) -> &mut Row {
        self.0.entry(key).or_insert([0; METRICS.len()])
    }

    fn add(&mut self, key: K, row: &Row) {
        for (sum, n) in self.at(key).iter_mut().zip(row) {
            *sum += n;
        }
    }
}

impl<K> Default for Table<K> {
    fn default() -> Self {
        Self(FxHashMap::default())
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Frame {
    Fn(Id<Entry>),
    Rule(usize),
    Index(Id<IndexSpec>),
    Engine(usize),
}

struct Open {
    frame: Frame,
    node: u32,
    start: Instant,
    inner: u64,
    inner_fns: u64,
}

#[derive(Default)]
struct Stack {
    open: Vec<Open>,
    nodes: Vec<(u32, Frame, u64)>,
    children: FxHashMap<(u32, Frame), u32>,
    outer: FxHashMap<(Option<Frame>, Frame), u32>,
}

struct Recording {
    depth: u32,
    firing: Option<(String, String, u32)>,
}

struct Run {
    labels: Arc<Labels>,
    phase: String,
    table: Table<(Stream, Option<Frame>, Frame)>,
    stack: Stack,
    rules: FxHashMap<usize, Box<str>>,
    kept: FxHashMap<u64, (Id<Entry>, u64, bool)>,
    lookups: FxHashMap<Id<Entry>, u64>,
    memo: [i64; 2],
    trace: Option<Recording>,
}

impl Run {
    fn fresh(tsv: &Tsv, labels: Arc<Labels>, phase: &str) -> Self {
        Self {
            labels,
            phase: phase.to_string(),
            table: Table::default(),
            stack: Stack::default(),
            rules: FxHashMap::default(),
            kept: FxHashMap::default(),
            lookups: FxHashMap::default(),
            memo: [0; 2],
            trace: (!tsv.trace.is_empty()).then_some(Recording {
                depth: 0,
                firing: None,
            }),
        }
    }

    fn caller(&self) -> Option<Frame> {
        self.stack.open.last().map(|o| o.frame)
    }

    fn def(&mut self, frame: Frame) -> &mut Row {
        self.table.at((Stream::Counters, None, frame))
    }

    fn lookup(&mut self, id: Id<Entry>) -> u64 {
        let n = self.lookups.entry(id).or_default();
        *n += 1;
        *n
    }

    fn reached(&mut self, key: &Key) -> &mut Row {
        self.def(Frame::Fn(key.0))[CALLS] += 1;
        let c = self
            .table
            .at((Stream::Calls, self.caller(), Frame::Fn(key.0)));
        c[CALLS] += 1;
        c
    }

    fn on(&mut self, tsv: &Tsv, e: Event<'_>) {
        match e {
            Event::Call { id, begin: true } => self.open(Frame::Fn(id)),
            Event::Call { id, begin: false } => {
                if let Some((outside_fns, _)) = self.close(Frame::Fn(id)) {
                    let d = self.def(Frame::Fn(id));
                    d[CALLS] += 1;
                    d[SELF] += outside_fns;
                }
            }
            Event::Memo { op, key, .. } => self.memo(op, key),
            Event::Stored {
                key,
                vals,
                within,
                size,
                ..
            } => {
                let size = bytes(key, vals, within, size);
                let d = self.def(Frame::Fn(key.0));
                d[STORED] += 1;
                d[BYTES] += size;
                let now = self.lookups.get(&key.0).copied().unwrap_or(0);
                self.kept
                    .insert(FxBuildHasher.hash_one(key), (key.0, now, false));
                for (at, n) in [1, size as i64].into_iter().enumerate() {
                    self.memo[at] += n;
                    tsv.memo[at].fetch_add(n, Ordering::Relaxed);
                }
            }
            Event::Rule { src, fired: None } => {
                let id = src.as_ptr() as usize;
                self.rules.entry(id).or_insert_with(|| src.into());
                self.open(Frame::Rule(id));
            }
            Event::Rule {
                src,
                fired: Some(fired),
            } => {
                let id = src.as_ptr() as usize;
                let own = self.close(Frame::Rule(id)).map_or(0, |(_, own)| own);
                self.rules.entry(id).or_insert_with(|| src.into());
                let d = self.def(Frame::Rule(id));
                d[CALLS] += 1;
                d[HITS] += u64::from(fired);
                d[SELF] += own;
            }
            Event::Select {
                index,
                scanned,
                matched,
            } => {
                let s = self.table.at((Stream::Selects, None, Frame::Index(index)));
                s[CALLS] += 1;
                s[SCANNED] += u64::from(scanned);
                s[MATCHED] += u64::from(matched);
            }
            _ => {}
        }
    }

    fn memo(&mut self, op: MemoOp, key: &Key) {
        match op {
            MemoOp::Busy => {
                self.reached(key)[CYCLE_HITS] += 1;
                self.def(Frame::Fn(key.0))[CYCLES] += 1;
            }
            MemoOp::Hit { .. } => {
                self.reached(key);
                let now = self.lookup(key.0);
                let read = self
                    .kept
                    .get_mut(&FxBuildHasher.hash_one(key))
                    .map(|(_, at, read)| {
                        let since = now - *at;
                        (*at, *read) = (now, true);
                        since
                    });
                let d = self.def(Frame::Fn(key.0));
                d[HITS] += 1;
                if let Some(since) = read {
                    d[DIST
                        + match since {
                            0..=64 => 0,
                            65..=1024 => 1,
                            1025..=16384 => 2,
                            _ => 3,
                        }] += 1;
                }
            }
            MemoOp::Miss => {
                self.lookup(key.0);
                self.def(Frame::Fn(key.0))[MISSES] += 1;
            }
            MemoOp::Rerun | MemoOp::Capped | MemoOp::Discarded => {}
        }
    }

    fn open(&mut self, frame: Frame) {
        let caller = self.caller();
        self.table.at((Stream::Calls, caller, frame))[CALLS] += 1;
        let s = &mut self.stack;
        *s.outer.entry((caller, frame)).or_default() += 1;
        let parent = s.open.last().map_or(ROOT, |o| o.node);
        let node = match s.open.len() >= MAX_DEPTH {
            true => parent,
            false => *s.children.entry((parent, frame)).or_insert_with(|| {
                s.nodes.push((parent, frame, 0));
                s.nodes.len() as u32 - 1
            }),
        };
        s.open.push(Open {
            frame,
            node,
            start: Instant::now(),
            inner: 0,
            inner_fns: 0,
        });
    }

    fn close(&mut self, frame: Frame) -> Option<(u64, u64)> {
        let at = self.stack.open.iter().rposition(|o| o.frame == frame)?;
        while self.stack.open.len() > at + 1 {
            let open = self.caller()?;
            self.close(open);
        }
        let open = self.stack.open.pop()?;
        let total = open.start.elapsed().as_nanos() as u64;
        let own = total.saturating_sub(open.inner);
        let caller = self.caller();
        let s = &mut self.stack;
        if let Some(parent) = s.open.last_mut() {
            parent.inner += total;
            parent.inner_fns += match frame {
                Frame::Rule(_) => open.inner_fns,
                _ => total,
            };
        }
        let outermost = s.outer.get_mut(&(caller, frame)).is_some_and(|n| {
            *n -= 1;
            *n == 0
        });
        if let Some(node) = s.nodes.get_mut(open.node as usize) {
            node.2 += own;
        }
        let c = self.table.at((Stream::Calls, caller, frame));
        c[SELF] += own;
        if outermost {
            c[INCL] += total;
        }
        Some((total.saturating_sub(open.inner_fns), own))
    }

    fn end(mut self, tsv: &Tsv, tree: &mut Tree) {
        for (_, (id, _, read)) in std::mem::take(&mut self.kept) {
            if !read {
                self.def(Frame::Fn(id))[NEVER_REUSED] += 1;
            }
        }
        let name = |frame: Frame| match frame {
            Frame::Fn(id) => clean(self.labels.function(id)),
            Frame::Rule(id) => format!("rule {}", cut(self.rules.get(&id).map_or("", |s| s), 60)),
            Frame::Index(id) => clean(self.labels.index(id)),
            Frame::Engine(id) => format!("engine {}", self.rules.get(&id).map_or("", |s| s)),
        };
        let phase = &tree.phase;
        let root = format!("[{phase}]");
        let mut paths: Vec<String> = Vec::with_capacity(self.stack.nodes.len());
        for &(parent, frame, own) in &self.stack.nodes {
            let above = paths.get(parent as usize).unwrap_or(&root);
            let path = format!("{above};{}", name(frame).replace(';', ","));
            if own > 0 {
                tree.table.at((Stream::Stacks, path.clone()))[SELF] += own;
            }
            paths.push(path);
        }
        for (&(stream, from, to), row) in &self.table.0 {
            let key = match stream {
                Stream::Calls => {
                    let from = from.map_or_else(|| root.clone(), name);
                    format!("{phase}\t{from}\t{}", name(to))
                }
                Stream::Counters => format!("{phase}\t{}", name(to)),
                _ => name(to),
            };
            tree.table.add((stream, key), row);
        }
        for (at, n) in self.memo.into_iter().enumerate() {
            tsv.memo[at].fetch_sub(n, Ordering::Relaxed);
        }
    }
}

fn bytes(key: &Key, vals: &Vals, within: &Option<(u64, Vec<Key>)>, size: usize) -> u64 {
    let val = std::mem::size_of::<Val>();
    let heap = |spilled: bool, capacity: usize| match spilled {
        true => capacity * val,
        false => 0,
    };
    let key_heap = |key: &Key| heap(key.1.spilled(), key.1.capacity());
    let held = heap(vals.spilled(), vals.capacity())
        + within.as_ref().map_or(0, |(_, read)| {
            read.capacity() * std::mem::size_of::<Key>() + read.iter().map(key_heap).sum::<usize>()
        });
    (size + 1 + key_heap(key) + held) as u64
}

struct Tree {
    phase: String,
    label: String,
    table: Table<(Stream, String)>,
}

impl Tree {
    fn new(phase: &str, label: &str) -> Self {
        Self {
            phase: clean(phase),
            label: clean(label),
            table: Table::default(),
        }
    }

    fn write(self, tsv: &Tsv, killed: Option<&Stop>) {
        let tree = &self.label;
        let mut text: [String; STREAMS.len()] = Default::default();
        for ((stream, key), row) in &self.table.0 {
            let (_, header, keys) = STREAMS[*stream as usize];
            let out = &mut text[*stream as usize];
            let _ = write!(out, "{tree}\t{key}");
            for column in header.split('\t').skip(keys) {
                let n = row[METRICS.iter().position(|m| *m == column).unwrap_or(0)];
                let _ = match column.ends_with("_ms") {
                    true => write!(out, "\t{:.3}", n as f64 / 1e6),
                    false => write!(out, "\t{n}"),
                };
            }
            out.push('\n');
        }
        if let Some(k) = killed {
            let (cause, spent, budget) = match k.axis {
                Axis::Cancel => ("cancelled".to_string(), String::new(), String::new()),
                Axis::Millis | Axis::Steps => {
                    (clean(&k.label), k.axis.show(k.spent), k.axis.show(k.limit))
                }
                _ => (clean(&k.label), String::new(), String::new()),
            };
            let phase = &self.phase;
            text[Stream::Kills as usize] = format!("{tree}\t{phase}\t{cause}\t{spent}\t{budget}\n");
        }
        let rows = [
            Stream::Counters,
            Stream::Calls,
            Stream::Stacks,
            Stream::Selects,
            Stream::Kills,
        ]
        .map(|s| (s, text[s as usize].as_str()));
        tsv.write(&rows, true);
    }
}

#[derive(Default)]
struct Thread {
    tree: Option<Tree>,
    vm: Option<(String, Option<usize>, String)>,
    runs: Vec<Run>,
    engine: Option<Run>,
}

#[derive(Default)]
pub(crate) struct Profile {
    rounds: Mutex<FxHashMap<String, usize>>,
    threads: ThreadLocal<RefCell<Thread>>,
}

impl Profile {
    fn rounds(&self) -> std::sync::MutexGuard<'_, FxHashMap<String, usize>> {
        self.rounds.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn transition(
        tsv: &Tsv,
        group: &str,
        (phase, round, tree): (&str, Option<usize>, &str),
        event: &str,
        (from, to): (&str, &str),
    ) {
        let round = round.map_or_else(String::new, |r| r.to_string());
        let row = format!(
            "{:.3}\t{}\t{}\t{round}\t{}\t{event}\t{from}\t{to}\n",
            tsv.ms(),
            clean(group),
            clean(phase),
            clean(tree)
        );
        tsv.write(&[(Stream::Transitions, &row)], false);
    }

    fn tree_end(&self, tsv: &Tsv, group: &str, t: &mut Thread, killed: Option<&Stop>) {
        let Some(tree) = t
            .tree
            .take()
            .or_else(|| killed.map(|k| Tree::new("", &k.path)))
        else {
            return;
        };
        let to = match killed {
            Some(_) => "killed",
            None => "ended",
        };
        let round = self
            .rounds()
            .get(&format!("{group}\t{}", tree.phase))
            .copied();
        Self::transition(
            tsv,
            group,
            (&tree.phase, round, &tree.label),
            "tree",
            ("walking", to),
        );
        tree.write(tsv, killed);
    }

    fn on_thread(&self, tsv: &Tsv, group: &str, t: &mut Thread, e: Event<'_>) {
        match e {
            Event::Run {
                labels,
                phase,
                begin: true,
                ..
            } => t.runs.push(Run::fresh(tsv, labels.clone(), phase)),
            Event::Run {
                phase,
                tree,
                begin: false,
                ..
            } => {
                let Some(run) = t.runs.pop() else { return };
                match &mut t.tree {
                    Some(rows) => run.end(tsv, rows),
                    None => {
                        let mut rows = Tree::new(phase, tree);
                        run.end(tsv, &mut rows);
                        rows.write(tsv, None);
                    }
                }
            }
            Event::Transition(t) => {
                match (t.machine, t.to) {
                    ("round", "walking") => {
                        self.rounds()
                            .insert(format!("{group}\t{}", t.of), t.at.unwrap_or(0));
                    }
                    ("phase", "stable" | "capped" | "killed") => {
                        self.rounds().remove(&format!("{group}\t{}", t.of));
                    }
                    _ => {}
                }
                Self::transition(tsv, group, (&t.of, t.at, ""), t.machine, (t.from, t.to));
                if t.machine == "phase" && !t.from.is_empty() && t.to != "round" {
                    tsv.flush();
                }
            }
            Event::Checkpoint {
                machine,
                of,
                at,
                dirty,
                edges,
            } => {
                let row = format!(
                    "{}\t{machine}\t{}\t{at}\t{dirty}\t{edges}\n",
                    clean(group),
                    clean(of)
                );
                tsv.write(&[(Stream::Checkpoints, &row)], false);
            }
            Event::Enter { phase, round, tree } => {
                t.tree = Some(Tree::new(phase, tree));
                t.vm = Some((clean(phase), round, clean(tree)));
                Self::transition(
                    tsv,
                    group,
                    (phase, round, tree),
                    "tree",
                    ("pending", "walking"),
                );
            }
            Event::Exit { outcome, counts } => {
                if outcome == Outcome::Done {
                    self.tree_end(tsv, group, t, None);
                }
                let Some((phase, round, tree)) = t.vm.take() else {
                    return;
                };
                let round = round.map_or_else(String::new, |r| r.to_string());
                let outcome = match outcome {
                    Outcome::Done => "done",
                    Outcome::Killed => "killed",
                };
                let row = format!(
                    "{}\t{phase}\t{round}\t{tree}\t{outcome}\t{}\t{}\t{}\t{}\t{}\n",
                    clean(group),
                    counts.steps,
                    counts.calls,
                    counts.hits,
                    counts.misses,
                    counts.memo_entries
                );
                tsv.write(&[(Stream::Vm, &row)], false);
            }
            Event::Killed(killed) => self.tree_end(tsv, group, t, Some(killed)),
            Event::Engine { what, begin } => {
                let frame = Frame::Engine(FxBuildHasher.hash_one(what) as usize);
                let phase = t.vm.as_ref().map_or("engine", |v| v.0.as_str()).to_string();
                let run = match t.runs.last_mut() {
                    Some(r) if begin || r.stack.open.iter().any(|o| o.frame == frame) => r,
                    _ => t.engine.get_or_insert_with(|| {
                        let labels = Labels {
                            functions: Box::default(),
                            indexes: Box::default(),
                        };
                        Run::fresh(tsv, Arc::new(labels), &phase)
                    }),
                };
                let Frame::Engine(id) = frame else { return };
                run.rules.entry(id).or_insert_with(|| what.into());
                match begin {
                    true => run.open(frame),
                    false => {
                        let own = run.close(frame).map_or(0, |(_, own)| own);
                        let d = run.def(frame);
                        (d[CALLS], d[SELF]) = (d[CALLS] + 1, d[SELF] + own);
                    }
                }
                if t.engine.as_ref().is_some_and(|r| r.stack.open.is_empty())
                    && let Some(run) = t.engine.take()
                {
                    match &mut t.tree {
                        Some(rows) => run.end(tsv, rows),
                        None => {
                            let mut rows = Tree::new(&phase, "engine");
                            run.end(tsv, &mut rows);
                            rows.write(tsv, None);
                        }
                    }
                }
            }
            e => {
                if let Some(run) = t.runs.last_mut() {
                    trace(tsv, run, e);
                    run.on(tsv, e);
                }
            }
        }
    }
}

impl Observer for Tsv {
    fn on(&self, group: &str, e: Event<'_>) {
        let mut t = self.profile.threads.get_or_default().borrow_mut();
        self.profile.on_thread(self, group, &mut t, e);
    }
}

fn trace(tsv: &Tsv, run: &mut Run, e: Event<'_>) {
    let Some(r) = &mut run.trace else { return };
    match e {
        Event::Firing {
            tree,
            node,
            begin: true,
        } => {
            r.depth += 1;
            if r.firing.is_none()
                && tsv
                    .trace
                    .iter()
                    .any(|s| s.selects(&run.phase, tree, node.get()))
            {
                r.firing = Some((
                    format!("{}:{tree}:{node}", run.phase),
                    String::new(),
                    r.depth,
                ));
            }
        }
        Event::Firing { begin: false, .. } => {
            r.depth -= 1;
            if r.firing.as_ref().is_none_or(|f| f.2 <= r.depth) {
                return;
            }
            let Some((firing, out, _)) = r.firing.take() else {
                return;
            };
            let mut firings = tsv.firings.lock().unwrap_or_else(|e| e.into_inner());
            let n = firings.entry(firing.clone()).or_default();
            *n += 1;
            let text = format!("TRACE ==== fire {firing} (firing {n})\n{out}TRACE ==== end\n");
            tsv.write(&[(Stream::Trace, &text)], false);
        }
        e => {
            if let Some((_, out, _)) = &mut r.firing
                && let Some(line) = line(&run.labels, e)
            {
                let _ = writeln!(out, "TRACE {line}");
            }
        }
    }
}

fn line(labels: &Labels, e: Event<'_>) -> Option<String> {
    let key = |key: &Key| {
        format!(
            "({} #{}, {})",
            labels.function(key.0),
            key.0.index(),
            Shown(&key.1)
        )
    };
    Some(match e {
        Event::Native {
            id,
            kind,
            args,
            found,
        } => {
            let args: Vec<String> = args.iter().map(|a| Shown(a).to_string()).collect();
            format!(
                "  native {} {kind:?} args {} -> {}",
                labels.function(id),
                args.join(" "),
                Shown(found)
            )
        }
        Event::Memo { op, key: k, vals } => {
            let (k, vals) = (key(k), Shown(vals));
            match op {
                MemoOp::Busy => format!("  call {k} BUSY partial {vals}"),
                MemoOp::Hit { deps, stamp } => {
                    format!("  call {k} HIT {vals} (deps {deps:#x} stamp {stamp})")
                }
                MemoOp::Miss => format!("  call {k} MISS: insert Busy([]), run body"),
                MemoOp::Rerun => format!("  finish {k} CYCLE RERUN with partial {vals}"),
                MemoOp::Capped => format!("  finish {k} CAPPED at the round cap"),
                MemoOp::Discarded => format!("  finish {k} DISCARD (state written) {vals}"),
            }
        }
        Event::Stored {
            key: k,
            vals,
            deps,
            stamp,
            within,
            capped,
            ..
        } => {
            let within = match within {
                Some((round, keys)) => format!("round {round}, {} keys", keys.len()),
                None => "none".into(),
            };
            format!(
                "  finish {} DONE vals {} deps {deps:#x} stamp {stamp} within {within} capped {capped}",
                key(k),
                Shown(vals)
            )
        }
        Event::Case {
            src,
            group,
            at,
            matched,
        } => match src {
            Some(src) => {
                let matched = if matched { "MATCH" } else { "no match" };
                format!("  case #{at} group {group} {matched} : {src}")
            }
            None => format!("  case #{at} group {group} '_' : MATCH"),
        },
        Event::Guard { at, holds } => {
            let verdict = if Val::truthy(holds) { "holds" } else { "fails" };
            format!("  guard of case #{at} -> {} ({verdict})", Shown(holds))
        }
        Event::Value { group, at, found } => {
            format!(
                "  value of case #{at} -> {} (group {group} fired)",
                Shown(found)
            )
        }
        Event::Emit(edge) => format!(
            "  EMIT edge kind {} from {}:{} to {}:{} attrs {:?}",
            edge.kind.0, edge.from_tree, edge.from_node, edge.to_tree, edge.to_node, edge.attrs
        ),
        _ => return None,
    })
}

struct Shown<'a>(&'a [Val]);

impl fmt::Display for Shown<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[")?;
        for (i, v) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            match v {
                Val::Node(l) => write!(f, "N({}:{})", l.ti, l.node)?,
                Val::Type(l) => write!(f, "T({}:{})", l.ti, l.node)?,
                Val::Sym(s) => write!(f, "S({s})")?,
                Val::Kind(k) => write!(f, "K({k})")?,
                Val::Bool(b) => write!(f, "B({b})")?,
                Val::List(id) => write!(f, "L({id})")?,
                Val::Opaque => f.write_str("Opaque")?,
            }
        }
        f.write_str("]")
    }
}

fn clean(s: &str) -> String {
    s.replace(['\t', '\n', '\r'], " ")
}

fn cut(s: &str, width: usize) -> String {
    let s = clean(s);
    match s.char_indices().nth(width - 1) {
        Some((at, _)) => format!("{}~", &s[..at]),
        None => s,
    }
}
