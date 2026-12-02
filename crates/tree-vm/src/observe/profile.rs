use std::cell::RefCell;
use std::fmt::Write as _;
use std::hash::BuildHasher as _;
use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::time::Instant;

use rustc_hash::{FxBuildHasher, FxHashMap};

use crate::observe::sink::{SINK, Sink, Stream};
use crate::observe::{Cached, Event, Observer, Outcome, Site, Vm};
use crate::program::Match;
use crate::sentinel::Kill;

use crate::base::id::Id;
use crate::program::Key;
use crate::program::host::Entry;
use crate::sentinel::Reason;
use crate::tree::value::Val;
use crate::tree::value::Vals;

pub use crate::observe::sink::flush;

const MAX_DEPTH: usize = 48;

#[derive(Default, Clone, Copy)]
struct Def {
    calls: u64,
    hits: u64,
    misses: u64,
    cycles: u64,
    stored: u64,
    never_reused: u64,
    bytes: u64,
    self_ns: u64,
    distance: [u64; 4],
}

impl Def {
    fn add(&mut self, o: &Def) {
        self.calls += o.calls;
        self.hits += o.hits;
        self.misses += o.misses;
        self.cycles += o.cycles;
        self.stored += o.stored;
        self.never_reused += o.never_reused;
        self.bytes += o.bytes;
        self.self_ns += o.self_ns;
        for (d, o) in self.distance.iter_mut().zip(o.distance) {
            *d += o;
        }
    }
}

#[derive(Default, Clone, Copy)]
struct Call {
    calls: u64,
    incl_ns: u64,
    self_ns: u64,
    cycle_hits: u64,
}

impl Call {
    fn add(&mut self, o: &Call) {
        self.calls += o.calls;
        self.incl_ns += o.incl_ns;
        self.self_ns += o.self_ns;
        self.cycle_hits += o.cycle_hits;
    }
}

#[derive(Default, Clone, Copy)]
struct Select {
    calls: u64,
    scanned: u64,
    matched: u64,
}

struct TreeRows {
    phase: String,
    label: String,
    defs: FxHashMap<String, Def>,
    calls: FxHashMap<(String, String), Call>,
    stacks: FxHashMap<String, u64>,
    selects: FxHashMap<String, Select>,
}

impl TreeRows {
    fn new(phase: &str, label: &str) -> Self {
        Self {
            phase: clean(phase),
            label: clean(label),
            defs: FxHashMap::default(),
            calls: FxHashMap::default(),
            stacks: FxHashMap::default(),
            selects: FxHashMap::default(),
        }
    }

    fn write(self, sink: &Sink, killed: Option<&Kill>) {
        let (tree, phase) = (&self.label, &self.phase);
        let mut counters = String::new();
        for (name, d) in &self.defs {
            let _ = writeln!(
                counters,
                "{tree}\t{phase}\t{name}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{:.3}\t{}\t{}\t{}\t{}",
                d.calls,
                d.hits,
                d.misses,
                d.cycles,
                d.stored,
                d.never_reused,
                d.bytes,
                ms(d.self_ns),
                d.distance[0],
                d.distance[1],
                d.distance[2],
                d.distance[3]
            );
        }
        let mut calls = String::new();
        for ((from, to), c) in &self.calls {
            let _ = writeln!(
                calls,
                "{tree}\t{phase}\t{from}\t{to}\t{}\t{:.3}\t{:.3}\t{}",
                c.calls,
                ms(c.incl_ns),
                ms(c.self_ns),
                c.cycle_hits
            );
        }
        let mut stacks = String::new();
        for (stack, ns) in &self.stacks {
            let _ = writeln!(stacks, "{tree}\t{stack}\t{:.3}", ms(*ns));
        }
        let mut selects = String::new();
        for (pattern, s) in &self.selects {
            let _ = writeln!(
                selects,
                "{tree}\t{pattern}\t{}\t{}\t{}",
                s.calls, s.scanned, s.matched
            );
        }
        let kills = killed.map_or_else(String::new, |k| {
            let (cause, spent, budget) = match k.reason {
                Reason::Cancelled => ("cancelled".to_string(), String::new(), String::new()),
                Reason::Timeout { spent, budget } => {
                    (clean(&k.label), spent.to_string(), budget.to_string())
                }
                _ => (clean(&k.label), String::new(), String::new()),
            };
            format!("{tree}\t{phase}\t{cause}\t{spent}\t{budget}\n")
        });
        sink.write(
            &[
                (Stream::Counters, &counters),
                (Stream::Calls, &calls),
                (Stream::Stacks, &stacks),
                (Stream::Selects, &selects),
                (Stream::Kills, &kills),
            ],
            true,
        );
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Frame {
    Fn(Id<Entry>),
    Rule(usize),
}

const ROOT: u32 = u32::MAX;

struct Open {
    frame: Frame,
    node: u32,
    start: Instant,
    inner: u64,
    inner_fns: u64,
}

#[derive(Default)]
struct RunCounters {
    defs: FxHashMap<Id<Entry>, Def>,
    rules: FxHashMap<usize, (Box<str>, Def)>,
    stack: Vec<Open>,
    open_calls: FxHashMap<(Option<Frame>, Frame), u32>,
    calls: FxHashMap<(Option<Frame>, Frame), Call>,
    nodes: Vec<(u32, Frame, u64)>,
    children: FxHashMap<(u32, Frame), u32>,
    kept: FxHashMap<u64, (Id<Entry>, u64, bool)>,
    lookups: FxHashMap<Id<Entry>, u64>,
    selects: FxHashMap<crate::base::id::Id<crate::program::expr::IndexSpec>, Select>,
    memo: (i64, i64),
}

impl RunCounters {
    fn lookup(&mut self, id: Id<Entry>) -> u64 {
        let n = self.lookups.entry(id).or_default();
        *n += 1;
        *n
    }

    fn caller(&self) -> Option<Frame> {
        self.stack.last().map(|o| o.frame)
    }

    fn on(&mut self, sink: &Sink, e: Event<'_>) {
        match e {
            Event::Open(id) => self.open(Frame::Fn(id)),
            Event::Close(id) => self.close_fn(id),
            Event::Busy { key, .. } => {
                self.reached(key).cycle_hits += 1;
                self.defs.entry(key.0).or_default().cycles += 1;
            }
            Event::Hit { key, .. } => {
                self.reached(key);
                let now = self.lookup(key.0);
                let d = self.defs.entry(key.0).or_default();
                d.hits += 1;
                if let Some((_, at, read)) = self.kept.get_mut(&FxBuildHasher.hash_one(key)) {
                    let bucket = match now - *at {
                        0..=64 => 0,
                        65..=1024 => 1,
                        1025..=16384 => 2,
                        _ => 3,
                    };
                    d.distance[bucket] += 1;
                    (*at, *read) = (now, true);
                }
            }
            Event::Miss { key, .. } => {
                self.lookup(key.0);
                self.defs.entry(key.0).or_default().misses += 1;
            }
            Event::Stored { key, memo, .. } => {
                let size = bytes(key, memo);
                let d = self.defs.entry(key.0).or_default();
                d.stored += 1;
                d.bytes += size;
                let now = self.lookups.get(&key.0).copied().unwrap_or(0);
                self.kept
                    .insert(FxBuildHasher.hash_one(key), (key.0, now, false));
                self.memo.0 += 1;
                self.memo.1 += size as i64;
                sink.memo_entries.fetch_add(1, Ordering::Relaxed);
                sink.memo_bytes.fetch_add(size as i64, Ordering::Relaxed);
            }
            Event::RuleOpen(rule) => {
                let id = rule as *const _ as usize;
                self.rules
                    .entry(id)
                    .or_insert_with(|| (rule.src.clone(), Def::default()));
                self.open(Frame::Rule(id));
            }
            Event::RuleClose { rule, fired } => self.close_rule(rule, fired),
            Event::Select {
                index,
                scanned,
                matched,
            } => {
                let s = self.selects.entry(index).or_default();
                s.calls += 1;
                s.scanned += u64::from(scanned);
                s.matched += u64::from(matched);
            }
            _ => {}
        }
    }

    fn reached(&mut self, key: &Key) -> &mut Call {
        self.defs.entry(key.0).or_default().calls += 1;
        let c = self
            .calls
            .entry((self.caller(), Frame::Fn(key.0)))
            .or_default();
        c.calls += 1;
        c
    }

    fn open(&mut self, frame: Frame) {
        let caller = self.caller();
        self.calls.entry((caller, frame)).or_default().calls += 1;
        *self.open_calls.entry((caller, frame)).or_default() += 1;
        let parent = self.stack.last().map_or(ROOT, |o| o.node);
        let node = match self.stack.len() >= MAX_DEPTH {
            true => parent,
            false => *self.children.entry((parent, frame)).or_insert_with(|| {
                self.nodes.push((parent, frame, 0));
                self.nodes.len() as u32 - 1
            }),
        };
        self.stack.push(Open {
            frame,
            node,
            start: Instant::now(),
            inner: 0,
            inner_fns: 0,
        });
    }

    fn close(&mut self, frame: Frame) -> Option<(u64, u64)> {
        let at = self.stack.iter().rposition(|o| o.frame == frame)?;
        while self.stack.len() > at + 1 {
            let open = self.stack.last().map(|o| o.frame)?;
            self.close(open);
        }
        let open = self.stack.pop()?;
        let total = open.start.elapsed().as_nanos() as u64;
        let own = total.saturating_sub(open.inner);
        let caller = self.caller();
        if let Some(parent) = self.stack.last_mut() {
            parent.inner += total;
            parent.inner_fns += match frame {
                Frame::Fn(_) => total,
                Frame::Rule(_) => open.inner_fns,
            };
        }
        let outermost = self.open_calls.get_mut(&(caller, frame)).is_some_and(|n| {
            *n -= 1;
            *n == 0
        });
        let c = self.calls.entry((caller, frame)).or_default();
        c.self_ns += own;
        if outermost {
            c.incl_ns += total;
        }
        if let Some(node) = self.nodes.get_mut(open.node as usize) {
            node.2 += own;
        }
        Some((total.saturating_sub(open.inner_fns), own))
    }

    fn close_fn(&mut self, id: Id<Entry>) {
        let Some((outside_fns, _)) = self.close(Frame::Fn(id)) else {
            return;
        };
        let d = self.defs.entry(id).or_default();
        d.calls += 1;
        d.self_ns += outside_fns;
    }

    fn close_rule(&mut self, rule: &Match, fired: bool) {
        let id = rule as *const _ as usize;
        let own = self.close(Frame::Rule(id)).map_or(0, |(_, own)| own);
        let (_, d) = self
            .rules
            .entry(id)
            .or_insert_with(|| (rule.src.clone(), Def::default()));
        d.calls += 1;
        d.hits += u64::from(fired);
        d.self_ns += own;
    }

    fn end(mut self, sink: &Sink, site: Site, tree: &mut TreeRows) {
        let (image, phase) = (site.image, site.phase);
        for (_, (id, _, read)) in self.kept.drain() {
            if !read {
                self.defs.entry(id).or_default().never_reused += 1;
            }
        }
        let rule_name = |src: &str| format!("rule {}", cut(src, 60));
        let rules = &self.rules;
        let name = |frame: Frame| match frame {
            Frame::Fn(id) => clean(&image.fn_name(phase, id)),
            Frame::Rule(id) => rule_name(rules.get(&id).map_or("", |(src, _)| src)),
        };
        let root = format!("[{}]", tree.phase);
        let mut paths: Vec<String> = Vec::with_capacity(self.nodes.len());
        for &(parent, frame, own) in &self.nodes {
            let above = paths.get(parent as usize).unwrap_or(&root);
            let path = format!("{above};{}", name(frame).replace(';', ","));
            if own > 0 {
                *tree.stacks.entry(path.clone()).or_default() += own;
            }
            paths.push(path);
        }
        for ((from, to), c) in &self.calls {
            let from = from.map_or_else(|| root.clone(), name);
            tree.calls.entry((from, name(*to))).or_default().add(c);
        }
        for (id, d) in &self.defs {
            tree.defs.entry(name(Frame::Fn(*id))).or_default().add(d);
        }
        for (src, d) in self.rules.values() {
            tree.defs.entry(rule_name(src)).or_default().add(d);
        }
        for (index, s) in &self.selects {
            let t = tree
                .selects
                .entry(clean(phase.index_label(*index)))
                .or_default();
            t.calls += s.calls;
            t.scanned += s.scanned;
            t.matched += s.matched;
        }
        sink.memo_entries.fetch_sub(self.memo.0, Ordering::Relaxed);
        sink.memo_bytes.fetch_sub(self.memo.1, Ordering::Relaxed);
    }
}

fn bytes(key: &Key, memo: Cached<'_>) -> u64 {
    let val = std::mem::size_of::<Val>();
    let spilled = |vals: &Vals| match vals.spilled() {
        true => vals.capacity() * val,
        false => 0,
    };
    let key_heap = |key: &Key| match key.1.spilled() {
        true => key.1.capacity() * val,
        false => 0,
    };
    let held = spilled(memo.vals)
        + memo.within.as_ref().map_or(0, |(_, read)| {
            read.capacity() * std::mem::size_of::<Key>() + read.iter().map(key_heap).sum::<usize>()
        });
    (memo.size + 1 + key_heap(key) + held) as u64
}

#[derive(Default)]
struct Thread {
    tree: Option<TreeRows>,
    vm: Option<(String, Option<usize>, String)>,
    runs: Vec<RunCounters>,
}

thread_local! {
    static THREAD: RefCell<Thread> = RefCell::default();
}

pub(crate) struct Profile {
    sink: Option<&'static Sink>,
    group: String,
    rounds: Mutex<FxHashMap<String, usize>>,
}

impl Profile {
    pub(crate) fn new(group: &str) -> Self {
        Self {
            sink: SINK.as_ref(),
            group: clean(group),
            rounds: Mutex::default(),
        }
    }

    fn rounds(&self) -> std::sync::MutexGuard<'_, FxHashMap<String, usize>> {
        self.rounds.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn transition(
        &self,
        sink: &Sink,
        (phase, round, tree): (&str, Option<usize>, &str),
        event: &str,
        (from, to): (&str, &str),
    ) {
        let round = round.map_or_else(String::new, |r| r.to_string());
        let row = format!(
            "{:.3}\t{}\t{}\t{round}\t{}\t{event}\t{from}\t{to}\n",
            sink.ms(),
            self.group,
            clean(phase),
            clean(tree)
        );
        sink.write(&[(Stream::Transitions, &row)], false);
    }

    fn tree_end(&self, sink: &Sink, t: &mut Thread, killed: Option<&Kill>) {
        let tree = t.tree.take();
        let Some(tree) = tree.or_else(|| killed.map(|k| TreeRows::new("", &k.path))) else {
            return;
        };
        let to = match killed {
            Some(_) => "killed",
            None => "ended",
        };
        let round = self.rounds().get(&tree.phase).copied();
        self.transition(
            sink,
            (&tree.phase, round, &tree.label),
            "tree",
            ("walking", to),
        );
        tree.write(sink, killed);
    }

    fn on_thread(&self, sink: &Sink, t: &mut Thread, e: Event<'_>) {
        match e {
            Event::RunStart => t.runs.push(RunCounters::default()),
            Event::RunEnd { site, label } => {
                let Some(run) = t.runs.pop() else { return };
                match &mut t.tree {
                    Some(tree) => run.end(sink, site, tree),
                    None => {
                        let mut tree = TreeRows::new(&site.phase.name, label);
                        run.end(sink, site, &mut tree);
                        tree.write(sink, None);
                    }
                }
            }
            Event::Transition(t) => {
                match (t.machine, t.to) {
                    ("round", "walking") => {
                        self.rounds().insert(t.of.to_string(), t.at.unwrap_or(0));
                    }
                    ("phase", "stable" | "capped" | "killed") => {
                        self.rounds().remove(t.of.as_str());
                    }
                    _ => {}
                }
                self.transition(sink, (&t.of, t.at, ""), t.machine, (t.from, t.to));
                if t.machine == "phase" && !t.from.is_empty() && t.to != "round" {
                    sink.write(&[], true);
                }
            }
            Event::Checkpoint(c) => {
                let row = format!(
                    "{}\t{}\t{}\t{}\t{}\t{}\n",
                    self.group,
                    c.machine,
                    clean(c.of),
                    c.at,
                    c.dirty.len(),
                    c.edges.len()
                );
                sink.write(&[(Stream::Checkpoints, &row)], false);
            }
            Event::Vm(Vm::Enter { phase, round, tree }) => {
                t.tree = Some(TreeRows::new(phase, tree));
                t.vm = Some((clean(phase), round, clean(tree)));
                self.transition(sink, (phase, round, tree), "tree", ("pending", "walking"));
            }
            Event::Vm(Vm::Exit {
                outcome,
                steps,
                calls,
                hits,
                misses,
                memo_entries,
            }) => {
                if outcome == Outcome::Done {
                    self.tree_end(sink, t, None);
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
                    "{}\t{phase}\t{round}\t{tree}\t{outcome}\t{steps}\t{calls}\t{hits}\t{misses}\t{memo_entries}\n",
                    self.group
                );
                sink.write(&[(Stream::Vm, &row)], false);
            }
            Event::Killed(killed) => self.tree_end(sink, t, Some(killed)),
            e => {
                if let Some(run) = t.runs.last_mut() {
                    run.on(sink, e);
                }
            }
        }
    }
}

impl Observer for Profile {
    fn on(&self, e: Event<'_>) {
        if let Some(sink) = self.sink {
            THREAD.with_borrow_mut(|t| self.on_thread(sink, t, e));
        }
    }
}

impl Drop for Profile {
    fn drop(&mut self) {
        if let Some(sink) = self.sink {
            sink.write(&[], true);
        }
    }
}

fn ms(ns: u64) -> f64 {
    ns as f64 / 1e6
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
