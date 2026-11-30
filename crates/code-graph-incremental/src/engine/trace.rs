//! A step-by-step record of the rule VM for the firings `CGI_TRACE` selects.
//! `CGI_TRACE` lists firings as `<phase>:<file label>:<node>`, comma
//! separated, with `*` for any phase, file or node. Each selected firing's
//! tasks, calls, memo outcomes, native calls, cases and edges are appended,
//! one firing at a time, to `CGI_TRACE_OUT` (default `cgi-trace.txt`), which
//! the first firing of the process truncates.

use std::fmt::{self, Write as _};
use std::io::Write as _;
use std::sync::{LazyLock, Mutex};

use rustc_hash::FxHashMap;

use super::expr::Expr;
use super::run::fn_name;
use super::vm::{Callee, Frame, Step, Task, Trying, Vm};
use super::{Engine, FnId, Key, Kind, Loc, Memo, Phase, Run, Store, Val, Vals};
use crate::tree::Edge;

struct Selector {
    phase: Option<String>,
    file: Option<String>,
    node: Option<u32>,
}

impl Selector {
    fn parse(text: &str) -> Self {
        let parsed = text.split_once(':').and_then(|(phase, rest)| {
            let (file, node) = rest.rsplit_once(':')?;
            let any = |part: &str| (part != "*").then(|| part.to_string());
            let node = match node {
                "*" => None,
                n => Some(n.parse().ok()?),
            };
            Some(Self {
                phase: any(phase),
                file: any(file),
                node,
            })
        });
        parsed.unwrap_or_else(|| panic!("CGI_TRACE: {text:?} is not <phase>:<file label>:<node>"))
    }

    fn selects(&self, phase: &str, file: &str, node: u32) -> bool {
        self.phase.as_deref().is_none_or(|p| p == phase)
            && self.file.as_deref().is_none_or(|f| f == file)
            && self.node.is_none_or(|n| n == node)
    }
}

static SELECTORS: LazyLock<Vec<Selector>> = LazyLock::new(|| {
    std::env::var("CGI_TRACE")
        .map(|v| v.split(',').map(|s| Selector::parse(s.trim())).collect())
        .unwrap_or_default()
});

/// The output file, opened on the first firing, and each firing's count so far.
#[derive(Default)]
struct Sink {
    file: Option<std::fs::File>,
    firings: FxHashMap<String, u32>,
}

static SINK: LazyLock<Mutex<Sink>> = LazyLock::new(Mutex::default);

/// One firing's record, buffered until the firing ends.
pub(super) struct Trace<'t> {
    engine: &'t Engine,
    phase: &'t Phase,
    firing: String,
    out: String,
}

/// Starts recording the firing at `node` when `CGI_TRACE` selects it and
/// no outer firing is being recorded; whether it started.
pub(super) fn begin<S: Store>(run: &mut Run<'_, S>, node: Loc) -> bool {
    if SELECTORS.is_empty() || run.trace.is_some() {
        return false;
    }
    let label = &run.input.trees.get(node.fi).label;
    let phase = &run.phase.name;
    if !SELECTORS.iter().any(|s| s.selects(phase, label, node.node)) {
        return false;
    }
    run.trace = Some(Box::new(Trace {
        engine: run.engine,
        phase: run.phase,
        firing: format!("{phase}:{label}:{}", node.node),
        out: String::new(),
    }));
    true
}

/// Appends the firing's record to the output file.
pub(super) fn end<S: Store>(run: &mut Run<'_, S>) {
    let Some(t) = run.trace.take() else {
        return;
    };
    let mut sink = SINK.lock().unwrap_or_else(|e| e.into_inner());
    let n = sink.firings.entry(t.firing.clone()).or_default();
    *n += 1;
    let text = format!(
        "TRACE ==== fire {} (firing {n})\n{}TRACE ==== end\n",
        t.firing, t.out
    );
    let file = sink.file.get_or_insert_with(|| {
        let path = std::env::var_os("CGI_TRACE_OUT").unwrap_or_else(|| "cgi-trace.txt".into());
        std::fs::File::create(&path)
            .unwrap_or_else(|e| panic!("CGI_TRACE_OUT {}: {e}", path.display()))
    });
    file.write_all(text.as_bytes())
        .unwrap_or_else(|e| panic!("CGI_TRACE_OUT: {e}"));
}

impl Trace<'_> {
    fn line(&mut self, args: fmt::Arguments) {
        let _ = writeln!(self.out, "TRACE {args}");
    }

    fn name(&self, id: FnId) -> String {
        fn_name(self.engine, self.phase, id)
    }

    fn def(&self, def: u16) -> String {
        self.name(FnId(u16::MAX - def))
    }

    fn callee(&self, callee: Callee) -> String {
        match callee {
            Callee::Def(d) => format!("def {}", self.def(d)),
            Callee::Native(id) => self.name(id),
        }
    }

    fn key(&self, key: &Key) -> String {
        format!("({} #{}, {})", self.name(key.0), key.0.0, Shown(&key.1))
    }

    fn expr(&self, e: &Expr) -> String {
        match e {
            Expr::Var(s) => format!("Var({s})"),
            Expr::Lit(v) => format!("Lit{}", Shown(&[*v])),
            Expr::Empty => "Empty".into(),
            Expr::Data(d) => format!("Data({d})"),
            Expr::Union(p) => format!("Union/{}", p.len()),
            Expr::Def(d, p) | Expr::Super(d, p) => format!("Def {}/{}", self.def(*d), p.len()),
            Expr::Call(id, p) => format!("Call {}/{}", self.name(*id), p.len()),
            Expr::Or(..) => "Or".into(),
            Expr::First(..) => "First".into(),
            Expr::Every(..) => "Every".into(),
            Expr::Edges(k, _) => format!("Edges({})", k.0),
        }
    }

    /// The task the VM popped at step `steps`, and its stacks before it runs.
    pub(super) fn step<S: Store>(&mut self, steps: u32, task: &Task, vm: &Vm<S>) {
        let popped = match task {
            Task::Eval(e, env) => format!("Eval({}, E{env})", self.expr(e)),
            Task::Union(n) => format!("Union({n})"),
            Task::Call(c, n) => format!("Call({}, {n})", self.callee(*c)),
            Task::Or(e, env) => format!("Or({}, E{env})", self.expr(e)),
            Task::LoopStart { every, .. } => format!("LoopStart(every={every})"),
            Task::PopEnv => "PopEnv".into(),
            Task::Resume => "Resume".into(),
        };
        let top = match vm.frames.last() {
            None => "-".into(),
            Some(Frame::Loop { at, .. }) => format!("Loop(at {at})"),
            Some(Frame::Each {
                callee, next, list, ..
            }) => format!("Each({} {next}/{})", self.callee(*callee), list.len()),
            Some(Frame::Finish(p)) => format!("Finish({})", self.callee(p.callee)),
            Some(Frame::Cases(t)) => {
                let step = match t.step {
                    Step::Next => "Next",
                    Step::Guard => "Guard",
                    Step::Value => "Value",
                };
                format!("Cases(at {}, {step})", t.at)
            }
        };
        let values: Vec<String> = vm.values.iter().map(|v| Shown(v).to_string()).collect();
        self.line(format_args!(
            "step {steps} | pop {popped} | tasks {} | frames {} top {top} | envs {} | values {}",
            vm.tasks.len(),
            vm.frames.len(),
            vm.envs.len(),
            values.join(" ")
        ));
    }

    pub(super) fn native(&mut self, id: FnId, kind: Kind, args: &[Vals], found: &Vals) {
        let args: Vec<String> = args.iter().map(|a| Shown(a).to_string()).collect();
        let name = self.name(id);
        self.line(format_args!(
            "  native {name} {kind:?} args {} -> {}",
            args.join(" "),
            Shown(found)
        ));
    }

    pub(super) fn busy(&mut self, key: &Key, partial: &Vals) {
        let key = self.key(key);
        self.line(format_args!("  call {key} BUSY partial {}", Shown(partial)));
    }

    pub(super) fn hit(&mut self, key: &Key, vals: &Vals, deps: u64, stamp: u64) {
        let key = self.key(key);
        self.line(format_args!(
            "  call {key} HIT {} (deps {deps:#x} stamp {stamp})",
            Shown(vals)
        ));
    }

    pub(super) fn miss(&mut self, key: &Key) {
        let key = self.key(key);
        self.line(format_args!("  call {key} MISS: insert Busy([]), run body"));
    }

    pub(super) fn rerun(&mut self, key: &Key, found: &Vals) {
        let key = self.key(key);
        self.line(format_args!(
            "  finish {key} CYCLE RERUN with partial {}",
            Shown(found)
        ));
    }

    pub(super) fn discard(&mut self, key: &Key, found: &Vals) {
        let key = self.key(key);
        self.line(format_args!(
            "  finish {key} DISCARD (state written) {}",
            Shown(found)
        ));
    }

    pub(super) fn done(&mut self, key: &Key, memo: &Memo) {
        let Memo::Done {
            vals,
            deps,
            stamp,
            within,
        } = memo
        else {
            return;
        };
        let key = self.key(key);
        let within = match within {
            Some((round, keys)) => format!("round {round}, {} keys", keys.len()),
            None => "none".into(),
        };
        self.line(format_args!(
            "  finish {key} DONE vals {} deps {deps:#x} stamp {stamp} within {within}",
            Shown(vals)
        ));
    }

    /// Whether the case at `t.at` matched its node.
    pub(super) fn case<S: Store>(&mut self, t: &Trying<S>, matched: bool) {
        let at = t.list[t.at];
        let group = t.cases.group(at);
        match &t.cases.items[usize::from(at)].0 {
            Some(m) => {
                let matched = if matched { "MATCH" } else { "no match" };
                self.line(format_args!(
                    "  case #{} group {group} {matched} : {}",
                    t.at, m.src
                ));
            }
            None => self.line(format_args!("  case #{} group {group} '_' : MATCH", t.at)),
        }
    }

    pub(super) fn guard(&mut self, at: usize, holds: &Vals) {
        let verdict = if super::truthy(holds) {
            "holds"
        } else {
            "fails"
        };
        self.line(format_args!(
            "  guard of case #{at} -> {} ({verdict})",
            Shown(holds)
        ));
    }

    pub(super) fn value<S: Store>(&mut self, t: &Trying<S>, found: &Vals) {
        let group = t.cases.group(t.list[t.at]);
        self.line(format_args!(
            "  value of case #{} -> {} (group {group} fired)",
            t.at,
            Shown(found)
        ));
    }

    pub(super) fn emit(&mut self, edge: &Edge) {
        self.line(format_args!(
            "  EMIT edge kind {} from {}:{} to {}:{} attrs {:?}",
            edge.kind.0, edge.from_tree, edge.from_node, edge.to_tree, edge.to_node, edge.attrs
        ));
    }
}

/// A value set as `[N(file:node),S(sym),...]`.
struct Shown<'a>(&'a [Val]);

impl fmt::Display for Shown<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[")?;
        for (i, v) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(",")?;
            }
            match v {
                Val::Node(l) => write!(f, "N({}:{})", l.fi, l.node)?,
                Val::Type(l) => write!(f, "T({}:{})", l.fi, l.node)?,
                Val::Sym(s) => write!(f, "S({s})")?,
                Val::Kind(k) => write!(f, "K({k})")?,
                Val::Bool(b) => write!(f, "B({b})")?,
                Val::Opaque => f.write_str("Opaque")?,
            }
        }
        f.write_str("]")
    }
}
