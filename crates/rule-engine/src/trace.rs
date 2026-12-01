//! A record of the rule evaluator for the firings `CGI_TRACE` selects.
//! `CGI_TRACE` lists firings as `<phase>:<tree label>:<node>`, comma
//! separated, with `*` for any phase, label or node. Each selected firing's
//! calls, memo outcomes, native calls, cases and edges are appended,
//! one firing at a time, to `CGI_TRACE_OUT` (default `cgi-trace.txt`), which
//! the first firing of the process truncates.

use std::cell::RefCell;
use std::fmt::{self, Write as _};
use std::io::Write as _;
use std::sync::{LazyLock, Mutex};

use rustc_hash::FxHashMap;

use super::observe::{Event, Observer, Site};
use super::run::fn_name;
use super::{Entry, Id, Key, Memo, Val};

struct Selector {
    phase: Option<String>,
    label: Option<String>,
    node: Option<u32>,
}

impl Selector {
    fn parse(text: &str) -> Self {
        let parsed = text.split_once(':').and_then(|(phase, rest)| {
            let (label, node) = rest.rsplit_once(':')?;
            let any = |part: &str| (part != "*").then(|| part.to_string());
            let node = match node {
                "*" => None,
                n => Some(n.parse().ok()?),
            };
            Some(Self {
                phase: any(phase),
                label: any(label),
                node,
            })
        });
        parsed.unwrap_or_else(|| panic!("CGI_TRACE: {text:?} is not <phase>:<tree label>:<node>"))
    }

    fn selects(&self, phase: &str, label: &str, node: crate::Id<crate::tree::Node>) -> bool {
        self.phase.as_deref().is_none_or(|p| p == phase)
            && self.label.as_deref().is_none_or(|l| l == label)
            && self.node.is_none_or(|n| n == node.get())
    }
}

/// The output file, opened on the first firing, and each firing's count so far.
#[derive(Default)]
struct Sink {
    file: Option<std::fs::File>,
    firings: FxHashMap<String, u32>,
}

static SINK: LazyLock<Mutex<Sink>> = LazyLock::new(Mutex::default);

/// One run's state: its firing depth, and the firing being recorded, its
/// record so far, and its depth.
#[derive(Default)]
struct Recording {
    depth: u32,
    firing: Option<(String, String, u32)>,
}

impl Recording {
    fn line(&mut self, args: fmt::Arguments) {
        if let Some((_, out, _)) = &mut self.firing {
            let _ = writeln!(out, "TRACE {args}");
        }
    }

    fn end(&mut self) {
        self.depth -= 1;
        if self.firing.as_ref().is_none_or(|f| f.2 <= self.depth) {
            return;
        }
        let Some((firing, out, _)) = self.firing.take() else {
            return;
        };
        let mut sink = SINK.lock().unwrap_or_else(|e| e.into_inner());
        let n = sink.firings.entry(firing.clone()).or_default();
        *n += 1;
        let text = format!("TRACE ==== fire {firing} (firing {n})\n{out}TRACE ==== end\n");
        let file = sink.file.get_or_insert_with(|| {
            let path = std::env::var_os("CGI_TRACE_OUT").unwrap_or_else(|| "cgi-trace.txt".into());
            std::fs::File::create(&path)
                .unwrap_or_else(|e| panic!("CGI_TRACE_OUT {}: {e}", path.display()))
        });
        file.write_all(text.as_bytes())
            .unwrap_or_else(|e| panic!("CGI_TRACE_OUT: {e}"));
    }
}

thread_local! {
    /// The open runs of this thread, innermost last.
    static RUNS: RefCell<Vec<Recording>> = const { RefCell::new(Vec::new()) };
}

/// Records the firings `CGI_TRACE` selects, one at a time; a firing nested
/// in a recorded one is part of its record.
pub(crate) struct Trace {
    selectors: Vec<Selector>,
}

impl Trace {
    pub(crate) fn from_env() -> Self {
        let selectors = std::env::var("CGI_TRACE")
            .map(|v| v.split(',').map(|s| Selector::parse(s.trim())).collect())
            .unwrap_or_default();
        Self { selectors }
    }
}

fn name(site: Site, id: Id<Entry>) -> String {
    fn_name(site.engine, site.phase, id)
}

fn key(site: Site, key: &Key) -> String {
    format!(
        "({} #{}, {})",
        name(site, key.0),
        key.0.index(),
        Shown(&key.1)
    )
}

impl Observer for Trace {
    fn on(&self, e: Event<'_>) {
        if self.selectors.is_empty() {
            return;
        }
        RUNS.with_borrow_mut(|runs| {
            if let Event::RunStart = e {
                runs.push(Recording::default());
                return;
            }
            if let Event::RunEnd { .. } = e {
                runs.pop();
                return;
            }
            let Some(r) = runs.last_mut() else {
                return;
            };
            if let Event::FiringStart { site, label, node } = e {
                r.depth += 1;
                let phase = &site.phase.name;
                if r.firing.is_none()
                    && self.selectors.iter().any(|s| s.selects(phase, label, node))
                {
                    r.firing = Some((format!("{phase}:{label}:{node}"), String::new(), r.depth));
                }
                return;
            }
            if let Event::FiringEnd = e {
                r.end();
                return;
            }
            if r.firing.is_some() {
                record(r, e);
            }
        });
    }
}

fn record(r: &mut Recording, e: Event<'_>) {
    match e {
        Event::Native {
            site,
            id,
            kind,
            args,
            found,
        } => {
            let args: Vec<String> = args.iter().map(|a| Shown(a).to_string()).collect();
            r.line(format_args!(
                "  native {} {kind:?} args {} -> {}",
                name(site, id),
                args.join(" "),
                Shown(found)
            ));
        }
        Event::Busy {
            site,
            key: k,
            partial,
        } => r.line(format_args!(
            "  call {} BUSY partial {}",
            key(site, k),
            Shown(partial)
        )),
        Event::Hit {
            site,
            key: k,
            vals,
            deps,
            stamp,
        } => r.line(format_args!(
            "  call {} HIT {} (deps {deps:#x} stamp {stamp})",
            key(site, k),
            Shown(vals)
        )),
        Event::Miss { site, key: k } => r.line(format_args!(
            "  call {} MISS: insert Busy([]), run body",
            key(site, k)
        )),
        Event::Rerun {
            site,
            key: k,
            found,
        } => r.line(format_args!(
            "  finish {} CYCLE RERUN with partial {}",
            key(site, k),
            Shown(found)
        )),
        Event::Capped { site, key: k } => r.line(format_args!(
            "  finish {} CAPPED at the round cap",
            key(site, k)
        )),
        Event::Discarded {
            site,
            key: k,
            found,
        } => r.line(format_args!(
            "  finish {} DISCARD (state written) {}",
            key(site, k),
            Shown(found)
        )),
        Event::Stored {
            site,
            key: k,
            memo:
                Memo::Done {
                    vals,
                    deps,
                    stamp,
                    within,
                    capped,
                    ..
                },
        } => {
            let within = match within {
                Some((round, keys)) => format!("round {round}, {} keys", keys.len()),
                None => "none".into(),
            };
            r.line(format_args!(
                "  finish {} DONE vals {} deps {deps:#x} stamp {stamp} within {within} capped {capped}",
                key(site, k),
                Shown(vals)
            ));
        }
        Event::Case {
            cases,
            list,
            at,
            matched,
        } => {
            let group = cases.group(list[at]);
            match &cases.items[usize::from(list[at])].0 {
                Some(m) => {
                    let matched = if matched { "MATCH" } else { "no match" };
                    r.line(format_args!(
                        "  case #{at} group {group} {matched} : {}",
                        m.src
                    ));
                }
                None => r.line(format_args!("  case #{at} group {group} '_' : MATCH")),
            }
        }
        Event::Guard { at, holds } => {
            let verdict = if super::truthy(holds) {
                "holds"
            } else {
                "fails"
            };
            r.line(format_args!(
                "  guard of case #{at} -> {} ({verdict})",
                Shown(holds)
            ));
        }
        Event::Value {
            cases,
            list,
            at,
            found,
        } => {
            let group = cases.group(list[at]);
            r.line(format_args!(
                "  value of case #{at} -> {} (group {group} fired)",
                Shown(found)
            ));
        }
        Event::Emit(edge) => r.line(format_args!(
            "  EMIT edge kind {} from {}:{} to {}:{} attrs {:?}",
            edge.kind.0, edge.from_tree, edge.from_node, edge.to_tree, edge.to_node, edge.attrs
        )),
        _ => {}
    }
}

/// A value set as `[N(tree:node),S(sym),...]`.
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
