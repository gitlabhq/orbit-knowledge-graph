use std::io;
use std::sync::Arc;
use std::thread;

use rustc_hash::FxHashMap;
use tree_vm_next::base::symbols::{EMPTY, LABELLED, MOUNT_ROOT, NAMED, ROOT, Sym, TRUE};
use tree_vm_next::base::val::{Loc, Val};
use tree_vm_next::ir::{
    Call, Case, Elem, Expr, Head, Item, Pass, Phase, PlanIr, Quant, Scope, Text,
};
use tree_vm_next::modules::bind;
use tree_vm_next::modules::core::Core;
use tree_vm_next::session::{Fingerprint, Session};
use tree_vm_next::sink::{Event, Signals};
use tree_vm_next::sst::MemoryBudget;
use tree_vm_next::tree::{NAMED_FLAG, Node, Tree};
use tree_vm_next::vm::run::{run_phases, run_pipeline};

fn collect_output_text(session: &Session) -> String {
    let mut bytes = Vec::new();
    session
        .for_each_output(|_, _, chunk| {
            bytes.extend_from_slice(chunk);
            Ok(())
        })
        .unwrap();
    String::from_utf8(bytes).unwrap()
}

#[test]
fn symbols_inline_sso_and_lazy_strings_sst_roundtrip() {
    assert_eq!(std::mem::size_of::<Node>(), 20);
    assert_eq!(std::mem::size_of::<Sym>(), 16);
    assert_eq!(std::mem::size_of::<Val>(), 24);

    assert_eq!(Sym::from_str(""), EMPTY);
    assert_eq!(Sym::from_str("named"), NAMED);
    assert_eq!(Sym::from_str("labelled"), LABELLED);
    assert_eq!(Sym::from_str("true"), TRUE);
    assert_eq!(Sym::from_str("root"), ROOT);
    assert_eq!(Sym::from_str("mount_root"), MOUNT_ROOT);

    for len in 0..=15 {
        let s: String = (0..len).map(|i| (b'a' + (i as u8 % 26)) as char).collect();
        let sym = Sym::from_str(&s);
        assert!(sym.is_inline());
        assert_eq!(sym.decode_inline().unwrap(), s.as_str());
        assert_eq!(Sym::from_be_bytes(sym.to_be_bytes()), sym);
    }
    let utf8_inline = "héllo_世界";
    assert!(utf8_inline.len() <= 15);
    let utf8_sym = Sym::from_str(utf8_inline);
    assert!(utf8_sym.is_inline());
    assert_eq!(utf8_sym.decode_inline().unwrap(), utf8_inline);

    let dir = tempfile::tempdir().unwrap();
    let prog_hash = 0x55AA_1234_5678_9ABCu64;
    let session = Arc::new(
        Session::open_or_create(
            dir.path(),
            Arc::default(),
            &[],
            prog_hash,
            &[],
            MemoryBudget::default(),
        )
        .unwrap(),
    );

    let handles: Vec<_> = (0..8)
        .map(|tid| {
            let sess = session.clone();
            thread::spawn(move || {
                let mut ids = Vec::new();
                for i in 0..200 {
                    let s = format!("long_shared_symbol_{i:04}_group_{}", i % 37);
                    assert!(s.len() >= 16);
                    let id = sess.intern(&s);
                    assert!(!id.is_inline());
                    assert!(id.decode_inline().is_none());
                    assert_eq!(sess.resolve(id), s.as_str());
                    ids.push((s, id));
                    let uniq = format!("thread_{tid}_unique_long_item_{i:04}");
                    let uid = sess.intern(&uniq);
                    assert_eq!(sess.resolve(uid), uniq.as_str());
                }
                ids
            })
        })
        .collect();

    let all: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    for pair in all.windows(2) {
        assert_eq!(pair[0], pair[1]);
    }

    let mut session = Arc::try_unwrap(session).ok().expect("unique session");
    session.save(prog_hash).unwrap();
    drop(session);

    let reopened = Session::open_or_create(
        dir.path(),
        Arc::default(),
        &[],
        prog_hash,
        &[],
        MemoryBudget::default(),
    )
    .unwrap();
    assert_eq!(reopened.cached_string_count(), 0);
    assert_eq!(
        reopened.resolve(Sym::from_str("short_inline")),
        "short_inline"
    );
    assert_eq!(reopened.cached_string_count(), 0);

    for (text, sym) in &all[0] {
        assert_eq!(reopened.resolve(*sym), text.as_str());
    }
    assert_eq!(reopened.cached_string_count(), all[0].len());
}

#[test]
fn signals_noop_and_channel_roundtrip() {
    let noop = Signals::noop();
    assert!(noop.is_noop());
    noop.send(Event::Halted {
        completed_phase: 0,
        aborted: false,
    });

    let (signals, rx) = Signals::channel();
    assert!(!signals.is_noop());
    signals.send(Event::TableFlushed {
        table: "edges".to_owned(),
    });
    signals.send(Event::Halted {
        completed_phase: 2,
        aborted: false,
    });
    drop(signals);

    let events: Vec<_> = rx.iter().collect();
    assert_eq!(events.len(), 2);
    assert!(matches!(&events[0], Event::TableFlushed { table } if table == "edges"));
    assert!(matches!(
        &events[1],
        Event::Halted {
            completed_phase: 2,
            aborted: false
        }
    ));
}

fn build_pure_ir_plan() -> (tree_vm_next::vm::BoundPlan, Sym) {
    let set_files = Sym::from_str("files");
    let root_var = Sym::from_str("ROOT");
    let kind_file = Sym::from_str("file");
    let kind_item = Sym::from_str("item");
    let kind_tagged = Sym::from_str("tagged");
    let emit_sym = Sym::from_str("emit");
    let edge_sym = Sym::from_str("edge");
    let edge_kind_sym = Sym::from_str("refs");
    let tag_ok = Sym::from_str("ok");

    let matcher_idx = 0u32;
    let matchers: Vec<tree_vm_next::ir::TextMatcher> =
        vec![Arc::new(|text: &str| text.starts_with("keep_"))];

    let case_p0 = Case {
        term: Elem::Node(
            vec![Head::Kind(kind_item)],
            vec![Item {
                neg: false,
                field: None,
                elem: Elem::Text(Text::Pred(matcher_idx)),
                quant: Quant::One,
            }],
        ),
        depth: 0,
        body: Expr::Term(Arc::new(Elem::Node(
            vec![Head::Kind(kind_tagged)],
            vec![
                Item {
                    neg: false,
                    field: None,
                    elem: Elem::Tag(tag_ok, None),
                    quant: Quant::One,
                },
                Item {
                    neg: false,
                    field: None,
                    elem: Elem::Text(Text::Hole(Expr::Var(root_var))),
                    quant: Quant::One,
                },
            ],
        ))),
    };

    let mut by_kind_p0 = FxHashMap::default();
    by_kind_p0.insert(kind_item, vec![(0, 0)]);
    let pass_p0 = Pass {
        name: "mark_items".to_owned(),
        repeat: false,
        mounted: false,
        groups: vec![Arc::new(vec![case_p0])],
        by_kind: by_kind_p0,
        any_kind: Vec::new(),
        kind_mask: tree_vm_next::base::val::kind_bit(kind_item),
    };

    let case_p1_edge = Case {
        term: Elem::Node(
            vec![Head::Kind(kind_tagged)],
            vec![Item {
                neg: false,
                field: None,
                elem: Elem::Tag(tag_ok, None),
                quant: Quant::One,
            }],
        ),
        depth: 0,
        body: Expr::Call(Arc::new(Call {
            f: edge_sym,
            args: vec![
                Expr::Lit(Val::Str(edge_kind_sym).one()),
                Expr::Var(root_var),
                Expr::Var(root_var),
            ],
            ..Default::default()
        })),
    };
    let case_p1_emit = Case {
        term: Elem::Node(
            vec![Head::Kind(kind_tagged)],
            vec![Item {
                neg: false,
                field: None,
                elem: Elem::Tag(tag_ok, None),
                quant: Quant::One,
            }],
        ),
        depth: 0,
        body: Expr::Call(Arc::new(Call {
            f: emit_sym,
            args: vec![Expr::Var(root_var)],
            ..Default::default()
        })),
    };

    let mut by_kind_p1 = FxHashMap::default();
    by_kind_p1.insert(kind_tagged, vec![(0, 0), (1, 0)]);
    let pass_p1 = Pass {
        name: "emit_items".to_owned(),
        repeat: false,
        mounted: false,
        groups: vec![Arc::new(vec![case_p1_edge]), Arc::new(vec![case_p1_emit])],
        by_kind: by_kind_p1,
        any_kind: Vec::new(),
        kind_mask: tree_vm_next::base::val::kind_bit(kind_tagged),
    };

    let scope = Scope {
        names: FxHashMap::default(),
        data: FxHashMap::default(),
        sees: vec![0],
    };

    let plan_ir = PlanIr {
        long_strings: Vec::new(),
        bits: vec![tag_ok].into(),
        defines: Vec::new(),
        scopes: vec![scope],
        edges: vec![edge_kind_sym],
        attrs: Vec::new(),
        scope_kinds: vec![kind_file],
        root: root_var,
        phases: vec![
            Phase {
                name: "rewrite".to_owned(),
                walks: vec![set_files],
                bottom_up: false,
                exclusive: true,
            },
            Phase {
                name: "export".to_owned(),
                walks: vec![set_files],
                bottom_up: false,
                exclusive: false,
            },
        ],
        passes: vec![vec![vec![pass_p0], vec![pass_p1]]],
        scope_names: vec![String::new()],
        variants: FxHashMap::default(),
        mount_kind: Sym::EMPTY,
        matchers,
        program_hash: [0xAB; 16],
    };
    let bound = bind(plan_ir, &[&Core]);
    (bound, set_files)
}

fn make_item_tree(name: &str, items: &[&str]) -> Tree {
    let kind_file = Sym::from_str("file");
    let kind_item = Sym::from_str("item");
    let mut tree = Tree::new(
        1 + items.len(),
        kind_file,
        Sym::from_str(name),
        NAMED_FLAG,
        (0, 0),
        name,
    );
    let root = tree.root;
    for &item in items {
        let sym = tree.intern_str(item);
        tree.add(root, kind_item, Sym::EMPTY, sym, NAMED_FLAG, (0, 0));
    }
    tree
}

#[test]
fn pure_ir_execution_and_persist_roundtrip_resume_and_edit() {
    let (plan, set_files) = build_pure_ir_plan();
    let mount = |_: u32, _: &str, _: &str, _: &str| None;
    let dir = tempfile::tempdir().unwrap();
    let prog_hash = plan.ir.program_hash_u64();
    let budget = MemoryBudget::default();

    let mut session = Session::open_or_create(
        dir.path(),
        plan.ir.bits.clone(),
        &plan.ir.long_strings,
        prog_hash,
        &plan.ir.scope_kinds,
        budget,
    )
    .unwrap();
    let tree_a = make_item_tree("a.txt", &["keep_alpha", "drop_beta"]);
    let tree_b = make_item_tree("b.txt", &["keep_gamma"]);
    let id_a = session.add_tree_with_print(tree_a, set_files, 0, Fingerprint::of(b"a1"));
    let id_b = session.add_tree_with_print(tree_b, set_files, 0, Fingerprint::of(b"b1"));

    let (signals0, rx0) = Signals::channel();
    run_phases(&plan, 0..1, &mut session, &mount, &signals0);
    drop(signals0);
    let events0: Vec<_> = rx0.iter().collect();
    assert!(matches!(
        events0.last(),
        Some(Event::Halted {
            completed_phase: 1,
            aborted: false
        })
    ));
    assert_eq!(session.completed_phase, 1);
    assert!(session.scan_output().unwrap().is_empty());

    session.save(prog_hash).unwrap();

    let listed = Session::read_file_list(dir.path(), prog_hash).unwrap();
    assert_eq!(
        listed,
        vec![
            ("a.txt".to_owned(), Fingerprint::of(b"a1")),
            ("b.txt".to_owned(), Fingerprint::of(b"b1")),
        ]
    );

    let bad = Session::read_file_list(dir.path(), prog_hash ^ 0xFF);
    assert!(bad.is_err());
    assert_eq!(bad.err().unwrap().kind(), io::ErrorKind::InvalidData);

    let mut resumed = Session::open_or_create(
        dir.path(),
        plan.ir.bits.clone(),
        &plan.ir.long_strings,
        prog_hash,
        &plan.ir.scope_kinds,
        budget,
    )
    .unwrap();
    assert_ne!(resumed.id, session.id);
    assert_eq!(resumed.completed_phase, 1);
    assert!(!resumed.stale("a.txt", Fingerprint::of(b"a1")));
    assert!(resumed.stale("a.txt", Fingerprint::of(b"a2")));

    let (signals1, rx1) = Signals::channel();
    run_phases(&plan, 1..2, &mut resumed, &mount, &signals1);
    drop(signals1);
    let events1: Vec<_> = rx1.iter().collect();
    assert!(matches!(
        events1.last(),
        Some(Event::Halted {
            completed_phase: 2,
            aborted: false
        })
    ));
    assert_eq!(resumed.completed_phase, 2);
    assert_eq!(collect_output_text(&resumed), "keep_alphakeep_gamma");
    assert_eq!(resumed.rel.live_edges, 2);

    resumed.save(prog_hash).unwrap();
    let mut reloaded = Session::open_or_create(
        dir.path(),
        plan.ir.bits.clone(),
        &plan.ir.long_strings,
        prog_hash,
        &plan.ir.scope_kinds,
        budget,
    )
    .unwrap();
    assert_eq!(reloaded.rel.live_edges, 2);
    assert_eq!(collect_output_text(&reloaded), "keep_alphakeep_gamma");
    let tree_a_reloaded = reloaded.tree(id_a);
    let tagged_a = tree_a_reloaded.kids(tree_a_reloaded.root).next().unwrap();
    let edges_a = reloaded
        .rel
        .edges(&reloaded.store, 0, Loc::new(id_a, tagged_a), 0, 1);
    assert_eq!(edges_a.len(), 1);
    assert_eq!(edges_a[0].0, Loc::new(id_a, tagged_a));

    let updated_a = make_item_tree("a.txt", &["keep_delta"]);
    reloaded.replace_tree_full(id_a, updated_a, set_files, 0, Fingerprint::of(b"a2"));
    assert_eq!(reloaded.completed_phase, 0);

    run_pipeline(&plan, &mut reloaded, &mount, &Signals::noop());
    assert_eq!(collect_output_text(&reloaded), "keep_deltakeep_gamma");
    assert_eq!(reloaded.rel.live_edges, 2);

    reloaded.remove_tree(id_b);
    assert_eq!(reloaded.completed_phase, 0);
    assert!(reloaded.tree(id_b).nodes.is_empty());
    assert!(reloaded.cold(id_b).source.is_empty());
    assert_eq!(reloaded.items[id_b as usize].name, "b.txt");
    reloaded.save(prog_hash).unwrap();
    let after_rm_list = Session::read_file_list(dir.path(), prog_hash).unwrap();
    assert_eq!(
        after_rm_list,
        vec![("a.txt".to_owned(), Fingerprint::of(b"a2"))]
    );
    let after_rm = Session::open_or_create(
        dir.path(),
        plan.ir.bits.clone(),
        &plan.ir.long_strings,
        prog_hash,
        &plan.ir.scope_kinds,
        budget,
    )
    .unwrap();
    assert_eq!(after_rm.rel.live_edges, 1);
    assert_eq!(collect_output_text(&after_rm), "keep_delta");

    let reset_session = Session::open_or_create(
        dir.path(),
        plan.ir.bits.clone(),
        &plan.ir.long_strings,
        prog_hash ^ 0x1234,
        &plan.ir.scope_kinds,
        budget,
    )
    .unwrap();
    assert!(reset_session.is_empty());
    assert_eq!(reset_session.completed_phase, 0);
    assert_eq!(reset_session.rel.live_edges, 0);
}

#[test]
fn parallel_sync_table_over_300_trees_never_deadlocks() {
    use tree_vm_next::ir::{Env, QuerySpec};
    use tree_vm_next::modules::Module;
    use tree_vm_next::vm::{Cx, Native};

    fn test_lookup(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> tree_vm_next::base::val::Vals {
        let target = cx.arg(call, 0, env);
        let Expr::Term(pattern) = &call.args[1] else {
            return Default::default();
        };
        let key_vals: Vec<Sym> = cx.arg(call, 2, env).iter().map(|&v| cx.symbol(v)).collect();
        let spec = QuerySpec {
            site: call.id as u64,
            target: &target,
            pattern,
            by: None,
            key: Some(&key_vals),
            depth: usize::MAX,
            stop: None,
            free: &call.free,
        };
        let found = cx.lookup(&spec, env);
        Val::Int(found.len() as i64).one()
    }

    struct LookupMod;
    impl Module for LookupMod {
        fn name(&self) -> &'static str {
            "test_lookup"
        }
        fn functions(&self) -> Vec<(&'static str, Native)> {
            vec![("test_lookup", test_lookup)]
        }
    }

    let set_files = Sym::from_str("files");
    let root_var = Sym::from_str("ROOT");
    let kind_file = Sym::from_str("file");
    let kind_item = Sym::from_str("item");
    let emit_sym = Sym::from_str("emit");
    let lookup_sym = Sym::from_str("test_lookup");
    let target_sym = Sym::from_str("shared_sym");

    let case = Case {
        term: Elem::Node(vec![Head::Kind(kind_file)], Vec::new()),
        depth: 0,
        body: Expr::Call(Arc::new(Call {
            id: 1,
            f: emit_sym,
            args: vec![Expr::Call(Arc::new(Call {
                id: 2,
                f: lookup_sym,
                args: vec![
                    Expr::Lit(Val::Str(set_files).one()),
                    Expr::Term(Arc::new(Elem::Node(
                        vec![Head::Kind(kind_item)],
                        Vec::new(),
                    ))),
                    Expr::Lit(Val::Str(target_sym).one()),
                ],
                ..Default::default()
            }))],
            ..Default::default()
        })),
    };

    let mut by_kind = FxHashMap::default();
    by_kind.insert(kind_file, vec![(0, 0)]);
    let pass = Pass {
        name: "lookup_all".to_owned(),
        repeat: false,
        mounted: false,
        groups: vec![Arc::new(vec![case])],
        by_kind,
        any_kind: Vec::new(),
        kind_mask: tree_vm_next::base::val::kind_bit(kind_file),
    };
    let plan_ir = PlanIr {
        long_strings: Vec::new(),
        bits: Vec::new().into(),
        defines: Vec::new(),
        scopes: vec![Scope {
            names: FxHashMap::default(),
            data: FxHashMap::default(),
            sees: vec![0],
        }],
        edges: Vec::new(),
        attrs: Vec::new(),
        scope_kinds: vec![kind_file],
        root: root_var,
        phases: vec![Phase {
            name: "resolve".to_owned(),
            walks: vec![set_files],
            bottom_up: false,
            exclusive: false,
        }],
        passes: vec![vec![vec![pass]]],
        scope_names: vec![String::new()],
        variants: FxHashMap::default(),
        mount_kind: Sym::EMPTY,
        matchers: Vec::new(),
        program_hash: [0x11; 16],
    };
    let plan = bind(plan_ir, &[&Core, &LookupMod]);
    let mount = |_: u32, _: &str, _: &str, _: &str| None;

    let mut session = Session::new(plan.ir.bits.clone(), &plan.ir.long_strings);
    let tree_count = 350usize;
    for i in 0..tree_count {
        let name = format!("f_{i}.txt");
        let tree = make_item_tree(&name, &["shared_sym"]);
        session.add_tree_with_print(tree, set_files, 0, Fingerprint::of(name.as_bytes()));
    }

    run_pipeline(&plan, &mut session, &mount, &Signals::noop());
    let expected = format!("{tree_count}").repeat(tree_count);
    assert_eq!(collect_output_text(&session), expected);

    let updated = make_item_tree("f_0.txt", &["other_sym"]);
    session.replace_tree_full(0, updated, set_files, 0, Fingerprint::of(b"updated"));
    run_pipeline(&plan, &mut session, &mount, &Signals::noop());
    let expected2 = format!("{}", tree_count - 1).repeat(tree_count);
    assert_eq!(collect_output_text(&session), expected2);
}

#[test]
fn hot_trees_cold_sst_lazy_load_and_budget_eviction() {
    use tree_vm_next::ir::Env;
    use tree_vm_next::modules::Module;
    use tree_vm_next::vm::{Cx, Native};

    assert_eq!(std::mem::size_of::<Node>(), 20);

    fn inspect_cold(cx: &mut Cx<'_>, call: &Call, env: &mut Env) -> tree_vm_next::base::val::Vals {
        let Some(loc) = cx.arg(call, 0, env).first().and_then(|v| v.loc()) else {
            return Default::default();
        };
        let tag_key = cx.intern("meta_tag");
        let text = cx.text(Val::Node(loc)).into_owned();
        let (start, end) = cx.span(loc);
        let line = cx.line(loc);
        let tag_val = cx
            .node_tag(loc, tag_key)
            .map(|v| cx.text(v).into_owned())
            .unwrap_or_default();
        let summary = format!("{text}@{start}:{end}:L{line}:{tag_val}|");
        cx.str_val(&summary).map(Val::one).unwrap_or_default()
    }

    struct InspectMod;
    impl Module for InspectMod {
        fn name(&self) -> &'static str {
            "inspect"
        }
        fn functions(&self) -> Vec<(&'static str, Native)> {
            vec![("inspect_cold", inspect_cold)]
        }
    }

    let set_files = Sym::from_str("files");
    let root_var = Sym::from_str("ROOT");
    let kind_file = Sym::from_str("file");
    let kind_tok = Sym::from_str("tok");
    let emit_sym = Sym::from_str("emit");
    let inspect_sym = Sym::from_str("inspect_cold");
    let meta_tag = Sym::from_str("meta_tag");

    let case = Case {
        term: Elem::Node(vec![Head::Kind(kind_tok)], Vec::new()),
        depth: 0,
        body: Expr::Call(Arc::new(Call {
            f: emit_sym,
            args: vec![Expr::Call(Arc::new(Call {
                f: inspect_sym,
                args: vec![Expr::Var(root_var)],
                ..Default::default()
            }))],
            ..Default::default()
        })),
    };
    let mut by_kind = FxHashMap::default();
    by_kind.insert(kind_tok, vec![(0, 0)]);
    let pass = Pass {
        name: "inspect".to_owned(),
        repeat: false,
        mounted: false,
        groups: vec![Arc::new(vec![case])],
        by_kind,
        any_kind: Vec::new(),
        kind_mask: tree_vm_next::base::val::kind_bit(kind_tok),
    };
    let plan_ir = PlanIr {
        long_strings: Vec::new(),
        bits: Vec::new().into(),
        defines: Vec::new(),
        scopes: vec![Scope {
            names: FxHashMap::default(),
            data: FxHashMap::default(),
            sees: vec![0],
        }],
        edges: Vec::new(),
        attrs: Vec::new(),
        scope_kinds: vec![kind_file],
        root: root_var,
        phases: vec![Phase {
            name: "read".to_owned(),
            walks: vec![set_files],
            bottom_up: false,
            exclusive: false,
        }],
        passes: vec![vec![vec![pass]]],
        scope_names: vec![String::new()],
        variants: FxHashMap::default(),
        mount_kind: Sym::EMPTY,
        matchers: Vec::new(),
        program_hash: [0x22; 16],
    };
    let plan = bind(plan_ir, &[&Core, &InspectMod]);
    let mount = |_: u32, _: &str, _: &str, _: &str| None;
    let dir = tempfile::tempdir().unwrap();
    let prog_hash = plan.ir.program_hash_u64();

    let mut session = Session::open_or_create(
        dir.path(),
        plan.ir.bits.clone(),
        &plan.ir.long_strings,
        prog_hash,
        &plan.ir.scope_kinds,
        MemoryBudget::default(),
    )
    .unwrap();

    for i in 0..16u32 {
        let name = format!("doc_{i}.txt");
        let src_str = format!("line1\ntok_{i}\n");
        let tok_start = 6u32;
        let tok_end = src_str.len() as u32 - 1;
        let mut tree = Tree::new(
            2,
            kind_file,
            Sym::from_str(&name),
            NAMED_FLAG,
            (0, src_str.len() as u32),
            &name,
        );
        let tok_id = tree.add(
            tree.root,
            kind_tok,
            Sym::EMPTY,
            Sym::EMPTY,
            NAMED_FLAG,
            (tok_start, tok_end),
        );
        tree.set_source(Arc::from(src_str.as_bytes()), vec![6, src_str.len() as u32]);
        let tag_val = Val::Str(tree.intern_str(&format!("v{i}")));
        tree.set_tag(tok_id, meta_tag, tag_val);

        let before_text = tree.cold.as_ref().unwrap().source_text(tok_id).to_owned();
        let before_span = tree.span(tok_id);
        let before_line = tree.position(before_span.0, false)[0];
        let before_tag = tree.tag(tok_id, meta_tag);
        assert_eq!(before_text, format!("tok_{i}"));
        assert_eq!(before_line, 2);
        assert_eq!(before_tag, Some(tag_val));

        let id =
            session.add_tree_with_print(tree, set_files, 0, Fingerprint::of(src_str.as_bytes()));
        let frozen = session.tree(id);
        assert!(frozen.is_frozen());
        assert!(!frozen.has_links());
        assert!(frozen.cold.is_none());
        let cold = session.cold(id);
        assert_eq!(cold.spans[1], before_span);
        assert_eq!(frozen.tag_with(1, meta_tag, Some(&cold)), before_tag);
    }

    session.save(prog_hash).unwrap();

    let tiny_budget = MemoryBudget {
        total_bytes: 4096,
        max_threads: 2,
        wave_size: 4,
    };
    let mut reopened = Session::open_or_create(
        dir.path(),
        plan.ir.bits.clone(),
        &plan.ir.long_strings,
        prog_hash,
        &plan.ir.scope_kinds,
        tiny_budget,
    )
    .unwrap();
    assert_eq!(reopened.items.len(), 16);
    assert_eq!(reopened.cached_tree_count(), 0);
    assert_eq!(reopened.cached_tree_bytes(), 0);

    for i in 0..16u32 {
        let t = reopened.tree(i);
        assert!(t.is_frozen());
        assert_eq!(t.nodes.len(), 2);
    }
    assert!(reopened.cached_tree_bytes() <= tiny_budget.tree_cache_bytes());
    assert!(reopened.cached_tree_count() < 16);

    let extra_tag = reopened.intern("extra");
    let extra_val = Val::Int(99);
    let mut cold = (*reopened.cold(0)).clone();
    cold.tags.entry(1).or_default().push((extra_tag, extra_val));
    let tree0 = (*reopened.tree(0)).clone();
    reopened.store_frozen_tree(0, tree0, cold);
    assert_eq!(
        reopened
            .tree(0)
            .tag_with(1, extra_tag, Some(&reopened.cold(0))),
        Some(extra_val)
    );

    run_pipeline(&plan, &mut reopened, &mount, &Signals::noop());
    let out = collect_output_text(&reopened);
    for i in 0..16u32 {
        let tok = format!("tok_{i}");
        let expected = format!("{tok}@6:{}:L2:v{i}|", 6 + tok.len());
        assert!(out.contains(&expected), "missing {expected} in {out}");
    }
}
