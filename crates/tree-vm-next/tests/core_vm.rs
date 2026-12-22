use std::io;
use std::sync::Arc;
use std::thread;

use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::smallvec;
use tree_vm_next::base::symbols::{EMPTY, LABELLED, MOUNT_ROOT, NAMED, ROOT, Sym, TRUE};
use tree_vm_next::base::val::{Loc, Val, Vals, kind_bit};
use tree_vm_next::modules::{Module, bind};
use tree_vm_next::program::{
    FuncMeta, Hole, Op, Pass, PassCase, Pat, PatElem, PatHead, PatItem, PatText, Phase, Program,
    Quant,
};
use tree_vm_next::session::{Config, DepKey, Edge, Fingerprint, Session};
use tree_vm_next::sink::{Event, Signals};
use tree_vm_next::sst::MemoryBudget;
use tree_vm_next::tree::{NAMED_FLAG, Node, Tree};
use tree_vm_next::vm::run::{run_phases, run_pipeline};
use tree_vm_next::vm::{Args, Cx, LookupKey, LookupSpec, Native};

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

struct TestMod;

impl Module for TestMod {
    fn name(&self) -> &'static str {
        "test"
    }

    fn functions(&self) -> Vec<(&'static str, Native)> {
        vec![
            ("emit", test_emit),
            ("edge", test_edge),
            ("starts_keep", test_starts_keep),
            ("test_lookup", test_lookup),
            ("inspect_cold", inspect_cold),
            ("reenter", test_reenter),
            ("tag_and_link", test_tag_and_link),
            ("read_peer", test_read_peer),
        ]
    }
}

fn test_emit(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    cx.with_transient_strings(|cx| {
        for v in args.live(0) {
            cx.write_out(v);
        }
    });
    Val::Stop.one()
}

fn test_edge(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let Some(Val::Int(kind)) = args.arg(0).first().copied() else {
        return Val::Stop.one();
    };
    for from in args.arg(1).iter().filter_map(|v| v.loc()) {
        for to in args.arg(2).iter().filter_map(|v| v.loc()) {
            cx.link(kind as u16, from, to, &[]);
        }
    }
    Val::Stop.one()
}

fn test_starts_keep(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    match args.arg(0).first().copied() {
        Some(v) if cx.text(v).starts_with("keep_") => v.one(),
        _ => Vals::new(),
    }
}

fn test_lookup(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let target = args.arg(0);
    let Some(pat) = args.arg(1).first().copied() else {
        return Vals::new();
    };
    let keys: Vec<Sym> = args.arg(2).iter().map(|&v| cx.symbol(v)).collect();
    let found = cx.lookup(&LookupSpec {
        site: 1,
        target,
        pat,
        by: None,
        key: LookupKey::Eager(&keys),
        stop: None,
        stop_kinds: &[],
    });
    Val::Int(found.len() as i64).one()
}

fn inspect_cold(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let Some(loc) = args.arg(0).first().and_then(|v| v.loc()) else {
        return Vals::new();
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

fn test_reenter(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let Some(&code) = args.arg(0).first() else {
        return Vals::new();
    };
    cx.call_code(code, &[code.one()])
}

fn test_tag_and_link(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
    let tag_seen = cx.intern("seen");
    for loc in args.arg(0).iter().filter_map(|v| v.loc()) {
        cx.set_tag(loc, tag_seen, Val::Str(TRUE));
        cx.link(0, loc, loc, &[]);
    }
    Val::Stop.one()
}

fn test_read_peer(cx: &mut Cx<'_>, _: &Args<'_>) -> Vals {
    if cx.cur_item == 0 {
        return Val::Stop.one();
    }
    let peer = Loc::new(0, 1);
    let edges = cx.edges(0, peer, 0);
    let text = if cx.session.items[0].alive {
        cx.text(Val::Node(peer)).into_owned()
    } else {
        cx.read_key(DepKey::Tree(0));
        "dead".to_owned()
    };
    let summary = format!("{text}:{}", edges.len());
    cx.with_transient_strings(|cx| {
        if let Some(val) = cx.str_val(&summary) {
            cx.write_out(val);
        }
    });
    Val::Stop.one()
}

#[test]
fn symbols_inline_sso_and_lazy_strings_sst_roundtrip() {
    assert_eq!(std::mem::size_of::<Node>(), 20);
    assert_eq!(std::mem::size_of::<Sym>(), 16);
    assert_eq!(std::mem::size_of::<Val>(), 24);
    assert_eq!(std::mem::size_of::<tree_vm_next::session::MemoKey>(), 72);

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
    session.save(prog_hash, &Signals::noop()).unwrap();
    drop(session);

    let reopened = Session::open_or_create(
        dir.path(),
        Arc::default(),
        &[],
        prog_hash,
        MemoryBudget::default(),
    )
    .unwrap();
    reopened.set_profiling(true);
    let str_snap = |s: &Session| {
        s.cache_snapshots()
            .into_iter()
            .find(|c| c.name == "strings")
            .unwrap()
    };
    assert_eq!(str_snap(&reopened).inserts, 0);
    assert_eq!(
        reopened.resolve(Sym::from_str("short_inline")),
        "short_inline"
    );
    assert_eq!(str_snap(&reopened).inserts, 0);

    for (text, sym) in &all[0] {
        assert_eq!(reopened.resolve(*sym), text.as_str());
    }
    assert_eq!(str_snap(&reopened).inserts, all[0].len() as u64);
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
    assert!(!signals.is_profiling());
    signals.send(Event::SstOp(tree_vm_next::SstOp {
        table: "edges".to_owned(),
        op: "flush",
        levels: 1,
        bytes: 64,
        ns: 100,
    }));
    signals.send(Event::Halted {
        completed_phase: 2,
        aborted: false,
    });
    drop(signals);

    let events: Vec<_> = rx.iter().collect();
    assert_eq!(events.len(), 2);
    assert!(matches!(
        &events[0],
        Event::SstOp(op) if op.table == "edges" && op.op == "flush"
    ));
    assert!(matches!(
        &events[1],
        Event::Halted {
            completed_phase: 2,
            aborted: false
        }
    ));
}

fn build_pure_program() -> (tree_vm_next::vm::BoundPlan, Sym) {
    let set_files = Sym::from_str("files");
    let root_var = Sym::from_str("ROOT");
    let kind_item = Sym::from_str("item");
    let kind_tagged = Sym::from_str("tagged");
    let tag_ok = Sym::from_str("ok");

    let native_names = vec![
        Sym::from_str("starts_keep"),
        Sym::from_str("edge"),
        Sym::from_str("emit"),
    ];
    let consts = vec![Vals::new(), Val::Int(0).one()];
    let code = vec![
        Op::Load(0),
        Op::Native {
            id: 0,
            pos: 1,
            named: 0,
            names: 0,
        },
        Op::Ret,
        Op::Load(0),
        Op::Ret,
        Op::Build(1),
        Op::Ret,
        Op::Const(1),
        Op::Load(0),
        Op::Load(0),
        Op::Native {
            id: 1,
            pos: 3,
            named: 0,
            names: 0,
        },
        Op::Ret,
        Op::Load(0),
        Op::Native {
            id: 2,
            pos: 1,
            named: 0,
            names: 0,
        },
        Op::Ret,
    ];
    let funcs = vec![
        FuncMeta {
            name: Sym::EMPTY,
            entry: 0,
            arity: 1,
            locals: 1,
            const_lit: None,
            memo: false,
        },
        FuncMeta {
            name: Sym::EMPTY,
            entry: 3,
            arity: 1,
            locals: 1,
            const_lit: None,
            memo: false,
        },
        FuncMeta {
            name: Sym::EMPTY,
            entry: 5,
            arity: 1,
            locals: 1,
            const_lit: None,
            memo: false,
        },
        FuncMeta {
            name: Sym::EMPTY,
            entry: 7,
            arity: 1,
            locals: 1,
            const_lit: None,
            memo: false,
        },
        FuncMeta {
            name: Sym::EMPTY,
            entry: 12,
            arity: 1,
            locals: 1,
            const_lit: None,
            memo: false,
        },
    ];
    let pats = vec![
        Pat {
            elem: PatElem::Node(
                vec![PatHead::Kind(kind_item)],
                vec![PatItem {
                    neg: false,
                    field: None,
                    elem: PatElem::Text(PatText::Native(0, Sym::EMPTY, Sym::EMPTY)),
                    quant: Quant::One,
                    has_root: false,
                }],
            ),
            locals: 1,
            caps: 1,
            root_slot: 0,
            up_depth: 0,
            expected_kinds: Some(vec![kind_item].into_boxed_slice()),
        },
        Pat {
            elem: PatElem::Node(
                vec![PatHead::Kind(kind_tagged)],
                vec![
                    PatItem {
                        neg: false,
                        field: None,
                        elem: PatElem::Tag(tag_ok, None),
                        quant: Quant::One,
                        has_root: false,
                    },
                    PatItem {
                        neg: false,
                        field: None,
                        elem: PatElem::Text(PatText::Hole(Hole {
                            func: 1,
                            slots: smallvec![0],
                        })),
                        quant: Quant::One,
                        has_root: false,
                    },
                ],
            ),
            locals: 1,
            caps: 1,
            root_slot: 0,
            up_depth: 0,
            expected_kinds: Some(vec![kind_tagged].into_boxed_slice()),
        },
        Pat {
            elem: PatElem::Node(
                vec![PatHead::Kind(kind_tagged)],
                vec![PatItem {
                    neg: false,
                    field: None,
                    elem: PatElem::Tag(tag_ok, None),
                    quant: Quant::One,
                    has_root: false,
                }],
            ),
            locals: 1,
            caps: 1,
            root_slot: 0,
            up_depth: 0,
            expected_kinds: Some(vec![kind_tagged].into_boxed_slice()),
        },
    ];

    let mut by_kind_p0 = FxHashMap::default();
    by_kind_p0.insert(kind_item, vec![(0, 0)]);
    let pass_p0 = Pass {
        name: "mark_items".to_owned(),
        repeat: false,
        mounted: false,
        bottom_up: false,
        stage: 0,
        groups: vec![vec![PassCase { pat: 0, body: 2 }]],
        by_kind: by_kind_p0,
        any_kind: Vec::new(),
        kind_mask: kind_bit(kind_item),
    };

    let mut by_kind_p1 = FxHashMap::default();
    by_kind_p1.insert(kind_tagged, vec![(0, 0), (1, 0)]);
    let pass_p1 = Pass {
        name: "emit_items".to_owned(),
        repeat: false,
        mounted: false,
        bottom_up: false,
        stage: 0,
        groups: vec![
            vec![PassCase { pat: 2, body: 3 }],
            vec![PassCase { pat: 2, body: 4 }],
        ],
        by_kind: by_kind_p1,
        any_kind: Vec::new(),
        kind_mask: kind_bit(kind_tagged),
    };

    let prog = Program {
        code,
        funcs,
        pats,
        consts,
        syms: Vec::new(),
        native_names,
        phases: vec![
            Phase {
                name: "rewrite".to_owned(),
                walks: vec![set_files],
                exclusive: true,
                local: false,
                max_stage: 0,
                ..Default::default()
            },
            Phase {
                name: "export".to_owned(),
                walks: vec![set_files],
                exclusive: false,
                local: false,
                max_stage: 0,
                ..Default::default()
            },
        ],
        passes: vec![vec![vec![pass_p0], vec![pass_p1]]],
        scope_sees: vec![vec![0]],
        scope_names: vec![String::new()],
        long_strings: Vec::new(),
        bits: vec![tag_ok].into(),
        root: root_var,
        program_hash: [0xAB; 16],
    };
    let encoded = postcard::to_stdvec(&prog).expect("serialize program");
    let decoded: Program = postcard::from_bytes(&encoded).expect("deserialize program");
    (bind(decoded, &[&TestMod]), set_files)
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
    );
    let root = tree.root;
    for &item in items {
        let sym = tree.intern_str(item);
        tree.add(root, kind_item, Sym::EMPTY, sym, NAMED_FLAG, (0, 0));
    }
    tree
}

#[test]
fn pure_program_execution_and_persist_roundtrip_resume_and_edit() {
    let (plan, set_files) = build_pure_program();
    let dir = tempfile::tempdir().unwrap();
    let prog_hash = plan.program.program_hash_u64();
    let budget = MemoryBudget::default();

    let mut session = Session::open_or_create(
        dir.path(),
        plan.program.bits.clone(),
        &plan.program.long_strings,
        prog_hash,
        budget,
    )
    .unwrap();
    let tree_a = make_item_tree("a.txt", &["keep_alpha", "drop_beta"]);
    let tree_b = make_item_tree("b.txt", &["keep_gamma"]);
    let id_a = session.put_tree(None, "a.txt", tree_a, set_files, 0, Fingerprint::of(b"a1"));
    let id_b = session.put_tree(None, "b.txt", tree_b, set_files, 0, Fingerprint::of(b"b1"));

    let (signals0, rx0) = Signals::channel();
    run_phases(&plan, 0..1, &mut session, &signals0);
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
    assert!(collect_output_text(&session).is_empty());

    session.save(prog_hash, &Signals::noop()).unwrap();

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
        plan.program.bits.clone(),
        &plan.program.long_strings,
        prog_hash,
        budget,
    )
    .unwrap();
    assert_eq!(resumed.completed_phase, 1);
    assert!(!resumed.stale("a.txt", Fingerprint::of(b"a1")));
    assert!(resumed.stale("a.txt", Fingerprint::of(b"a2")));

    let (signals1, rx1) = Signals::channel();
    run_phases(&plan, 1..2, &mut resumed, &signals1);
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

    resumed.save(prog_hash, &Signals::noop()).unwrap();
    let mut reloaded = Session::open_or_create(
        dir.path(),
        plan.program.bits.clone(),
        &plan.program.long_strings,
        prog_hash,
        budget,
    )
    .unwrap();
    assert_eq!(reloaded.rel.live_edges, 2);
    assert_eq!(collect_output_text(&reloaded), "keep_alphakeep_gamma");
    let tree_a_reloaded = reloaded.tree(id_a);
    let tagged_a = tree_a_reloaded.kids(tree_a_reloaded.root).next().unwrap();
    let edges_a = reloaded.rel.edges(
        &reloaded.store,
        0,
        Loc::new(id_a, tagged_a),
        0,
        tree_vm_next::session::kind_tag(tree_a_reloaded.kind(tagged_a)),
        1,
    );
    assert_eq!(edges_a.len(), 1);
    assert_eq!(edges_a[0].0, Loc::new(id_a, tagged_a));

    let updated_a = make_item_tree("a.txt", &["keep_delta"]);
    reloaded.put_tree(
        Some(id_a),
        "a.txt",
        updated_a,
        set_files,
        0,
        Fingerprint::of(b"a2"),
    );
    assert_eq!(reloaded.completed_phase, 0);

    run_pipeline(&plan, &mut reloaded, &Signals::noop());
    assert_eq!(collect_output_text(&reloaded), "keep_deltakeep_gamma");
    assert_eq!(reloaded.rel.live_edges, 2);

    reloaded.remove_tree(id_b);
    assert_eq!(reloaded.completed_phase, 0);
    assert!(reloaded.tree(id_b).nodes.is_empty());
    assert!(reloaded.cold(id_b).source.is_empty());
    assert_eq!(reloaded.items[id_b as usize].name, "b.txt");
    reloaded.save(prog_hash, &Signals::noop()).unwrap();
    let after_rm_list = Session::read_file_list(dir.path(), prog_hash).unwrap();
    assert_eq!(
        after_rm_list,
        vec![("a.txt".to_owned(), Fingerprint::of(b"a2"))]
    );
    let after_rm = Session::open_or_create(
        dir.path(),
        plan.program.bits.clone(),
        &plan.program.long_strings,
        prog_hash,
        budget,
    )
    .unwrap();
    assert_eq!(after_rm.rel.live_edges, 1);
    assert_eq!(collect_output_text(&after_rm), "keep_delta");

    let reset_session = Session::open_or_create(
        dir.path(),
        plan.program.bits.clone(),
        &plan.program.long_strings,
        prog_hash ^ 0x1234,
        budget,
    )
    .unwrap();
    assert!(reset_session.is_empty());
    assert_eq!(reset_session.completed_phase, 0);
    assert_eq!(reset_session.rel.live_edges, 0);
}

#[test]
fn parallel_sync_table_over_300_trees_never_deadlocks() {
    let set_files = Sym::from_str("files");
    let root_var = Sym::from_str("ROOT");
    let kind_file = Sym::from_str("file");
    let kind_item = Sym::from_str("item");
    let target_sym = Sym::from_str("shared_sym");

    let prog = Program {
        code: vec![
            Op::Const(1),
            Op::BindPat { pat: 1, caps: 0 },
            Op::Const(2),
            Op::Native {
                id: 0,
                pos: 3,
                named: 0,
                names: 0,
            },
            Op::Native {
                id: 1,
                pos: 1,
                named: 0,
                names: 0,
            },
            Op::Ret,
        ],
        funcs: vec![FuncMeta {
            name: Sym::EMPTY,
            entry: 0,
            arity: 1,
            locals: 1,
            const_lit: None,
            memo: false,
        }],
        pats: vec![
            Pat {
                elem: PatElem::Node(vec![PatHead::Kind(kind_file)], Vec::new()),
                locals: 1,
                caps: 1,
                root_slot: 0,
                up_depth: 0,
                expected_kinds: Some(vec![kind_file].into_boxed_slice()),
            },
            Pat {
                elem: PatElem::Node(vec![PatHead::Kind(kind_item)], Vec::new()),
                locals: 1,
                caps: 0,
                root_slot: 0,
                up_depth: 0,
                expected_kinds: Some(vec![kind_item].into_boxed_slice()),
            },
        ],
        consts: vec![
            Vals::new(),
            Val::Str(set_files).one(),
            Val::Str(target_sym).one(),
        ],
        syms: Vec::new(),
        native_names: vec![Sym::from_str("test_lookup"), Sym::from_str("emit")],
        phases: vec![Phase {
            name: "resolve".to_owned(),
            walks: vec![set_files],
            exclusive: false,
            local: false,
            max_stage: 0,
            ..Default::default()
        }],
        passes: vec![vec![vec![Pass {
            name: "lookup_all".to_owned(),
            repeat: false,
            mounted: false,
            bottom_up: false,
            stage: 0,
            groups: vec![vec![PassCase { pat: 0, body: 0 }]],
            by_kind: FxHashMap::from_iter([(kind_file, vec![(0, 0)])]),
            any_kind: Vec::new(),
            kind_mask: kind_bit(kind_file),
        }]]],
        scope_sees: vec![vec![0]],
        scope_names: vec![String::new()],
        long_strings: Vec::new(),
        bits: Vec::new().into(),
        root: root_var,
        program_hash: [0x11; 16],
    };
    let plan = bind(prog, &[&TestMod]);
    let mut session = Session::new(plan.program.bits.clone(), &plan.program.long_strings);
    let tree_count = 350usize;
    for i in 0..tree_count {
        let name = format!("f_{i}.txt");
        let tree = make_item_tree(&name, &["shared_sym"]);
        session.put_tree(
            None,
            &name,
            tree,
            set_files,
            0,
            Fingerprint::of(name.as_bytes()),
        );
    }

    run_pipeline(&plan, &mut session, &Signals::noop());
    assert_eq!(
        collect_output_text(&session),
        format!("{tree_count}").repeat(tree_count)
    );

    let updated = make_item_tree("f_0.txt", &["other_sym"]);
    session.put_tree(
        Some(0),
        "f_0.txt",
        updated,
        set_files,
        0,
        Fingerprint::of(b"updated"),
    );
    run_pipeline(&plan, &mut session, &Signals::noop());
    assert_eq!(
        collect_output_text(&session),
        format!("{}", tree_count - 1).repeat(tree_count)
    );
}

#[test]
fn hot_trees_cold_sst_lazy_load_and_budget_eviction() {
    assert_eq!(std::mem::size_of::<Node>(), 20);
    let set_files = Sym::from_str("files");
    let root_var = Sym::from_str("ROOT");
    let kind_file = Sym::from_str("file");
    let kind_tok = Sym::from_str("tok");
    let meta_tag = Sym::from_str("meta_tag");

    let prog = Program {
        code: vec![
            Op::Load(0),
            Op::Native {
                id: 0,
                pos: 1,
                named: 0,
                names: 0,
            },
            Op::Native {
                id: 1,
                pos: 1,
                named: 0,
                names: 0,
            },
            Op::Ret,
        ],
        funcs: vec![FuncMeta {
            name: Sym::EMPTY,
            entry: 0,
            arity: 1,
            locals: 1,
            const_lit: None,
            memo: false,
        }],
        pats: vec![Pat {
            elem: PatElem::Node(vec![PatHead::Kind(kind_tok)], Vec::new()),
            locals: 1,
            caps: 1,
            root_slot: 0,
            up_depth: 0,
            expected_kinds: Some(vec![kind_tok].into_boxed_slice()),
        }],
        consts: vec![Vals::new()],
        syms: Vec::new(),
        native_names: vec![Sym::from_str("inspect_cold"), Sym::from_str("emit")],
        phases: vec![Phase {
            name: "read".to_owned(),
            walks: vec![set_files],
            exclusive: false,
            local: false,
            max_stage: 0,
            ..Default::default()
        }],
        passes: vec![vec![vec![Pass {
            name: "inspect".to_owned(),
            repeat: false,
            mounted: false,
            bottom_up: false,
            stage: 0,
            groups: vec![vec![PassCase { pat: 0, body: 0 }]],
            by_kind: FxHashMap::from_iter([(kind_tok, vec![(0, 0)])]),
            any_kind: Vec::new(),
            kind_mask: kind_bit(kind_tok),
        }]]],
        scope_sees: vec![vec![0]],
        scope_names: vec![String::new()],
        long_strings: Vec::new(),
        bits: Vec::new().into(),
        root: root_var,
        program_hash: [0x22; 16],
    };
    let plan = bind(prog, &[&TestMod]);
    let dir = tempfile::tempdir().unwrap();
    let prog_hash = plan.program.program_hash_u64();

    let mut session = Session::open_or_create(
        dir.path(),
        plan.program.bits.clone(),
        &plan.program.long_strings,
        prog_hash,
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
        );
        let tok_id = tree.add(
            tree.root,
            kind_tok,
            Sym::EMPTY,
            Sym::EMPTY,
            NAMED_FLAG,
            (tok_start, tok_end),
        );
        tree.set_source(Arc::from(src_str.as_bytes()));
        let tag_val = Val::Str(tree.intern_str(&format!("v{i}")));
        tree.set_tag(tok_id, meta_tag, tag_val);

        let before_cold = tree.cold.as_ref().unwrap();
        let before_text = before_cold.source_text(tok_id).to_owned();
        let before_span = tree.span(tok_id);
        let before_lines = before_cold.line_starts();
        let before_line =
            before_cold.position_with_lines(&before_lines, tree.trim, before_span.0, false)[0];
        let before_tag = tree.tag(tok_id, meta_tag);
        assert_eq!(before_text, format!("tok_{i}"));
        assert_eq!(before_line, 2);
        assert_eq!(before_tag, Some(tag_val));

        let id = session.put_tree(
            None,
            &name,
            tree,
            set_files,
            0,
            Fingerprint::of(src_str.as_bytes()),
        );
        let frozen = session.tree(id);
        assert!(frozen.is_frozen());
        assert!(frozen.cold.is_none());
        let cold = session.cold(id);
        assert_eq!(cold.spans[1], before_span);
        assert_eq!(frozen.tag(1, meta_tag), before_tag);
    }

    session.save(prog_hash, &Signals::noop()).unwrap();

    let tiny_budget = MemoryBudget {
        total_bytes: 4096,
        max_threads: 2,
        wave_size: 4,
    };
    let mut reopened = Session::open_or_create(
        dir.path(),
        plan.program.bits.clone(),
        &plan.program.long_strings,
        prog_hash,
        tiny_budget,
    )
    .unwrap();
    reopened.set_profiling(true);
    let tree_snap = |s: &Session| {
        s.cache_snapshots()
            .into_iter()
            .find(|c| c.name == "trees")
            .unwrap()
    };
    assert_eq!(reopened.items.len(), 16);
    assert_eq!(tree_snap(&reopened).live_bytes, 0);

    for i in 0..16u32 {
        let t = reopened.tree(i);
        assert!(t.is_frozen());
        assert_eq!(t.nodes.len(), 2);
    }
    let after = tree_snap(&reopened);
    assert!(after.live_bytes <= tiny_budget.share(40));
    for i in 0..16u32 {
        let _ = reopened.tree(i);
    }
    assert!(tree_snap(&reopened).misses > after.misses);

    let extra_tag = reopened.intern("extra");
    let extra_val = Val::Int(99);
    let mut tree0 = (*reopened.tree(0)).clone();
    tree0.set_tag(1, extra_tag, extra_val);
    reopened.store_frozen_tree(0, tree0, None, None);
    assert_eq!(reopened.tree(0).tag(1, extra_tag), Some(extra_val));

    let long_spilled = reopened.intern("long_spilled_string_under_tiny_budget");
    reopened.flush_if_over_budget().unwrap();
    assert_eq!(
        reopened.resolve(long_spilled),
        "long_spilled_string_under_tiny_budget"
    );

    run_pipeline(&plan, &mut reopened, &Signals::noop());
    let out = collect_output_text(&reopened);
    for i in 0..16u32 {
        let tok = format!("tok_{i}");
        let expected = format!("{tok}@6:{}:L2:v{i}|", 6 + tok.len());
        assert!(out.contains(&expected), "missing {expected} in {out}");
    }
}

#[test]
fn reentry_depth_and_max_steps_cut_deterministically() {
    let set_files = Sym::from_str("files");
    let root_var = Sym::from_str("ROOT");
    let kind_file = Sym::from_str("file");

    let reentry_prog = Program {
        code: vec![
            Op::Closure { func: 1, caps: 0 },
            Op::Native {
                id: 0,
                pos: 1,
                named: 0,
                names: 0,
            },
            Op::Ret,
            Op::Load(0),
            Op::Native {
                id: 0,
                pos: 1,
                named: 0,
                names: 0,
            },
            Op::Ret,
        ],
        funcs: vec![
            FuncMeta {
                name: Sym::EMPTY,
                entry: 0,
                arity: 1,
                locals: 1,
                const_lit: None,
                memo: false,
            },
            FuncMeta {
                name: Sym::EMPTY,
                entry: 3,
                arity: 1,
                locals: 1,
                const_lit: None,
                memo: false,
            },
        ],
        pats: vec![Pat {
            elem: PatElem::Node(vec![PatHead::Kind(kind_file)], Vec::new()),
            locals: 1,
            caps: 1,
            root_slot: 0,
            up_depth: 0,
            expected_kinds: Some(vec![kind_file].into_boxed_slice()),
        }],
        consts: vec![Vals::new()],
        syms: Vec::new(),
        native_names: vec![Sym::from_str("reenter")],
        phases: vec![Phase {
            name: "p".to_owned(),
            walks: vec![set_files],
            exclusive: false,
            local: false,
            max_stage: 0,
            ..Default::default()
        }],
        passes: vec![vec![vec![Pass {
            name: "re".to_owned(),
            repeat: false,
            mounted: false,
            bottom_up: false,
            stage: 0,
            groups: vec![vec![PassCase { pat: 0, body: 0 }]],
            by_kind: FxHashMap::from_iter([(kind_file, vec![(0, 0)])]),
            any_kind: Vec::new(),
            kind_mask: kind_bit(kind_file),
        }]]],
        scope_sees: vec![vec![0]],
        scope_names: vec![String::new()],
        long_strings: Vec::new(),
        bits: Vec::new().into(),
        root: root_var,
        program_hash: [0x33; 16],
    };
    let plan = bind(reentry_prog, &[&TestMod]);
    let mut session = Session::new(plan.program.bits.clone(), &plan.program.long_strings);
    session.put_tree(
        None,
        "r.txt",
        make_item_tree("r.txt", &[]),
        set_files,
        0,
        Fingerprint::of(b"r"),
    );
    let (signals, rx) = Signals::channel();
    run_pipeline(&plan, &mut session, &signals);
    drop(signals);
    assert!(rx.iter().any(|ev| matches!(
        ev,
        Event::ItemCut {
            reason: "stack",
            ..
        }
    )));

    let spin_prog = Program {
        code: vec![Op::Jump(0)],
        funcs: vec![FuncMeta {
            name: Sym::EMPTY,
            entry: 0,
            arity: 1,
            locals: 1,
            const_lit: None,
            memo: false,
        }],
        pats: vec![Pat {
            elem: PatElem::Node(vec![PatHead::Kind(kind_file)], Vec::new()),
            locals: 1,
            caps: 1,
            root_slot: 0,
            up_depth: 0,
            expected_kinds: Some(vec![kind_file].into_boxed_slice()),
        }],
        consts: vec![Vals::new()],
        syms: Vec::new(),
        native_names: Vec::new(),
        phases: vec![Phase {
            name: "spin".to_owned(),
            walks: vec![set_files],
            exclusive: false,
            local: false,
            max_stage: 0,
            ..Default::default()
        }],
        passes: vec![vec![vec![Pass {
            name: "s".to_owned(),
            repeat: false,
            mounted: false,
            bottom_up: false,
            stage: 0,
            groups: vec![vec![PassCase { pat: 0, body: 0 }]],
            by_kind: FxHashMap::from_iter([(kind_file, vec![(0, 0)])]),
            any_kind: Vec::new(),
            kind_mask: kind_bit(kind_file),
        }]]],
        scope_sees: vec![vec![0]],
        scope_names: vec![String::new()],
        long_strings: Vec::new(),
        bits: Vec::new().into(),
        root: root_var,
        program_hash: [0x44; 16],
    };
    let spin_plan = bind(spin_prog, &[&TestMod]);
    let mut spin_session = Session::new(
        spin_plan.program.bits.clone(),
        &spin_plan.program.long_strings,
    );
    spin_session.cfg = Config {
        max_steps: 500,
        ..Config::default()
    };
    spin_session.put_tree(
        None,
        "s.txt",
        make_item_tree("s.txt", &[]),
        set_files,
        0,
        Fingerprint::of(b"s"),
    );
    let (signals2, rx2) = Signals::channel();
    run_pipeline(&spin_plan, &mut spin_session, &signals2);
    drop(signals2);
    assert!(rx2.iter().any(|ev| matches!(
        ev,
        Event::ItemCut {
            reason: "steps",
            ..
        }
    )));
}

#[test]
fn edge_kinds_and_phases_above_255_never_collide() {
    assert_eq!(std::mem::size_of::<DepKey>(), 32);

    let dir = tempfile::tempdir().unwrap();
    let prog_hash = 0xCAFE_008C_0001u64;
    let budget = MemoryBudget::default();
    let mut session =
        Session::open_or_create(dir.path(), Arc::default(), &[], prog_hash, budget).unwrap();

    let from = Loc::new(0, 1);
    let attr_loc = Loc::new(0, 100);
    let to_k44_p4 = Loc::new(0, 10);
    let to_k300_p4 = Loc::new(0, 20);
    let to_k44_p260 = Loc::new(0, 30);
    let to_k300_p260 = Loc::new(0, 40);

    let e_k44_p4 = Edge {
        phase: 4,
        kind: 44,
        from_kind: 0,
        from,
        to: to_k44_p4,
        attrs: smallvec![Val::Node(attr_loc)],
    };
    let e_k300_p4 = Edge {
        phase: 4,
        kind: 300,
        from_kind: 0,
        from,
        to: to_k300_p4,
        attrs: smallvec![Val::Node(attr_loc)],
    };
    let e_k44_p260 = Edge {
        phase: 260,
        kind: 44,
        from_kind: 0,
        from,
        to: to_k44_p260,
        attrs: smallvec![Val::Node(attr_loc)],
    };
    let e_k300_p260 = Edge {
        phase: 260,
        kind: 300,
        from_kind: 0,
        from,
        to: to_k300_p260,
        attrs: smallvec![Val::Node(attr_loc)],
    };

    assert_eq!(
        session
            .rel
            .commit_with(&mut session.store, &[(e_k44_p4, true)], false)
            .unwrap(),
        1
    );

    let v_k44_p4 = session.rel.version(DepKey::edge(4, from.tree, 44, 0, 0));
    assert!(v_k44_p4 > 0);
    assert_eq!(
        session.rel.version(DepKey::edge(4, from.tree, 300, 0, 0)),
        0
    );
    assert_eq!(
        session
            .rel
            .version(DepKey::edge(4, attr_loc.tree, 300, 1, 0)),
        0
    );

    assert_eq!(
        session
            .rel
            .commit_with(&mut session.store, &[(e_k300_p4, true)], false)
            .unwrap(),
        1
    );

    assert_eq!(
        session.rel.version(DepKey::edge(4, from.tree, 44, 0, 0)),
        v_k44_p4
    );
    let v_k300_p4 = session.rel.version(DepKey::edge(4, from.tree, 300, 0, 0));
    assert!(v_k300_p4 > 0);

    assert_eq!(
        session
            .rel
            .commit_with(
                &mut session.store,
                &[(e_k44_p260, true), (e_k300_p260, true)],
                false,
            )
            .unwrap(),
        2
    );

    assert_eq!(
        session.rel.version(DepKey::edge(4, from.tree, 44, 0, 0)),
        v_k44_p4
    );
    assert_eq!(
        session.rel.version(DepKey::edge(4, from.tree, 300, 0, 0)),
        v_k300_p4
    );
    assert!(session.rel.version(DepKey::edge(260, from.tree, 44, 0, 0)) > v_k44_p4);
    assert!(session.rel.version(DepKey::edge(260, from.tree, 300, 0, 0)) > v_k300_p4);

    let verify = |s: &Session| {
        let targets = |kind: u16, at: Loc, slot: usize, max_phase: u16| -> Vec<Loc> {
            let mut got: Vec<Loc> = s
                .rel
                .edges(&s.store, kind, at, slot, 0, max_phase)
                .into_iter()
                .map(|(to, _)| to)
                .collect();
            got.sort();
            got
        };
        assert_eq!(targets(44, from, 0, 4), vec![to_k44_p4]);
        assert_eq!(targets(300, from, 0, 4), vec![to_k300_p4]);
        assert_eq!(targets(44, from, 0, 260), vec![to_k44_p4, to_k44_p260]);
        assert_eq!(targets(300, from, 0, 260), vec![to_k300_p4, to_k300_p260]);
        assert_eq!(
            targets(300, from, 0, u16::MAX),
            vec![to_k300_p4, to_k300_p260]
        );
        assert_eq!(targets(44, attr_loc, 1, 4), vec![to_k44_p4]);
        assert_eq!(targets(300, attr_loc, 1, 4), vec![to_k300_p4]);
        assert_eq!(
            targets(300, attr_loc, 1, 260),
            vec![to_k300_p4, to_k300_p260]
        );
    };

    verify(&session);
    session.save(prog_hash, &Signals::noop()).unwrap();

    let reopened =
        Session::open_or_create(dir.path(), Arc::default(), &[], prog_hash, budget).unwrap();
    verify(&reopened);
    assert_eq!(
        reopened.rel.version(DepKey::edge(4, from.tree, 44, 0, 0)),
        v_k44_p4
    );
    assert_eq!(
        reopened.rel.version(DepKey::edge(4, from.tree, 300, 0, 0)),
        v_k300_p4
    );
}

#[test]
fn delete_prunes_rel_versions_and_slot_reuse_invalidates_dependents() {
    let set_files = Sym::from_str("files");
    let root_var = Sym::from_str("ROOT");
    let kind_file = Sym::from_str("file");
    let kind_item = Sym::from_str("item");
    let tag_seen = Sym::from_str("seen");

    let prog = Program {
        code: vec![
            Op::Load(0),
            Op::Native {
                id: 0,
                pos: 1,
                named: 0,
                names: 0,
            },
            Op::Ret,
            Op::Native {
                id: 1,
                pos: 0,
                named: 0,
                names: 0,
            },
            Op::Ret,
        ],
        funcs: vec![
            FuncMeta {
                name: Sym::EMPTY,
                entry: 0,
                arity: 1,
                locals: 1,
                const_lit: None,
                memo: false,
            },
            FuncMeta {
                name: Sym::EMPTY,
                entry: 3,
                arity: 1,
                locals: 1,
                const_lit: None,
                memo: false,
            },
        ],
        pats: vec![
            Pat {
                elem: PatElem::Node(vec![PatHead::Kind(kind_item)], Vec::new()),
                locals: 1,
                caps: 1,
                root_slot: 0,
                up_depth: 0,
                expected_kinds: Some(vec![kind_item].into_boxed_slice()),
            },
            Pat {
                elem: PatElem::Node(vec![PatHead::Kind(kind_file)], Vec::new()),
                locals: 1,
                caps: 1,
                root_slot: 0,
                up_depth: 0,
                expected_kinds: Some(vec![kind_file].into_boxed_slice()),
            },
        ],
        consts: vec![],
        syms: vec![],
        native_names: vec![Sym::from_str("tag_and_link"), Sym::from_str("read_peer")],
        phases: vec![
            Phase {
                name: "p0".to_owned(),
                walks: vec![set_files],
                exclusive: true,
                local: false,
                max_stage: 0,
                ..Default::default()
            },
            Phase {
                name: "p1".to_owned(),
                walks: vec![set_files],
                exclusive: false,
                local: false,
                max_stage: 0,
                ..Default::default()
            },
        ],
        passes: vec![vec![
            vec![Pass {
                name: "tag_link".to_owned(),
                repeat: false,
                mounted: false,
                bottom_up: false,
                stage: 0,
                groups: vec![vec![PassCase { pat: 0, body: 0 }]],
                by_kind: FxHashMap::from_iter([(kind_item, vec![(0, 0)])]),
                any_kind: Vec::new(),
                kind_mask: kind_bit(kind_item),
            }],
            vec![Pass {
                name: "peer".to_owned(),
                repeat: false,
                mounted: false,
                bottom_up: false,
                stage: 0,
                groups: vec![vec![PassCase { pat: 1, body: 1 }]],
                by_kind: FxHashMap::from_iter([(kind_file, vec![(0, 0)])]),
                any_kind: Vec::new(),
                kind_mask: kind_bit(kind_file),
            }],
        ]],
        scope_sees: vec![vec![0]],
        scope_names: vec![String::new()],
        long_strings: Vec::new(),
        bits: Vec::new().into(),
        root: root_var,
        program_hash: [0x8C; 16],
    };

    let plan = bind(prog, &[&TestMod]);
    let prog_hash = plan.program.program_hash_u64();
    let budget = MemoryBudget::default();
    let dir = tempfile::tempdir().unwrap();

    let mut session = Session::open_or_create(
        dir.path(),
        plan.program.bits.clone(),
        &plan.program.long_strings,
        prog_hash,
        budget,
    )
    .unwrap();
    let id_a = session.put_tree(
        None,
        "a.txt",
        make_item_tree("a.txt", &["alpha"]),
        set_files,
        0,
        Fingerprint::of(b"a1"),
    );
    let id_b = session.put_tree(
        None,
        "b.txt",
        make_item_tree("b.txt", &["other"]),
        set_files,
        0,
        Fingerprint::of(b"b1"),
    );
    assert_eq!(id_a, 0);
    assert_eq!(id_b, 1);

    run_pipeline(&plan, &mut session, &Signals::noop());
    assert_eq!(collect_output_text(&session), "alpha:1");
    assert!(!session.item_is_stale(1, id_b));

    let vers_before = session.rel.versions.len();
    let edge_vers_before = session.rel.edge_vers.len();
    let tree_ver_before = session.rel.version(DepKey::Tree(id_a));
    let tag_ver_before = session.rel.version(DepKey::Tag(id_a, tag_seen));
    let item_tag = tree_vm_next::session::kind_tag(kind_item);
    let edge_ver_before = session.rel.version(DepKey::edge(1, id_a, 0, 0, item_tag));
    assert!(tree_ver_before > 0);
    assert!(tag_ver_before > 0);
    assert!(edge_ver_before > 0);

    session.remove_tree(id_a);
    assert!(session.rel.versions.len() < vers_before);
    assert!(session.rel.edge_vers.len() < edge_vers_before);
    assert_eq!(session.rel.version(DepKey::Source(id_a)), 0);
    assert_eq!(session.rel.version(DepKey::Tree(id_a)), 0);
    assert_eq!(session.rel.version(DepKey::Tag(id_a, tag_seen)), 0);
    assert_eq!(
        session.rel.version(DepKey::edge(1, id_a, 0, 0, item_tag)),
        0
    );
    assert!(session.item_is_stale(1, id_b));

    session.save(prog_hash, &Signals::noop()).unwrap();
    let mut reopened = Session::open_or_create(
        dir.path(),
        plan.program.bits.clone(),
        &plan.program.long_strings,
        prog_hash,
        budget,
    )
    .unwrap();

    reopened.put_tree(
        Some(id_a),
        "a.txt",
        make_item_tree("a.txt", &["beta"]),
        set_files,
        0,
        Fingerprint::of(b"a2"),
    );
    assert!(reopened.rel.version(DepKey::Tree(id_a)) > tree_ver_before);
    assert!(reopened.item_is_stale(1, id_b));

    run_pipeline(&plan, &mut reopened, &Signals::noop());
    assert!(reopened.rel.version(DepKey::Tag(id_a, tag_seen)) > tag_ver_before);
    assert!(reopened.rel.version(DepKey::edge(1, id_a, 0, 0, item_tag)) > edge_ver_before);
    assert_eq!(collect_output_text(&reopened), "beta:1");

    let all_ids = FxHashSet::from_iter([id_a, id_b]);
    reopened.invalidate_trees(&all_ids);
    reopened.mark_removed_trees(&[id_a, id_b]);
    assert_eq!(reopened.rel.edge_vers.len(), 0);
    assert_eq!(reopened.rel.versions.len(), 1);
    assert!(reopened.rel.version(DepKey::Set(set_files, 0)) > 0);
}

#[test]
fn signals_profiling_vs_channel_telemetry() {
    let (plan, set_files) = build_pure_program();
    let dir = tempfile::tempdir().unwrap();
    let prog_hash = plan.program.program_hash_u64();

    let mut ch_session = Session::open_or_create(
        &dir.path().join("ch"),
        plan.program.bits.clone(),
        &plan.program.long_strings,
        prog_hash,
        MemoryBudget::default(),
    )
    .unwrap();
    ch_session.put_tree(
        None,
        "a.txt",
        make_item_tree("a.txt", &["keep_one"]),
        set_files,
        0,
        Fingerprint::of(b"a"),
    );
    let (ch_sig, ch_rx) = Signals::channel();
    run_pipeline(&plan, &mut ch_session, &ch_sig);
    drop(ch_sig);
    let ch_events: Vec<_> = ch_rx.iter().collect();
    assert!(
        ch_events
            .iter()
            .any(|e| matches!(e, Event::PhaseEnd { .. }))
    );
    assert!(
        !ch_events
            .iter()
            .any(|e| matches!(e, Event::PhaseProfile { .. } | Event::EvalSummary { .. }))
    );

    let mut prof_session = Session::open_or_create(
        &dir.path().join("prof"),
        plan.program.bits.clone(),
        &plan.program.long_strings,
        prog_hash,
        MemoryBudget::default(),
    )
    .unwrap();
    prof_session.put_tree(
        None,
        "a.txt",
        make_item_tree("a.txt", &["keep_one"]),
        set_files,
        0,
        Fingerprint::of(b"a"),
    );
    let (prof_sig, prof_rx) = Signals::profiling();
    assert!(prof_sig.is_profiling());
    run_pipeline(&plan, &mut prof_session, &prof_sig);
    prof_session.save(prog_hash, &prof_sig).unwrap();
    drop(prof_sig);
    let prof_events: Vec<_> = prof_rx.iter().collect();
    assert!(prof_events.iter().any(|e| matches!(
        e,
        Event::PhaseProfile { natives, caches, slow_items, .. }
        if !natives.is_empty() && caches.len() == 6 && !slow_items.is_empty()
    )));
    assert!(
        prof_events
            .iter()
            .any(|e| matches!(e, Event::SstOp(op) if op.op == "flush"))
    );
    assert!(
        prof_events
            .iter()
            .any(|e| matches!(e, Event::SstOp(op) if op.op == "manifest"))
    );
    let mem = prof_session.memory_snapshot();
    assert_eq!(mem.caches.len(), 6);
    assert_eq!(mem.trees, 1);
}

#[test]
fn write_kv_escapes_and_lazy_lookup_skips_empty_table_until_populated() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static KEY_CALLS: AtomicUsize = AtomicUsize::new(0);

    fn lazy_key_native(cx: &mut Cx<'_>, _args: &Args<'_>) -> Vals {
        KEY_CALLS.fetch_add(1, Ordering::SeqCst);
        Val::Str(cx.intern("hit")).one()
    }

    fn lazy_lookup_native(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
        let target = args.arg(0);
        let Some(pat) = args.arg(1).first().copied() else {
            return Vals::new();
        };
        let Some(key_fn) = args.arg(2).first().copied() else {
            return Vals::new();
        };
        let found = cx.lookup(&LookupSpec {
            site: 77,
            target,
            pat,
            by: None,
            key: LookupKey::Lazy(key_fn),
            stop: None,
            stop_kinds: &[],
        });
        Val::Int(found.len() as i64).one()
    }

    fn emit_kv_native(cx: &mut Cx<'_>, args: &Args<'_>) -> Vals {
        let keys = [
            cx.intern("shape"),
            cx.intern("empty"),
            cx.intern("stop"),
            cx.intern("zero"),
            cx.intern("esc"),
            cx.intern("hits"),
        ];
        cx.with_transient_strings(|cx| {
            let esc = cx.str_val("a\\b\tc\nd").unwrap();
            let vals = [
                Val::Str(cx.intern("rec")).one(),
                Val::Str(Sym::EMPTY).one(),
                Val::Stop.one(),
                Val::Int(0).one(),
                esc.one(),
                args.arg(0).iter().copied().collect(),
            ];
            cx.write_kv(&keys, &vals);
        });
        Val::Stop.one()
    }

    struct LazyMod;
    impl Module for LazyMod {
        fn name(&self) -> &'static str {
            "lazy_mod"
        }

        fn functions(&self) -> Vec<(&'static str, Native)> {
            vec![
                ("lazy_key", lazy_key_native),
                ("lazy_lookup", lazy_lookup_native),
                ("emit_kv", emit_kv_native),
            ]
        }
    }

    let set_files = Sym::from_str("files");
    let set_cfg = Sym::from_str("cfg");
    let k_root = Sym::from_str("file");
    let k_item = Sym::from_str("item");
    let root_sym = Sym::from_str("$ROOT");

    let pat_file = Pat {
        elem: PatElem::Node(vec![PatHead::Kind(k_root)], vec![]),
        expected_kinds: Some(vec![k_root].into_boxed_slice()),
        up_depth: 0,
        locals: 1,
        caps: 1,
        root_slot: 0,
    };
    let pat_item = Pat {
        elem: PatElem::Node(vec![PatHead::Kind(k_item)], vec![]),
        expected_kinds: Some(vec![k_item].into_boxed_slice()),
        up_depth: 0,
        locals: 1,
        caps: 0,
        root_slot: 0,
    };

    let program = Program {
        code: vec![
            Op::Native {
                id: 0,
                pos: 0,
                named: 0,
                names: 0,
            },
            Op::Ret,
            Op::Const(1),
            Op::BindPat { pat: 1, caps: 0 },
            Op::Closure { func: 0, caps: 0 },
            Op::Native {
                id: 1,
                pos: 3,
                named: 0,
                names: 0,
            },
            Op::Native {
                id: 2,
                pos: 1,
                named: 0,
                names: 0,
            },
            Op::Ret,
        ],
        funcs: vec![
            FuncMeta {
                name: Sym::from_str("key_fn"),
                entry: 0,
                arity: 0,
                locals: 0,
                const_lit: None,
                memo: false,
            },
            FuncMeta {
                name: Sym::from_str("run"),
                entry: 2,
                arity: 1,
                locals: 1,
                const_lit: None,
                memo: false,
            },
        ],
        consts: vec![Vals::new(), Val::Str(set_cfg).one()],
        pats: vec![pat_file, pat_item],
        phases: vec![Phase {
            name: "emit".into(),
            walks: vec![set_files],
            exclusive: false,
            local: false,
            max_stage: 0,
            ..Default::default()
        }],
        passes: vec![vec![vec![Pass {
            name: "emit_all".into(),
            repeat: false,
            mounted: false,
            bottom_up: false,
            stage: 0,
            groups: vec![vec![PassCase { pat: 0, body: 1 }]],
            by_kind: FxHashMap::from_iter([(k_root, vec![(0, 0)])]),
            any_kind: Vec::new(),
            kind_mask: kind_bit(k_root),
        }]]],
        scope_sees: vec![vec![0]],
        scope_names: vec!["all".into()],
        native_names: vec![
            Sym::from_str("lazy_key"),
            Sym::from_str("lazy_lookup"),
            Sym::from_str("emit_kv"),
        ],
        root: root_sym,
        ..Default::default()
    };
    let plan = bind(program, &[&LazyMod]);

    KEY_CALLS.store(0, Ordering::SeqCst);
    let mut session = Session::new(plan.program.bits.clone(), &plan.program.long_strings);
    session.put_tree(
        None,
        "a.txt",
        make_item_tree("a.txt", &[]),
        set_files,
        0,
        Fingerprint::of(b"a"),
    );
    let cfg_id = session.put_tree(
        None,
        "cfg.json",
        make_item_tree("cfg.json", &[]),
        set_cfg,
        0,
        Fingerprint::of(b"cfg0"),
    );

    run_pipeline(&plan, &mut session, &Signals::noop());
    assert_eq!(KEY_CALLS.load(Ordering::SeqCst), 0);
    let mut out = Vec::new();
    session
        .for_each_output(|_, _, bytes| {
            out.extend_from_slice(bytes);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        String::from_utf8(out).unwrap(),
        "shape=rec\tzero=0\tesc=a\\\\b\\tc\\nd\thits=0\n"
    );

    session.put_tree(
        Some(cfg_id),
        "cfg.json",
        make_item_tree("cfg.json", &["hit"]),
        set_cfg,
        0,
        Fingerprint::of(b"cfg1"),
    );

    run_pipeline(&plan, &mut session, &Signals::noop());
    assert!(KEY_CALLS.load(Ordering::SeqCst) > 0);
    let mut out2 = Vec::new();
    session
        .for_each_output(|_, _, bytes| {
            out2.extend_from_slice(bytes);
            Ok(())
        })
        .unwrap();
    assert_eq!(
        String::from_utf8(out2).unwrap(),
        "shape=rec\tzero=0\tesc=a\\\\b\\tc\\nd\thits=1\n"
    );
}
