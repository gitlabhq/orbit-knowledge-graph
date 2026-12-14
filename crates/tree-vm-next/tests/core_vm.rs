use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;

use rustc_hash::FxHashMap;
use tree_vm_next::base::symbols::{EMPTY, LABELLED, MOUNT_ROOT, NAMED, ROOT, SymbolTable, TRUE};
use tree_vm_next::base::val::{Loc, Val};
use tree_vm_next::ir::{
    Call, Case, Elem, Expr, Head, Item, Pass, Phase, PlanIr, Quant, Scope, Text,
};
use tree_vm_next::modules::bind;
use tree_vm_next::modules::core::Core;
use tree_vm_next::session::{Fingerprint, Session};
use tree_vm_next::sink::{Event, Sink, SinkConfig, identity_bytes};
use tree_vm_next::tree::{NAMED_FLAG, NodeSpec, Tree};
use tree_vm_next::vm::run::{run_phases, run_pipeline};

#[test]
fn symbols_concurrent_isolation_and_roundtrip() {
    let table_a = Arc::new(SymbolTable::new());
    let table_b = SymbolTable::new();

    assert_eq!(table_a.intern(""), EMPTY);
    assert_eq!(table_a.intern("named"), NAMED);
    assert_eq!(table_a.intern("labelled"), LABELLED);
    assert_eq!(table_a.intern("true"), TRUE);
    assert_eq!(table_a.intern("root"), ROOT);
    assert_eq!(table_a.intern("mount_root"), MOUNT_ROOT);

    let handles: Vec<_> = (0..8)
        .map(|tid| {
            let syms = table_a.clone();
            thread::spawn(move || {
                let mut ids = Vec::new();
                for i in 0..500 {
                    let s = format!("sym_{i}_shared_{}", i % 37);
                    let id = syms.intern(&s);
                    assert_eq!(syms.resolve(id), s);
                    ids.push((s, id));
                    let uniq = format!("thread_{tid}_item_{i}");
                    let uid = syms.intern(&uniq);
                    assert_eq!(syms.resolve(uid), uniq);
                }
                ids
            })
        })
        .collect();

    let all: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    for pair in all.windows(2) {
        assert_eq!(pair[0], pair[1]);
    }

    assert!(table_b.lookup("sym_0_shared_0").is_none());
    assert!(table_b.is_empty());
    for invalid in 6..SymbolTable::SHARDS as u32 {
        assert_eq!(table_a.resolve(invalid), "");
    }

    let cloned = table_a.clone();
    for (text, id) in &all[0] {
        assert_eq!(cloned.resolve(*id), text);
        assert_eq!(cloned.lookup(text), Some(*id));
    }

    let exported: Vec<_> = (0..SymbolTable::SHARDS)
        .map(|i| table_a.export_shard(i))
        .collect();
    let restored = SymbolTable::from_shards(exported).unwrap();
    for (text, id) in &all[0] {
        assert_eq!(restored.resolve(*id), text);
        assert_eq!(restored.lookup(text), Some(*id));
    }
}

#[test]
fn sink_modes_fixed_chunks_compression_and_backpressure() {
    let noop: Sink<Vec<u8>> = Sink::noop();
    assert!(noop.is_noop());
    noop.send(b"ignored".to_vec());
    assert!(noop.finish().unwrap().is_empty());

    let chunk_sizes = Arc::new(Mutex::new(Vec::new()));
    let chunk_sizes_cb = chunk_sizes.clone();
    let streaming = Sink::streaming(
        SinkConfig {
            chunk_bytes: 32,
            channel_cap: 4,
            compress: false,
            zstd_level: 3,
        },
        identity_bytes,
        move |chunk| {
            chunk_sizes_cb.lock().unwrap().push(chunk.len());
            Ok(())
        },
    );
    for i in 0..20 {
        streaming.send(format!("line_{i:02}\n").into_bytes());
    }
    streaming.finish().unwrap();
    let sizes = chunk_sizes.lock().unwrap();
    assert!(sizes.len() > 1);
    assert!(sizes.iter().all(|&len| len <= 32));
    assert_eq!(sizes.iter().sum::<usize>(), 20 * 8);

    let tmp_sink = Sink::to_tempfile(
        SinkConfig {
            chunk_bytes: 64,
            channel_cap: 4,
            compress: true,
            zstd_level: 3,
        },
        identity_bytes,
    )
    .unwrap();
    let mut expected = Vec::new();
    for i in 0..100 {
        let line = format!("row={i}\tvalue=hello_world_{i}\n");
        expected.extend_from_slice(line.as_bytes());
        tmp_sink.send(line.into_bytes());
    }
    let reader = tmp_sink.finish().unwrap();
    assert_eq!(reader.read_all().unwrap(), expected);
    assert_eq!(reader.read_all().unwrap(), expected);

    let dir = tempfile::tempdir().unwrap();
    let file_path = dir.path().join("out.zst");
    let file_sink = Sink::to_file(
        &file_path,
        SinkConfig {
            chunk_bytes: 48,
            channel_cap: 4,
            compress: true,
            zstd_level: 3,
        },
        identity_bytes,
    )
    .unwrap();
    file_sink.send(expected.clone());
    file_sink.finish().unwrap();
    let raw = std::fs::read(&file_path).unwrap();
    let decoded = zstd::stream::decode_all(raw.as_slice()).unwrap();
    assert_eq!(decoded, expected);

    let seen = Arc::new(AtomicUsize::new(0));
    let seen_cb = seen.clone();
    let bp = Arc::new(Sink::streaming(
        SinkConfig {
            chunk_bytes: 16,
            channel_cap: 2,
            compress: false,
            zstd_level: 3,
        },
        identity_bytes,
        move |chunk| {
            seen_cb.fetch_add(chunk.len(), Ordering::Relaxed);
            Ok(())
        },
    ));
    let senders: Vec<_> = (0..4)
        .map(|tid| {
            let s = bp.clone();
            thread::spawn(move || {
                for j in 0..50 {
                    s.send(format!("{tid}:{j}\n").into_bytes());
                }
            })
        })
        .collect();
    for h in senders {
        h.join().unwrap();
    }
    Arc::try_unwrap(bp).ok().unwrap().finish().unwrap();
    assert!(seen.load(Ordering::Relaxed) >= 4 * 50 * 4);
}

fn build_pure_ir_plan() -> (tree_vm_next::vm::BoundPlan, u32) {
    let symbols = SymbolTable::new();
    let set_files = symbols.intern("files");
    let root_var = symbols.intern("ROOT");
    let kind_file = symbols.intern("file");
    let kind_item = symbols.intern("item");
    let kind_tagged = symbols.intern("tagged");
    let emit_sym = symbols.intern("emit");
    let edge_sym = symbols.intern("edge");
    let edge_kind_sym = symbols.intern("refs");
    let tag_ok = symbols.intern("ok");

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
                Expr::Lit(Val::Sym(edge_kind_sym).one()),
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
        symbols,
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
        mount_kind: 0,
        matchers,
        program_hash: [0xAB; 16],
    };
    let bound = bind(plan_ir, &[&Core]);
    (bound, set_files)
}

fn make_item_tree(symbols: &SymbolTable, name: &str, items: &[&str]) -> Tree {
    let kind_file = symbols.intern("file");
    let kind_item = symbols.intern("item");
    let mut tree = Tree::new(
        1 + items.len(),
        NodeSpec {
            kind: kind_file,
            sym: symbols.intern(name),
            flags: NAMED_FLAG,
            ..Default::default()
        },
        name,
    );
    let root = tree.root;
    for &item in items {
        tree.add(
            root,
            NodeSpec {
                kind: kind_item,
                sym: symbols.intern(item),
                flags: NAMED_FLAG,
                ..Default::default()
            },
        );
    }
    tree
}

#[test]
fn pure_ir_execution_and_persist_roundtrip_resume_and_edit() {
    let (plan, set_files) = build_pure_ir_plan();
    let mount = |_: u32, _: &str, _: &str, _: &str, _: &SymbolTable| None;
    let dir = tempfile::tempdir().unwrap();
    let snap = dir.path().join("session.snap");

    let mut session = Session::new(&plan.ir.symbols, plan.ir.bits.clone());
    let tree_a = make_item_tree(&session.symbols, "a.txt", &["keep_alpha", "drop_beta"]);
    let tree_b = make_item_tree(&session.symbols, "b.txt", &["keep_gamma"]);
    let id_a = session.add_tree_with_print(tree_a, set_files, 0, Fingerprint::of(b"a1"));
    let id_b = session.add_tree_with_print(tree_b, set_files, 0, Fingerprint::of(b"b1"));

    let out0 = Sink::collect(identity_bytes);
    let events0: Sink<Event> = Sink::noop();
    run_phases(&plan, 0..1, &mut session, &mount, &out0, &events0);
    assert_eq!(session.completed_phase, 1);
    assert!(out0.finish().unwrap().is_empty());

    session.save(&snap, plan.ir.program_hash, true).unwrap();

    let listed = Session::read_file_list(&snap, plan.ir.program_hash).unwrap();
    assert_eq!(
        listed,
        vec![
            ("a.txt".to_owned(), Fingerprint::of(b"a1")),
            ("b.txt".to_owned(), Fingerprint::of(b"b1")),
        ]
    );

    let bad = Session::open(&snap, [0xCD; 16], &plan.ir.scope_kinds);
    assert!(bad.is_err());
    assert_eq!(bad.err().unwrap().kind(), io::ErrorKind::InvalidData);

    let mut resumed = Session::open(&snap, plan.ir.program_hash, &plan.ir.scope_kinds).unwrap();
    assert_ne!(resumed.id, session.id);
    assert_eq!(resumed.completed_phase, 1);
    assert!(!resumed.stale("a.txt", Fingerprint::of(b"a1")));
    assert!(resumed.stale("a.txt", Fingerprint::of(b"a2")));

    let out1 = Sink::collect(identity_bytes);
    let events1: Sink<Event> = Sink::noop();
    run_phases(&plan, 1..2, &mut resumed, &mount, &out1, &events1);
    assert_eq!(resumed.completed_phase, 2);
    let text1 = String::from_utf8(out1.finish().unwrap().read_all().unwrap()).unwrap();
    assert_eq!(text1, "keep_alphakeep_gamma");
    assert_eq!(resumed.rel.live_edges, 2);

    resumed.save(&snap, plan.ir.program_hash, true).unwrap();
    let mut reloaded = Session::open(&snap, plan.ir.program_hash, &plan.ir.scope_kinds).unwrap();
    assert_eq!(reloaded.rel.live_edges, 2);

    let updated_a = make_item_tree(&reloaded.symbols, "a.txt", &["keep_delta"]);
    reloaded.replace_tree_full(id_a, updated_a, set_files, 0, Fingerprint::of(b"a2"));
    assert_eq!(reloaded.completed_phase, 0);

    let out2 = Sink::collect(identity_bytes);
    let events2: Sink<Event> = Sink::noop();
    run_pipeline(&plan, &mut reloaded, &mount, &out2, &events2);
    let text2 = String::from_utf8(out2.finish().unwrap().read_all().unwrap()).unwrap();
    assert_eq!(text2, "keep_deltakeep_gamma");
    assert_eq!(reloaded.rel.live_edges, 2);

    reloaded.remove_tree(id_b);
    assert_eq!(reloaded.completed_phase, 0);
    assert!(reloaded.items[id_b as usize].tree.nodes.is_empty());
    assert!(reloaded.items[id_b as usize].tree.source.is_empty());
    assert_eq!(reloaded.items[id_b as usize].tree.name, "b.txt");
    reloaded.save(&snap, plan.ir.program_hash, true).unwrap();
    let after_rm_list = Session::read_file_list(&snap, plan.ir.program_hash).unwrap();
    assert_eq!(
        after_rm_list,
        vec![("a.txt".to_owned(), Fingerprint::of(b"a2"))]
    );
    let after_rm = Session::open(&snap, plan.ir.program_hash, &plan.ir.scope_kinds).unwrap();
    assert_eq!(after_rm.rel.live_edges, 1);

    let _ = Loc::new(0, 0);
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
        let key_vals: Vec<u32> = cx.arg(call, 2, env).iter().map(|&v| cx.symbol(v)).collect();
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

    let symbols = SymbolTable::new();
    let set_files = symbols.intern("files");
    let root_var = symbols.intern("ROOT");
    let kind_file = symbols.intern("file");
    let kind_item = symbols.intern("item");
    let emit_sym = symbols.intern("emit");
    let lookup_sym = symbols.intern("test_lookup");
    let target_sym = symbols.intern("shared_sym");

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
                    Expr::Lit(Val::Sym(set_files).one()),
                    Expr::Term(Arc::new(Elem::Node(
                        vec![Head::Kind(kind_item)],
                        Vec::new(),
                    ))),
                    Expr::Lit(Val::Sym(target_sym).one()),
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
        symbols,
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
        mount_kind: 0,
        matchers: Vec::new(),
        program_hash: [0x11; 16],
    };
    let plan = bind(plan_ir, &[&Core, &LookupMod]);
    let mount = |_: u32, _: &str, _: &str, _: &str, _: &SymbolTable| None;

    let mut session = Session::new(&plan.ir.symbols, plan.ir.bits.clone());
    let tree_count = 350usize;
    for i in 0..tree_count {
        let name = format!("f_{i}.txt");
        let tree = make_item_tree(&session.symbols, &name, &["shared_sym"]);
        session.add_tree_with_print(tree, set_files, 0, Fingerprint::of(name.as_bytes()));
    }

    let out = Sink::collect(identity_bytes);
    let events: Sink<Event> = Sink::noop();
    run_pipeline(&plan, &mut session, &mount, &out, &events);
    let text = String::from_utf8(out.finish().unwrap().read_all().unwrap()).unwrap();
    let expected = format!("{tree_count}").repeat(tree_count);
    assert_eq!(text, expected);

    let updated = make_item_tree(&session.symbols, "f_0.txt", &["other_sym"]);
    session.replace_tree_full(0, updated, set_files, 0, Fingerprint::of(b"updated"));
    let out2 = Sink::collect(identity_bytes);
    run_pipeline(&plan, &mut session, &mount, &out2, &events);
    let text2 = String::from_utf8(out2.finish().unwrap().read_all().unwrap()).unwrap();
    let expected2 = format!("{}", tree_count - 1).repeat(tree_count);
    assert_eq!(text2, expected2);
}
