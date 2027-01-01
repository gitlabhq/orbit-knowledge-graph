use rustc_hash::FxHashMap;
use smallvec::SmallVec;
use tempfile::tempdir;
use tree_vm_next::OutputSource;
use tree_vm_next::program::{
    EmitOp, FuncMeta, IndexSpec, NavOp, Op, Pass, PassCase, Pat, PatElem, PatHead, PatItem, Phase,
    Program, Quant,
};
use tree_vm_next::vm::{bind, run_pipeline};
use tree_vm_next::{Fingerprint, Loc, MemoryBudget, Session, Signals, Sym, Tree, Val, Vals};

fn sym(s: &str) -> Sym {
    Sym::from_str(s)
}

fn empty_program() -> Program {
    Program {
        consts: vec![Vals::new()],
        passes: vec![Vec::new()],
        scope_names: vec!["all".into()],
        scope_sees: vec![vec![0]],
        ..Program::default()
    }
}

fn make_tree(name: &str) -> Tree {
    let mut tree = Tree::new(4, sym("root"), Sym::EMPTY, 0, (0, name.len() as u32));
    tree.add(
        tree.root,
        sym("item"),
        Sym::EMPTY,
        sym(name),
        0,
        (0, name.len() as u32),
    );
    tree
}

fn open_session(dir: &std::path::Path, prog: &Program) -> Session {
    Session::open_or_create(
        dir,
        prog.bits.clone(),
        &prog.long_strings,
        prog.program_hash_u64(),
        MemoryBudget::default(),
    )
    .unwrap()
}

#[test]
fn pipeline_emits_escaped_kv_and_into_store_reads_outputs() {
    let dir = tempdir().unwrap();
    let mut prog = empty_program();
    prog.syms.extend([sym("name"), sym("val")]);
    prog.consts.push(Val::Str(sym("a\tb\nc\\d")).one());
    prog.pats.push(Pat {
        elem: PatElem::Node(vec![PatHead::Kind(sym("item"))], Vec::new()),
        locals: 1,
        caps: 0,
        root_slot: 0,
        up_depth: 0,
        expected_kinds: Some(vec![sym("item")].into_boxed_slice()),
        required_kinds: vec![sym("item")].into_boxed_slice(),
    });
    prog.funcs.push(FuncMeta {
        name: sym("emit_item"),
        entry: 0,
        len: 1,
        locals: 1,
        const_lit: None,
        flags: 0,
    });
    prog.code.extend([
        Op::Load(0),
        Op::Const(1),
        Op::Emit(EmitOp::Kv {
            keys_start: 0,
            count: 2,
        }),
        Op::Const(0),
        Op::Ret,
    ]);
    let mut by_kind: FxHashMap<Sym, Vec<(u16, u16)>> = FxHashMap::default();
    by_kind.insert(sym("item"), vec![(0, 0)]);
    prog.phases.push(Phase {
        name: "export".into(),
        walks: vec![sym("files")],
        ..Phase::default()
    });
    prog.passes[0].push(vec![Pass {
        name: "p".into(),
        repeat: false,
        mounted: false,
        bottom_up: false,
        stage: 0,
        groups: vec![vec![PassCase { pat: 0, body: 0 }]],
        by_kind,
        any_kind: Vec::new(),
        kind_mask: u32::MAX,
    }]);

    let plan = bind(prog, &[]).unwrap();
    let mut session = open_session(dir.path(), &plan.program);
    let id = session.put_tree(
        None,
        "f.txt",
        make_tree("hello"),
        sym("files"),
        0,
        Fingerprint::default(),
    );
    run_pipeline(&plan, &mut session, &Signals::noop());
    session
        .save(plan.program.program_hash_u64(), &Signals::noop())
        .unwrap();

    let exported = session.into_export();
    let mut rows = Vec::new();
    exported
        .for_each_output(|_, item_id, bytes| {
            rows.push((item_id, String::from_utf8_lossy(bytes).into_owned()));
            Ok(())
        })
        .unwrap();
    assert_eq!(
        rows,
        vec![(id, "name=hello\tval=a\\tb\\nc\\\\d\n".to_owned())]
    );
}

#[test]
fn tags_store_tracks_insert_get_and_clear() {
    let dir = tempdir().unwrap();
    let prog = empty_program();
    let loc = Loc::new(1, 2);
    let key = sym("fqn");
    {
        let mut session = open_session(dir.path(), &prog);
        assert_eq!(session.tag(loc, key), None);
        assert!(session.insert_tags(1, [(2, key, Val::Int(7))]));
        assert!(!session.insert_tags(1, [(2, key, Val::Int(7))]));
        assert_eq!(session.tag(loc, key), Some(Val::Int(7)));
        session
            .save(prog.program_hash_u64(), &Signals::noop())
            .unwrap();
    }
    let mut reopened = open_session(dir.path(), &prog);
    assert_eq!(reopened.tag(loc, key), Some(Val::Int(7)));
    reopened.clear_tree_tags(1);
    assert_eq!(reopened.tag(loc, key), None);
}

#[test]
fn incremental_update_invalidates_and_reemits_output() {
    let dir = tempdir().unwrap();
    let mut prog = empty_program();
    prog.syms.push(sym("v"));
    prog.pats.push(Pat {
        elem: PatElem::Node(
            vec![PatHead::Kind(sym("root"))],
            vec![PatItem {
                neg: false,
                field: None,
                elem: PatElem::Capture {
                    slot: 1,
                    test: Some((
                        false,
                        Box::new(PatElem::Node(vec![PatHead::Kind(sym("item"))], Vec::new())),
                    )),
                    rekind: None,
                },
                quant: Quant::One,
                has_root: false,
            }],
        ),
        locals: 2,
        caps: 0,
        root_slot: 0,
        up_depth: 0,
        expected_kinds: Some(vec![sym("root")].into_boxed_slice()),
        required_kinds: vec![sym("root"), sym("item")].into_boxed_slice(),
    });
    prog.indexes.push(IndexSpec {
        set: Some(sym("files")),
        scope: 0,
        pat: 0,
        by: None,
        stop: None,
        stop_kinds: SmallVec::new(),
        keyed: false,
        kind: 0,
        emit_scopes: Vec::new(),
        read_scopes: Vec::new(),
    });
    prog.funcs.push(FuncMeta {
        name: sym("emit_root"),
        entry: 0,
        len: 2,
        locals: 2,
        const_lit: None,
        flags: 0,
    });
    prog.code.extend([
        Op::Load(1),
        Op::Emit(EmitOp::Kv {
            keys_start: 0,
            count: 1,
        }),
        Op::Const(0),
        Op::Ret,
    ]);
    let mut by_kind: FxHashMap<Sym, Vec<(u16, u16)>> = FxHashMap::default();
    by_kind.insert(sym("root"), vec![(0, 0)]);
    prog.phases.push(Phase {
        name: "export".into(),
        walks: vec![sym("files")],
        ..Phase::default()
    });
    prog.passes[0].push(vec![Pass {
        name: "p".into(),
        repeat: false,
        mounted: false,
        bottom_up: false,
        stage: 0,
        groups: vec![vec![PassCase { pat: 0, body: 0 }]],
        by_kind,
        any_kind: Vec::new(),
        kind_mask: u32::MAX,
    }]);

    let plan = bind(prog, &[]).unwrap();
    let mut session = open_session(dir.path(), &plan.program);
    let id = session.put_tree(
        None,
        "a.txt",
        make_tree("v1"),
        sym("files"),
        0,
        Fingerprint::default(),
    );
    run_pipeline(&plan, &mut session, &Signals::noop());
    session
        .save(plan.program.program_hash_u64(), &Signals::noop())
        .unwrap();
    let mut out1 = Vec::new();
    session
        .for_each_output(|_, _, b| {
            out1.push(String::from_utf8_lossy(b).into_owned());
            Ok(())
        })
        .unwrap();
    assert_eq!(out1, vec!["v=v1\n"]);

    session.put_tree(
        Some(id),
        "a.txt",
        make_tree("v2"),
        sym("files"),
        0,
        Fingerprint::default(),
    );
    run_pipeline(&plan, &mut session, &Signals::noop());
    session
        .save(plan.program.program_hash_u64(), &Signals::noop())
        .unwrap();
    let exported = session.into_export();
    let mut out2 = Vec::new();
    exported
        .for_each_output(|_, _, b| {
            out2.push(String::from_utf8_lossy(b).into_owned());
            Ok(())
        })
        .unwrap();
    assert_eq!(out2, vec!["v=v2\n"]);
    let _ = NavOp::Root;
}
