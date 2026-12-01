use smallvec::SmallVec;

use super::*;
use crate::Error;
use crate::Id;
use crate::intern::Symbols;
use crate::tree::{Node, Tree};

fn no_data(_: &str) -> Option<Vec<String>> {
    None
}

fn parse_pattern(
    src: &str,
    slots: &mut Slots,
    symbols: &Symbols,
    data: Data,
) -> Result<Pat, Error> {
    let line = crate::syntax::rule(src)?;
    let spec = line.pattern.ok_or_else(|| Error("no pattern".into()))?;
    pattern(&spec, slots, symbols, data)
}

/// An expression on a capture, as `$X|f|g`.
fn show(e: &crate::spec::Expr) -> String {
    use crate::spec::Expr;
    match e {
        Expr::Capture(name, _) => format!("${name}"),
        Expr::Call(call) => match &call.piped {
            Some(piped) => format!("{}|{}", show(piped), call.name),
            None => call.name.clone(),
        },
        other => format!("{other:?}"),
    }
}

fn parse_template<T>(
    src: &str,
    slots: &Slots,
    symbols: &Symbols,
    text: &mut dyn FnMut(String) -> Result<T, Error>,
) -> Result<Tpl<T>, Error> {
    let spec = crate::syntax::template_of(src)?;
    template(&spec, slots, symbols, &Default::default(), &mut |e| {
        text(show(e))
    })
}

fn pat(symbols: &Symbols, src: &str) -> (Pat, Slots) {
    let mut slots = Slots::new();
    let data = |name: &str| match name {
        "loops" => Some(vec!["for_statement".into(), "while_statement".into()]),
        "names" => Some(vec!["a".into(), "b".into()]),
        "idents" => Some(vec!["identifier".into()]),
        _ => None,
    };
    let p = parse_pattern(src, &mut slots, symbols, &data).unwrap_or_else(|e| panic!("{e}"));
    (p, slots)
}

fn tpl(symbols: &Symbols, slots: &Slots, src: &str) -> Tpl<String> {
    parse_template(src, slots, symbols, &mut Ok).unwrap_or_else(|e| panic!("{e}"))
}

fn caps(slots: &Slots) -> Vec<Cap> {
    (0..slots.len()).map(|_| SmallVec::new()).collect()
}

struct T {
    symbols: Symbols,
    tree: Tree<crate::tree::Building>,
}

impl T {
    fn new(kind: &str) -> Self {
        let symbols = Symbols::default();
        let tree = Tree::new(Node {
            kind: symbols.intern_kind(kind),
            named: true,
            ..Default::default()
        });
        Self { symbols, tree }
    }

    fn root(&self) -> Id<Node> {
        self.tree.root
    }

    fn add(&mut self, parent: Id<Node>, kind: &str, text: &str) -> Id<Node> {
        self.add_field(parent, "", kind, text)
    }

    fn add_field(&mut self, parent: Id<Node>, field: &str, kind: &str, text: &str) -> Id<Node> {
        let node = Node {
            kind: self.symbols.intern_kind(kind.trim_matches('"')),
            field: if field.is_empty() {
                0
            } else {
                self.symbols.intern_field(field)
            },
            sym: if text.is_empty() {
                0
            } else {
                self.symbols.syms.intern(text)
            },
            named: !kind.starts_with('"'),
            ..Default::default()
        };
        self.tree.append(parent, node)
    }

    fn matches(&self, src: &str, at: Id<Node>) -> Option<Vec<Nodes>> {
        let (p, slots) = pat(&self.symbols, src);
        self.matched(at, None, &p, &slots)
    }

    fn matched(
        &self,
        at: Id<Node>,
        anchor: Option<Id<Node>>,
        p: &Pat,
        slots: &Slots,
    ) -> Option<Vec<Nodes>> {
        let mut c = caps(slots);
        let anchor = anchor.map(|a| self.tree.cursor(a));
        matches(self.tree.cursor(at), &self.symbols, anchor, p, &mut c, &[]).then(|| {
            c.iter()
                .map(|cap| cap.iter().map(|l| l.node).collect())
                .collect()
        })
    }

    fn show(&self, id: Id<Node>) -> String {
        let n = self.tree.node(id);
        let mut out = format!("({}", self.symbols.kind_name(n.kind));
        if n.sym != 0 {
            out += &format!(" {:?}", self.symbols.syms.resolve(n.sym));
        }
        for kid in self.tree.cursor(id).children().map(|c| c.index()) {
            out += " ";
            out += &self.show(kid);
        }
        out + ")"
    }

    fn build(&mut self, tpl: &Tpl<String>, caps: &[Nodes], mv: Option<Id<Node>>) -> Vec<String> {
        let holder = self.tree.new_node(Node::default());
        let symbols = &self.symbols;
        let built = build(
            &mut self.tree,
            symbols,
            holder,
            tpl,
            caps,
            mv,
            &mut |index, expr| {
                assert!(std::ptr::eq(tpl.texts()[index], expr));
                symbols.syms.intern(&format!("<{expr}>"))
            },
        );
        built.iter().map(|&id| self.show(id)).collect()
    }
}

#[test]
fn node_kind_text_and_fields() {
    let mut t = T::new("call");
    let r = t.root();
    let m = t.add_field(r, "method", "identifier", "send");
    t.add_field(r, "arguments", "argument_list", "");
    assert!(
        t.matches(r#"(call method: (identifier "send"))"#, r)
            .is_some()
    );
    assert!(
        t.matches(r#"(call method: (identifier "^se"))"#, r)
            .is_some()
    );
    assert!(
        t.matches(r#"(call method: (identifier "/^(send|public_send)$/"))"#, r)
            .is_some()
    );
    assert!(
        t.matches(r#"(call method: (identifier "other"))"#, r)
            .is_none()
    );
    assert!(t.matches(r#"(call arguments: (identifier))"#, r).is_none());
    assert!(t.matches("(call receiver: $R)", r).is_none());
    let c = t.matches("(call receiver:? $R method: $M)", r).unwrap();
    assert!(c[1].is_empty());
    assert_eq!(c[2].as_slice(), [m]);
    assert_eq!(c[0].as_slice(), [r]);
    assert!(t.matches("(_ (_))", r).is_some());
    assert!(t.matches(r#"("call")"#, r).is_some());
}

#[test]
fn data_lists_as_kinds_text_and_filters() {
    let mut t = T::new("while_statement");
    let r = t.root();
    let a = t.add(r, "identifier", "a");
    t.add(r, "identifier", "c");
    assert!(t.matches("(%loops (identifier %names))", r).is_some());
    let (p, slots) = pat(&t.symbols, "(%loops $$$X:!%loops)");
    let c = t.matched(r, None, &p, &slots).unwrap();
    assert_eq!(c[1].len(), 2);
    assert!(slots.filter(1).negate);
    assert!(anchor(&p).is_none());
    let (_, kinds) = anchor_kinds(&p).unwrap();
    assert!(kinds.admits(t.symbols.intern_kind("for_statement")));
    let c = t.matches("(%loops $X:%idents)", r).unwrap();
    assert_eq!(c[1].as_slice(), [a]);
    let mut slots = Slots::new();
    let err = parse_pattern("(%nope)", &mut slots, &t.symbols, &no_data)
        .err()
        .unwrap();
    assert!(err.0.contains("unknown data %nope"), "{err}");
}

#[test]
fn variadics_stop_at_the_next_positional_element_and_filter() {
    let mut t = T::new("block");
    let r = t.root();
    let x = t.add(r, "expr", "x");
    let semi = t.add(r, "\";\"", "");
    let y = t.add(r, "expr", "y");
    let ret = t.add(r, "return", "");
    let c = t.matches("(block $$$B (return))", r).unwrap();
    assert_eq!(c[1].as_slice(), [x, semi, y]);
    let c = t
        .matches("(block $$$B:expr !(missing) $R:return)", r)
        .unwrap();
    assert_eq!(c[1].as_slice(), [x, y]);
    assert_eq!(c[2].as_slice(), [ret]);
    let c = t.matches("(block $$$B:!expr)", r).unwrap();
    assert_eq!(c[1].as_slice(), [semi, ret]);
    let c = t.matches("(block $$$B:_*_named)", r).unwrap();
    assert_eq!(c[1].as_slice(), [x, y, ret]);
    let c = t.matches(r#"(block $$$A (expr "y") $$$B)"#, r).unwrap();
    assert_eq!(c[1].as_slice(), [x, semi]);
    assert_eq!(c[2].as_slice(), [ret]);
    let (_, slots) = pat(&t.symbols, "(block $$$B:expr|return)");
    assert_eq!(slots.filter(1).kinds.len(), 2);
}

#[test]
fn negation_descendant_guard_and_optional() {
    let mut t = T::new("binding");
    let r = t.root();
    let rhs = t.add_field(r, "value", "rhs", "");
    let call = t.add(rhs, "call", "");
    t.add(call, "identifier", "f");
    assert!(t.matches("(binding !(declaration))", r).is_some());
    assert!(t.matches("(binding !(rhs))", r).is_none());
    assert!(t.matches("(binding receiver: !$R)", r).is_some());
    assert!(t.matches("(binding value: !$R)", r).is_none());
    assert!(t.matches(r#"(binding **/(identifier "f"))"#, r).is_some());
    assert!(t.matches(r#"(binding **/(identifier "g"))"#, r).is_none());
    let c = t.matches("(binding $V:(rhs $C:call))", r).unwrap();
    assert_eq!(c[1].as_slice(), [rhs]);
    assert_eq!(c[2].as_slice(), [call]);
    let c = t.matches("(binding $D?:declaration $V:rhs)", r).unwrap();
    assert!(c[1].is_empty());
    assert_eq!(c[2].as_slice(), [rhs]);
    let c = t
        .matches("(binding value:? (rhs $C:declaration) $V)", r)
        .unwrap();
    assert!(c[1].is_empty(), "a missed optional clears its captures");
    assert_eq!(c[2].as_slice(), [rhs]);
}

#[test]
fn anchored_patterns_pin_root() {
    let mut t = T::new("__def");
    let r = t.root();
    t.add(r, "__defname", "f");
    let d1 = t.add(r, "__decorator", "a");
    let d2 = t.add(r, "__decorator", "b");
    let (p, slots) = pat(&t.symbols, "$D:(__def $ROOT:__decorator)");
    let kind = t.symbols.intern_kind("__decorator");
    assert_eq!(anchor(&p), Some((1, kind)));
    let c = t.matched(r, Some(d2), &p, &slots).unwrap();
    assert_eq!(c[0].as_slice(), [d2]);
    assert_eq!(c[1].as_slice(), [r]);
    let c = t.matched(r, Some(d1), &p, &slots).unwrap();
    assert_eq!(c[0].as_slice(), [d1]);
    assert!(t.matched(d1, Some(d1), &p, &slots).is_none());
    let (p, _) = pat(&t.symbols, "(__destructure $ROOT:(__binding))");
    assert_eq!(anchor(&p), Some((1, t.symbols.intern_kind("__binding"))));
    let (p, _) = pat(&t.symbols, "(__call $C)");
    assert_eq!(anchor(&p), Some((0, t.symbols.intern_kind("__call"))));
}

/// The shape tree-sitter gives `class A(B, C):\n    x = 1\n`.
#[test]
fn matches_a_python_shaped_tree() {
    let mut t = T::new("module");
    let r = t.root();
    let class = t.add(r, "class_definition", "");
    t.add_field(class, "name", "identifier", "A");
    let supers = t.add_field(class, "superclasses", "argument_list", "");
    t.add(supers, "\"(\"", "");
    t.add(supers, "identifier", "B");
    t.add(supers, "\",\"", "");
    t.add(supers, "identifier", "C");
    t.add(supers, "\")\"", "");
    let body = t.add_field(class, "body", "block", "");
    let statement = t.add(body, "expression_statement", "");
    let assignment = t.add(statement, "assignment", "");
    t.add_field(assignment, "left", "identifier", "x");
    t.add_field(assignment, "right", "integer", "1");
    let c = t
        .matches(
            "(class_definition name: $N superclasses: (argument_list $$$S:identifier) body: $B)",
            class,
        )
        .expect("the class matches");
    assert_eq!(t.tree.text(c[1][0], &t.symbols), "A");
    let names: Vec<_> = c[2].iter().map(|&s| t.tree.text(s, &t.symbols)).collect();
    assert_eq!(names, ["B", "C"]);
    assert!(
        t.matches(
            r#"(class_definition name: (identifier "A") **/(integer "1"))"#,
            class
        )
        .is_some()
    );
}

#[test]
fn templates_build_text_fields_and_labels() {
    let mut t = T::new("call");
    let r = t.root();
    let m = t.add_field(r, "method", "identifier", "send");
    let a = t.add(r, "arg", "1");
    let (p, slots) = pat(&t.symbols, "(call method: $M $A $E?:missing)");
    let c = t.matched(r, None, &p, &slots).unwrap();
    let tp = tpl(
        &t.symbols,
        &slots,
        r#"(__call (__callee @$M|strip("::")|replace("::", "/") $M) "x" (__args $A))"#,
    );
    assert!(
        matches!(&tp, Tpl::Node { kids, .. } if matches!(&kids[0], Tpl::Node { labelled: true, .. }))
    );
    let built = t.build(&tp, &c, None);
    assert_eq!(
        built,
        [r#"(__call "x" (__callee "<$M|strip|replace>" (identifier "send")) (__args (arg "1")))"#]
    );
    assert_eq!(t.tree.parent(m), Some(r), "no move without mv");
    assert_eq!(t.tree.parent(a), Some(r));
    let tp = tpl(
        &t.symbols,
        &slots,
        r#"(x @$M | f(" ) ") (y? @$ROOT) (z? $E) (w? @$E $A))"#,
    );
    let built = t.build(&tp, &c, None);
    assert_eq!(built, [r#"(x "<$M|f>" (y "<$ROOT>"))"#]);
}

#[test]
fn templates_move_once_used_captures_and_copy_the_rest() {
    let setup = |src: &str| {
        let mut t = T::new("file");
        let target = t.add(t.root(), "def", "");
        let name = t.add(target, "identifier", "f");
        let body = t.add(target, "block", "");
        t.add(body, "stmt", "s");
        let (p, slots) = pat(&t.symbols, "(def $N $B:(block $S))");
        let c = t.matched(target, None, &p, &slots).unwrap();
        let tp = tpl(&t.symbols, &slots, src);
        let built = t.build(&tp, &c, Some(target));
        let parent = |id: Id<Node>| t.tree.parent(id) == Some(target);
        (built, parent(name), parent(body))
    };
    let (built, name_stays, body_stays) = setup("(__def $N $N (__body $B))");
    assert_eq!(
        built,
        [r#"(__def (identifier "f") (identifier "f") (__body (block (stmt "s"))))"#]
    );
    assert!(name_stays, "used twice: copied");
    assert!(!body_stays, "used once: moved");
    let (built, _, body_stays) = setup("(__def $S $B)");
    assert_eq!(built, [r#"(__def (stmt "s") (block (stmt "s")))"#]);
    assert!(body_stays, "a capture around another capture is copied");
    let (built, name_stays, body_stays) = setup("(__def $B $ROOT)");
    assert_eq!(
        built,
        [r#"(__def (block (stmt "s")) (def (identifier "f") (block (stmt "s"))))"#]
    );
    assert!(
        name_stays && body_stays,
        "captures inside a used target are copied"
    );
}

#[test]
fn templates_rekind_leaf_and_spread() {
    let mut t = T::new("class");
    let r = t.root();
    t.add(r, "identifier", "A");
    let sup = t.add(r, "superclass", "B");
    t.add(sup, "punct", "(");
    t.add(r, "\",\"", "");
    t.add(r, "superclass", "C");
    t.add(r, "body", "");
    let (p, slots) = pat(&t.symbols, "(class $N $$$S:superclass|\",\" $B:body)");
    let c = t.matched(r, None, &p, &slots).unwrap();
    let tp = tpl(
        &t.symbols,
        &slots,
        "(__def $$$S:superclass=>__supertype @$N->__defname)",
    );
    assert_eq!(
        t.build(&tp, &c, None),
        [r#"(__def (__supertype "B") (__supertype "C") (__defname "A"))"#]
    );
    let tp = tpl(&t.symbols, &slots, "(__def $$$S:_*_named->__supertype)");
    assert_eq!(
        t.build(&tp, &c, None),
        [r#"(__def (__supertype "B" (punct "(")) (__supertype "C"))"#]
    );
    let tp = tpl(&t.symbols, &slots, "$B { (__scope) $N }");
    assert_eq!(
        t.build(&tp, &c, None),
        [r#"(body (__scope) (identifier "A"))"#]
    );
    let tp = tpl(&t.symbols, &slots, "$$$S");
    assert_eq!(t.build(&tp, &c, None).len(), 3);
}

#[test]
fn malformed_sources_are_errors() {
    let symbols = Symbols::default();
    let bad_pat = |src: &str| {
        parse_pattern(src, &mut Slots::new(), &symbols, &no_data)
            .err()
            .unwrap_or_else(|| panic!("{src:?} parsed"))
            .0
    };
    assert!(bad_pat("(a").contains("unclosed `(`"));
    assert!(bad_pat("(a) b").contains("expected the end"));
    assert!(bad_pat(r#"(a "x)"#).contains("closing quote"));
    assert!(bad_pat("(a b)").contains("at 4: expected `:`"));
    assert!(bad_pat("(a f:? !$X)").contains("optional"));
    assert!(bad_pat(r#"(a "/(/")"#).contains("regex"));
    assert!(bad_pat("!(a)").contains("starts with a node"));
    let mut slots = Slots::new();
    slots.slot("A");
    let bad_tpl = |src: &str| {
        parse_template(src, &slots, &symbols, &mut |_| Ok(()))
            .err()
            .unwrap_or_else(|| panic!("{src:?} parsed"))
            .0
    };
    assert!(bad_tpl("(a @$Z)").contains("at 3: unknown capture $Z"));
    assert!(bad_tpl(r#"(a "x" @$A)"#).contains("at 0: a node has one text"));
    assert!(bad_tpl("(a @$A|f(\"x\")").contains("unclosed `(`"));
    assert!(bad_tpl("(a @$A|f(x").contains("unclosed `(`"));
    assert!(bad_tpl("(a @$A|)").contains("expected a function"));
    assert!(bad_tpl("$A=>k").contains("variadic"));
    assert!(bad_tpl("(a $$$A:%x)").contains("data is not available"));
    let err = parse_template("(a @$A|bad)", &slots, &symbols, &mut |s| {
        Err::<(), _>(Error(format!("rejected {s}")))
    });
    assert_eq!(err.err().unwrap().0, "rejected $A|bad");
}

#[test]
fn template_texts_are_indexed_in_source_order() {
    let symbols = Symbols::default();
    let mut slots = Slots::new();
    slots.slot("A");
    let tp = tpl(
        &symbols,
        &slots,
        "(a (b @$A|f) $A { (c @$ROOT) } (d \"x\" (e @$A)))",
    );
    assert_eq!(tp.texts(), ["$A|f", "$ROOT", "$A"]);
}
