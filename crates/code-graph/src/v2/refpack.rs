use crate::v2::dsl::engine::CollectedRef;
use crate::v2::types::ExpressionStep;
use crate::v2::types::ssa::{CallResult, ParseValue};
use orbit_utils::strings::{StrId, StringPool};
use smol_str::SmolStr;

const NO_CHAIN: u32 = u32::MAX;
const NO_ENCLOSING: u32 = u32::MAX;

#[derive(Debug)]
struct PackedRef {
    name: StrId,
    enclosing_def: u32,
    chain_start: u32,
    chain_len: u32,
    values_start: u32,
    values_len: u32,
}

#[derive(Debug, Clone, Copy)]
enum StepTag {
    Ident,
    Field,
    Call,
    New,
    This,
    Super,
}

#[derive(Debug)]
struct PackedStep {
    tag: StepTag,
    name: Option<StrId>,
}

#[derive(Debug, Clone, Copy)]
enum ValueTag {
    LocalDef,
    ImportRef,
    Type,
    CallResult,
    Opaque,
}

#[derive(Debug)]
struct PackedValue {
    tag: ValueTag,
    num: u32,
    name: Option<StrId>,
}

#[derive(Debug)]
struct PackedCallResult {
    chain_start: u32,
    chain_len: u32,
    values_start: u32,
    values_len: u32,
}

#[derive(Default)]
pub struct RefPack {
    strings: StringPool,
    refs: Vec<PackedRef>,
    steps: Vec<PackedStep>,
    values: Vec<PackedValue>,
    call_results: Vec<PackedCallResult>,
}

pub struct DecodedRef<'a> {
    pub name: &'a str,
    pub has_chain: bool,
    pub enclosing_def: Option<u32>,
}

impl RefPack {
    pub fn from_refs(refs: &[CollectedRef]) -> Self {
        let mut pack = RefPack {
            strings: StringPool::new(),
            refs: Vec::with_capacity(refs.len()),
            steps: Vec::new(),
            values: Vec::new(),
            call_results: Vec::new(),
        };

        for r in refs {
            let name = pack.strings.alloc(r.name.as_str());

            let (chain_start, chain_len) = match &r.chain {
                None => (NO_CHAIN, 0),
                Some(chain) => pack.push_chain(chain),
            };
            let (values_start, values_len) = pack.push_values(&r.reaching);
            pack.refs.push(PackedRef {
                name,
                enclosing_def: r.enclosing_def.unwrap_or(NO_ENCLOSING),
                chain_start,
                chain_len,
                values_start,
                values_len,
            });
        }

        pack.strings.shrink_to_arena();
        pack.steps.shrink_to_fit();
        pack.values.shrink_to_fit();
        pack.call_results.shrink_to_fit();
        pack
    }

    pub fn len(&self) -> usize {
        self.refs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.refs.is_empty()
    }

    pub fn decode(
        &self,
        idx: usize,
        chain_buf: &mut Vec<ExpressionStep>,
        values_buf: &mut Vec<ParseValue>,
    ) -> DecodedRef<'_> {
        let r = &self.refs[idx];

        chain_buf.clear();
        let has_chain = r.chain_start != NO_CHAIN;
        if has_chain {
            self.decode_chain(r.chain_start, r.chain_len, chain_buf);
        }
        values_buf.clear();
        self.decode_values(r.values_start, r.values_len, values_buf);

        DecodedRef {
            name: self.strings.get(r.name),
            has_chain,
            enclosing_def: (r.enclosing_def != NO_ENCLOSING).then_some(r.enclosing_def),
        }
    }

    pub fn set_reaching_type(&mut self, idx: usize, fqn: &str) {
        if idx >= self.refs.len() {
            return;
        }
        let name = Some(self.strings.alloc(fqn));
        let values_start = self.values.len() as u32;
        self.values.push(PackedValue {
            tag: ValueTag::Type,
            num: 0,
            name,
        });
        self.refs[idx].values_start = values_start;
        self.refs[idx].values_len = 1;
    }

    fn push_chain(&mut self, chain: &[ExpressionStep]) -> (u32, u32) {
        let start = self.steps.len() as u32;
        for step in chain {
            let (tag, ident) = match step {
                ExpressionStep::Ident(s) => (StepTag::Ident, Some(s)),
                ExpressionStep::Field(s) => (StepTag::Field, Some(s)),
                ExpressionStep::Call(s) => (StepTag::Call, Some(s)),
                ExpressionStep::New(s) => (StepTag::New, Some(s)),
                ExpressionStep::This => (StepTag::This, None),
                ExpressionStep::Super => (StepTag::Super, None),
            };
            let name = ident.map(|s| self.strings.alloc(s.as_str()));
            self.steps.push(PackedStep { tag, name });
        }
        (start, chain.len() as u32)
    }

    fn push_values(&mut self, values: &[ParseValue]) -> (u32, u32) {
        let mut nested = Vec::new();
        for value in values {
            if let ParseValue::CallResult(call) = value {
                let (chain_start, chain_len) = self.push_chain(&call.chain);
                let (values_start, values_len) = self.push_values(&call.base);
                self.call_results.push(PackedCallResult {
                    chain_start,
                    chain_len,
                    values_start,
                    values_len,
                });
                nested.push((self.call_results.len() - 1) as u32);
            }
        }
        let mut nested = nested.into_iter();
        let start = self.values.len() as u32;
        for v in values {
            let packed = match v {
                ParseValue::LocalDef(i) => PackedValue {
                    tag: ValueTag::LocalDef,
                    num: *i,
                    name: None,
                },
                ParseValue::ImportRef(i) => PackedValue {
                    tag: ValueTag::ImportRef,
                    num: *i,
                    name: None,
                },
                ParseValue::Type(s) => PackedValue {
                    tag: ValueTag::Type,
                    num: 0,
                    name: Some(self.strings.alloc(s.as_str())),
                },
                ParseValue::CallResult(_) => PackedValue {
                    tag: ValueTag::CallResult,
                    num: nested.next().unwrap_or(u32::MAX),
                    name: None,
                },
                ParseValue::Opaque => PackedValue {
                    tag: ValueTag::Opaque,
                    num: 0,
                    name: None,
                },
            };
            self.values.push(packed);
        }
        (start, values.len() as u32)
    }

    fn decode_chain(&self, start: u32, len: u32, out: &mut Vec<ExpressionStep>) {
        let start = start as usize;
        for step in &self.steps[start..start + len as usize] {
            out.push(match step.tag {
                StepTag::Ident => ExpressionStep::Ident(self.sym(step.name)),
                StepTag::Field => ExpressionStep::Field(self.sym(step.name)),
                StepTag::Call => ExpressionStep::Call(self.sym(step.name)),
                StepTag::New => ExpressionStep::New(self.sym(step.name)),
                StepTag::This => ExpressionStep::This,
                StepTag::Super => ExpressionStep::Super,
            });
        }
    }

    fn decode_values(&self, start: u32, len: u32, out: &mut Vec<ParseValue>) {
        let start = start as usize;
        for v in &self.values[start..start + len as usize] {
            out.push(match v.tag {
                ValueTag::LocalDef => ParseValue::LocalDef(v.num),
                ValueTag::ImportRef => ParseValue::ImportRef(v.num),
                ValueTag::Type => ParseValue::Type(self.sym(v.name)),
                ValueTag::CallResult => {
                    let Some(call) = self.call_results.get(v.num as usize) else {
                        out.push(ParseValue::Opaque);
                        continue;
                    };
                    let mut chain = Vec::new();
                    self.decode_chain(call.chain_start, call.chain_len, &mut chain);
                    let mut base = Vec::new();
                    self.decode_values(call.values_start, call.values_len, &mut base);
                    ParseValue::CallResult(Box::new(CallResult { chain, base }))
                }
                ValueTag::Opaque => ParseValue::Opaque,
            });
        }
    }

    fn sym(&self, name: Option<StrId>) -> SmolStr {
        name.map_or_else(SmolStr::default, |id| SmolStr::from(self.strings.get(id)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_all(pack: &RefPack) -> Vec<CollectedRef> {
        let mut chain_buf = Vec::new();
        let mut values_buf = Vec::new();
        (0..pack.len())
            .map(|i| {
                let d = pack.decode(i, &mut chain_buf, &mut values_buf);
                CollectedRef {
                    name: SmolStr::from(d.name),
                    chain: d.has_chain.then(|| chain_buf.clone()),
                    reaching: values_buf.clone(),
                    enclosing_def: d.enclosing_def,
                }
            })
            .collect()
    }

    fn eq_refs(a: &CollectedRef, b: &CollectedRef) -> bool {
        a.name == b.name
            && a.chain == b.chain
            && a.reaching == b.reaching
            && a.enclosing_def == b.enclosing_def
    }

    #[test]
    fn roundtrip_all_variants() {
        let long = "a_very_long_identifier_exceeding_smolstr_inline_capacity";
        let refs = vec![
            CollectedRef {
                name: SmolStr::from("plain"),
                chain: None,
                reaching: vec![],
                enclosing_def: None,
            },
            CollectedRef {
                name: SmolStr::from(long),
                chain: Some(vec![
                    ExpressionStep::Ident(SmolStr::from("base")),
                    ExpressionStep::Field(SmolStr::from("field")),
                    ExpressionStep::Call(SmolStr::from(long)),
                    ExpressionStep::New(SmolStr::from("Ctor")),
                    ExpressionStep::This,
                    ExpressionStep::Super,
                ]),
                reaching: vec![
                    ParseValue::LocalDef(7),
                    ParseValue::ImportRef(3),
                    ParseValue::Type(SmolStr::from("com.example.Foo")),
                    ParseValue::Opaque,
                    ParseValue::CallResult(Box::new(CallResult {
                        chain: vec![
                            ExpressionStep::Ident(SmolStr::from("cmdutils")),
                            ExpressionStep::Call(SmolStr::from("ParseAssignees")),
                        ],
                        base: vec![ParseValue::ImportRef(3)],
                    })),
                ],
                enclosing_def: Some(42),
            },
            CollectedRef {
                name: SmolStr::from("empty_chain"),
                chain: Some(vec![]),
                reaching: vec![ParseValue::Opaque],
                enclosing_def: Some(0),
            },
        ];

        let pack = RefPack::from_refs(&refs);
        let decoded = decode_all(&pack);

        assert_eq!(decoded.len(), refs.len());
        for (a, b) in refs.iter().zip(&decoded) {
            assert!(eq_refs(a, b), "mismatch: {:?} vs {:?}", a.name, b.name);
        }
    }

    #[test]
    fn dedup_shares_arena_bytes() {
        let refs: Vec<CollectedRef> = (0..100)
            .map(|_| CollectedRef {
                name: SmolStr::from("repeated_name"),
                chain: Some(vec![ExpressionStep::Field(SmolStr::from("repeated_name"))]),
                reaching: vec![],
                enclosing_def: None,
            })
            .collect();
        let pack = RefPack::from_refs(&refs);
        assert_eq!(pack.strings.len(), 1);
    }

    #[test]
    fn set_reaching_type_replaces_values() {
        let refs = vec![CollectedRef {
            name: SmolStr::from("x"),
            chain: None,
            reaching: vec![ParseValue::LocalDef(1), ParseValue::Opaque],
            enclosing_def: None,
        }];
        let mut pack = RefPack::from_refs(&refs);
        pack.set_reaching_type(0, "pkg.Alias");
        pack.set_reaching_type(99, "ignored");

        let decoded = decode_all(&pack);
        assert_eq!(
            decoded[0].reaching,
            vec![ParseValue::Type(SmolStr::from("pkg.Alias"))]
        );
    }

    #[test]
    fn empty_pack() {
        let pack = RefPack::from_refs(&[]);
        assert!(pack.is_empty());
        assert_eq!(pack.len(), 0);
    }
}
