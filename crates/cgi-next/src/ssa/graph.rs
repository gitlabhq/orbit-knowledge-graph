use rustc_hash::{FxHashMap, FxHashSet};
use smallvec::SmallVec;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct BlockId(pub u32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PhiId(u32);

/// What a variable holds: the value of a node, an opaque value a node declares, or a join.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Value {
    Of(u32),
    Opaque(u32),
    Undefined,
    Phi(PhiId),
}

#[derive(Default)]
pub struct SsaEngine {
    preds: Vec<SmallVec<[BlockId; 2]>>,
    phis: Vec<SmallVec<[Value; 2]>>,
    defs: FxHashMap<(u32, BlockId), Value>,
    cached: FxHashMap<(u32, BlockId), Value>,
}

impl SsaEngine {
    pub fn block(&mut self, preds: impl IntoIterator<Item = BlockId>) -> BlockId {
        let id = BlockId(u32::try_from(self.preds.len()).expect("block index exceeds u32"));
        self.preds.push(preds.into_iter().collect());
        id
    }

    pub fn add_pred(&mut self, block: BlockId, pred: BlockId) {
        self.preds[block.0 as usize].push(pred);
    }

    pub fn has(&self, variable: u32, block: BlockId) -> bool {
        self.defs.contains_key(&(variable, block))
    }

    pub fn write(&mut self, variable: u32, block: BlockId, value: Value) {
        self.defs.insert((variable, block), value);
        if self.cached.contains_key(&(variable, block)) {
            self.cached.clear();
        }
    }

    pub fn read(&mut self, variable: u32, at: BlockId) -> Value {
        let (mut cur, mut trail) = (at, SmallVec::<[BlockId; 8]>::new());
        let val = loop {
            if let Some(&value) = self
                .defs
                .get(&(variable, cur))
                .or_else(|| self.cached.get(&(variable, cur)))
            {
                break value;
            }
            trail.push(cur);
            match self.preds[cur.0 as usize].first() {
                Some(&pred) => cur = pred,
                None => break Value::Undefined,
            }
        };
        for b in trail {
            self.cached.insert((variable, b), val);
        }
        val
    }

    pub fn phi(&mut self, operands: impl IntoIterator<Item = Value>) -> Value {
        let id = PhiId(u32::try_from(self.phis.len()).expect("phi index exceeds u32"));
        self.phis.push(operands.into_iter().collect());
        Value::Phi(id)
    }

    pub fn add_operand(&mut self, phi: Value, value: Value) {
        if let Value::Phi(id) = phi {
            self.phis[id.0 as usize].push(value);
        }
    }

    pub fn operands(&self, phi: PhiId) -> &[Value] {
        &self.phis[phi.0 as usize]
    }

    /// The values `value` stands for, opening every phi that `kept` does not keep whole.
    pub fn leaves(&self, value: Value, kept: impl Fn(PhiId) -> bool) -> Vec<Value> {
        let mut pending = SmallVec::<[Value; 8]>::from_slice(&[value]);
        let mut visited = FxHashSet::default();
        let mut values = Vec::new();
        while let Some(value) = pending.pop() {
            if !visited.insert(value) {
                continue;
            }
            match value {
                Value::Phi(phi) if !kept(phi) => {
                    pending.extend(self.phis[phi.0 as usize].iter().rev().copied())
                }
                Value::Undefined => {}
                _ => values.push(value),
            }
        }
        values
    }
}
