use std::io;
use std::path::Path;

use rkyv::rancor::BoxedError;
use rkyv::util::AlignedVec;

use crate::exec::res::{Edges, Inputs, Trees};
use crate::exec::{Engine, Failure};
use crate::tree::edge::EdgeKind;
use crate::tree::symbols::Vocab;
use crate::tree::value::{Loc, Val};
use crate::tree::{Node, Slot, Trees as View, split, tree_id};

#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct Fingerprint(pub [u8; 20]);

impl Fingerprint {
    pub fn of(bytes: &[u8]) -> Self {
        let mut out = [0; 20];
        out[..16].copy_from_slice(&twox_hash::XxHash3_128::oneshot(bytes).to_le_bytes());
        Self(out)
    }
}

/// What a run keeps for the next: the trees, the edges their slots own, and the inputs seen.
#[derive(Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct Session {
    pub(crate) trees: Trees,
    pub(crate) edges: Edges,
    pub(crate) inputs: Inputs,
}

pub struct Link<'a> {
    pub kind: EdgeKind,
    pub from: Node<'a>,
    pub to: Node<'a>,
    attrs: [u32; crate::tree::EDGE_ATTRIBUTES],
}

pub enum Attr<'a> {
    Node(Node<'a>),
    Sym(u32),
}

impl<'a> Link<'a> {
    pub fn attrs(&self, vocab: Vocab<'a>) -> Vec<(&'a str, Attr<'a>)> {
        (vocab.edge_attributes().enumerate())
            .filter_map(|(slot, (name, node))| {
                let v = self.attrs[slot].checked_sub(1)?;
                Some(match node {
                    true => (name, Attr::Node(self.from.jump_in(v))),
                    false => (name, Attr::Sym(v)),
                })
            })
            .collect()
    }
}

impl Session {
    pub fn is_empty(&self) -> bool {
        self.inputs().next().is_none()
    }

    pub fn tree_names(&self) -> impl Iterator<Item = &str> {
        self.inputs()
            .flat_map(|(_, slot)| slot.trees.iter().map(|tree| tree.name.as_str()))
    }

    pub fn nodes(&self) -> impl Iterator<Item = Node<'_>> {
        self.inputs().flat_map(|(s, slot)| roots(s, slot))
    }

    pub fn resolve(&self, at: Loc) -> Node<'_> {
        let (s, k) = split(at.ti);
        let slot = self.trees.slots[s as usize].as_ref().expect("a live slot");
        Node::new(View::One(&slot.trees[k]), at.ti, at.node)
    }

    #[cfg(feature = "testkit")]
    pub fn roots(&self) -> impl Iterator<Item = Node<'_>> {
        self.trees.live().flat_map(|(s, slot)| roots(s, slot))
    }

    pub fn links(&self) -> impl Iterator<Item = Link<'_>> {
        self.edges.iter().map(|e| Link {
            kind: e.kind,
            from: self.resolve(e.from_loc()),
            to: self.resolve(e.to_loc()),
            attrs: e.attrs,
        })
    }

    fn inputs(&self) -> impl Iterator<Item = (u32, &Slot)> {
        self.trees
            .live()
            .filter(|(_, slot)| slot.set == self.trees.input)
    }

    /// Whether an input changed since this session saw it, so the client knows which to read.
    pub fn stale(&self, name: &str, print: Fingerprint) -> bool {
        self.inputs.seen.get(name).map(|p| p.raw) != Some(print)
    }

    /// The failures of every input that has no tree, this run's and kept ones.
    pub fn failures(&self) -> &[Failure] {
        &self.inputs.failures
    }

    /// Writes the session to `path`, replacing the last one only once the whole file is down.
    pub fn save(&self, path: &Path, engine: &Engine) -> io::Result<()> {
        let symbols = &engine.image.symbols;
        let header = Header {
            program: engine.program,
            symbols: [
                symbols.kinds.names(),
                symbols.fields.names(),
                symbols.syms.names(),
            ],
            lists: symbols.lists(),
        };
        let header = rkyv::to_bytes::<BoxedError>(&header).map_err(io::Error::other)?;
        let body = rkyv::to_bytes::<BoxedError>(self).map_err(io::Error::other)?;
        let mut out = Vec::with_capacity(8 + header.len() + body.len());
        out.extend_from_slice(&(header.len() as u64).to_le_bytes());
        out.extend_from_slice(&header);
        out.extend_from_slice(&body);
        let mut temp = path.as_os_str().to_owned();
        temp.push(".tmp");
        std::fs::write(&temp, out)?;
        std::fs::rename(temp, path)
    }

    /// Loads the session `save` wrote, if `engine` runs the program that wrote it.
    pub fn open(path: &Path, engine: &Engine) -> io::Result<Self> {
        let bytes = std::fs::read(path)?;
        let truncated = || invalid("the saved session is truncated");
        let (len, rest) = bytes.split_first_chunk::<8>().ok_or_else(truncated)?;
        let len = usize::try_from(u64::from_le_bytes(*len)).map_err(io::Error::other)?;
        let (header, body) = rest.split_at_checked(len).ok_or_else(truncated)?;
        let header =
            rkyv::from_bytes::<Header, BoxedError>(&aligned(header)).map_err(io::Error::other)?;
        if header.program != engine.program {
            return Err(invalid("the session was saved by a different program"));
        }
        let symbols = &engine.image.symbols;
        let [kinds, fields, syms] = &header.symbols;
        let fits = symbols.kinds.extend(kinds)
            && symbols.fields.extend(fields)
            && symbols.syms.extend(syms)
            && symbols.extend_lists(&header.lists);
        if !fits {
            return Err(invalid(
                "the engine's symbols disagree with the saved session",
            ));
        }
        let mut session =
            rkyv::from_bytes::<Session, BoxedError>(&aligned(body)).map_err(io::Error::other)?;
        (session.trees.slots.iter_mut().flatten())
            .flat_map(|slot| &mut slot.trees)
            .for_each(crate::tree::Tree::loaded);
        session.edges.recount();
        Ok(session)
    }
}

fn roots(s: u32, slot: &Slot) -> impl Iterator<Item = Node<'_>> {
    (slot.trees.iter().enumerate())
        .map(move |(k, tree)| Node::new(View::One(tree), tree_id(s, k), tree.root))
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Header {
    program: u64,
    symbols: [Vec<String>; 3],
    lists: Vec<Vec<Val>>,
}

fn aligned(bytes: &[u8]) -> AlignedVec {
    let mut out = AlignedVec::with_capacity(bytes.len());
    out.extend_from_slice(bytes);
    out
}

fn invalid(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}
