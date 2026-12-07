use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{self, Write};
use std::os::unix::fs::FileExt;

use crate::base::id::Id;
use crate::plan::Item;
use crate::tree::symbols::Vocab;
use crate::tree::value::{Loc, Val};

enum Chunk {
    Memory(Vec<u8>),
    File(u64, usize),
}

#[derive(Default)]
pub(crate) struct Chunks {
    chunks: BTreeMap<Item, Chunk>,
    memory: usize,
    limit: usize,
    file: Option<File>,
    end: u64,
}

impl Chunks {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            ..Self::default()
        }
    }

    pub(crate) fn set(&mut self, item: Item, bytes: Vec<u8>) -> io::Result<()> {
        self.memory += bytes.len();
        let old = match bytes.is_empty() {
            true => self.chunks.remove(&item),
            false => self.chunks.insert(item, Chunk::Memory(bytes)),
        };
        if let Some(Chunk::Memory(old)) = old {
            self.memory -= old.len();
        }
        match self.memory > self.limit {
            true => self.spill(),
            false => Ok(()),
        }
    }

    fn spill(&mut self) -> io::Result<()> {
        let file = match &mut self.file {
            Some(file) => file,
            None => self.file.insert(tempfile::tempfile()?),
        };
        let mut out = io::BufWriter::new(file);
        for chunk in self.chunks.values_mut() {
            if let Chunk::Memory(bytes) = chunk {
                out.write_all(bytes)?;
                let len = bytes.len();
                *chunk = Chunk::File(self.end, len);
                self.end += len as u64;
            }
        }
        out.flush()?;
        self.memory = 0;
        Ok(())
    }

    pub(crate) fn take(&mut self) -> Output {
        let file = self.file.take();
        let chunks = std::mem::take(&mut self.chunks).into_values().collect();
        self.memory = 0;
        self.end = 0;
        Output { chunks, file }
    }
}

#[derive(Default)]
pub struct Output {
    chunks: Vec<Chunk>,
    file: Option<File>,
}

impl Output {
    pub fn chunks(&self) -> impl Iterator<Item = io::Result<Cow<'_, [u8]>>> {
        self.chunks.iter().map(|chunk| match chunk {
            Chunk::Memory(bytes) => Ok(Cow::Borrowed(bytes.as_slice())),
            &Chunk::File(at, len) => {
                let mut bytes = vec![0; len];
                let file = self.file.as_ref().expect("a spilled chunk has a file");
                file.read_exact_at(&mut bytes, at)?;
                Ok(Cow::Owned(bytes))
            }
        })
    }
}

pub(crate) fn write_value(out: &mut Vec<u8>, value: Option<Val>, vocab: Vocab<'_>) {
    let text = match value {
        Some(Val::Node(loc) | Val::Type(loc)) => {
            _ = write!(out, "@{}.{}", loc.ti.get(), loc.node.get());
            return;
        }
        Some(Val::Int(n)) => {
            _ = write!(out, "{n}");
            return;
        }
        Some(Val::Sym(s)) => vocab.text(s),
        Some(Val::Kind(k)) => vocab.kind_name(k),
        Some(Val::Opaque) | None => "",
    };
    if text.starts_with('@') {
        out.push(b'\\');
    }
    for &b in text.as_bytes() {
        match b {
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\t' => out.extend_from_slice(b"\\t"),
            b'\n' => out.extend_from_slice(b"\\n"),
            _ => out.push(b),
        }
    }
}

pub enum Field<'a> {
    Ref(Loc),
    Text(Cow<'a, str>),
}

impl<'a> Field<'a> {
    pub fn parse(field: &'a str) -> Option<Self> {
        if let Some(at) = field.strip_prefix('@') {
            let (ti, node) = at.split_once('.')?;
            return Some(Field::Ref(Loc {
                ti: Id::new(ti.parse().ok()?),
                node: Id::new(node.parse().ok()?),
            }));
        }
        if !field.contains('\\') {
            return Some(Field::Text(Cow::Borrowed(field)));
        }
        let mut text = String::with_capacity(field.len());
        let mut chars = field.chars();
        while let Some(c) = chars.next() {
            text.push(match c {
                '\\' => match chars.next()? {
                    't' => '\t',
                    'n' => '\n',
                    c => c,
                },
                c => c,
            });
        }
        Some(Field::Text(Cow::Owned(text)))
    }
}
