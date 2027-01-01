pub mod symbols;
pub mod val;

use std::borrow::Cow;
use std::hash::{BuildHasher, Hash};
use std::io::Write;
use std::mem::size_of;

use rustc_hash::FxHashMap;

pub use symbols::{Sym, SymStr};
pub use val::{Loc, TRUE, Val, Vals};

pub const NONE: u32 = u32::MAX;

#[inline]
pub fn hash<T: Hash + ?Sized>(value: &T) -> u64 {
    rustc_hash::FxBuildHasher.hash_one(value)
}

#[inline]
pub(crate) fn cap_bytes<T>(vec: &Vec<T>) -> usize {
    vec.capacity() * size_of::<T>()
}

#[inline]
pub(crate) fn map_bytes<K, V>(map: &FxHashMap<K, V>) -> usize {
    map.capacity() * (size_of::<K>() + size_of::<V>() + 1)
}

pub(crate) fn write_kv_escaped(out: &mut Vec<u8>, bytes: &[u8]) {
    let mut start = 0;
    for (idx, &byte) in bytes.iter().enumerate() {
        let escaped: &[u8] = match byte {
            b'\\' => b"\\\\",
            b'\t' => b"\\t",
            b'\n' => b"\\n",
            _ => continue,
        };
        out.extend_from_slice(&bytes[start..idx]);
        out.extend_from_slice(escaped);
        start = idx + 1;
    }
    out.extend_from_slice(&bytes[start..]);
}

pub fn unescape_kv(field: &str) -> Cow<'_, str> {
    if !field.contains('\\') {
        return Cow::Borrowed(field);
    }
    let mut text = String::with_capacity(field.len());
    let mut chars = field.chars();
    while let Some(c) = chars.next() {
        text.push(if c == '\\' {
            match chars.next().unwrap_or('\\') {
                't' => '\t',
                'n' => '\n',
                other => other,
            }
        } else {
            c
        });
    }
    Cow::Owned(text)
}

pub fn split_kv_lines(chunk: &[u8]) -> impl Iterator<Item = &[u8]> {
    chunk
        .split(|&b| b == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| line.strip_suffix(b"\r").unwrap_or(line))
}

pub fn split_kv_fields(line: &str) -> impl Iterator<Item = (&str, &str)> {
    line.split('\t')
        .map(|field| field.split_once('=').unwrap_or((field, "")))
}

#[inline]
pub fn format_u32_pair(buf: &mut [u8; 24], a: u32, b: u32) -> &str {
    let mut cur = std::io::Cursor::new(&mut buf[..]);
    let _ = write!(cur, "{a}:{b}");
    let len = cur.position() as usize;
    std::str::from_utf8(&buf[..len]).unwrap_or("")
}

#[inline]
pub fn parse_u32_pair(s: &str) -> Option<(u32, u32)> {
    let (a, b) = s.split_once(':')?;
    Some((a.parse().ok()?, b.parse().ok()?))
}
