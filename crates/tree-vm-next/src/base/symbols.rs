use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::ops::Deref;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use twox_hash::XxHash3_128;

#[derive(
    Clone, Copy, Default, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize,
)]
pub struct Sym(pub [u64; 2]);

pub const EMPTY: Sym = Sym::EMPTY;
pub const NAMED: Sym = Sym::inline("named");
pub const LABELLED: Sym = Sym::inline("labelled");
pub const TRUE: Sym = Sym::inline("true");
pub const ROOT: Sym = Sym::inline("root");
pub const MOUNT_ROOT: Sym = Sym::inline("mount_root");

impl Sym {
    pub const EMPTY: Self = Self([0, 0]);

    #[inline]
    pub const fn is_empty(self) -> bool {
        self.0[0] == 0 && self.0[1] == 0
    }

    #[inline]
    pub const fn is_inline(self) -> bool {
        self.is_empty() || (self.0[1] >> 63) == 1
    }

    #[inline]
    pub const fn inline(text: &str) -> Self {
        let raw = text.as_bytes();
        assert!(raw.len() <= 15, "inline Sym exceeds 15 bytes");
        if raw.is_empty() {
            return Self::EMPTY;
        }
        let mut bytes = [0u8; 16];
        let mut pos = 0;
        while pos < raw.len() {
            bytes[pos] = raw[pos];
            pos += 1;
        }
        bytes[15] = 0x80 | ((raw.len() as u8) << 3);
        let lo = u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let hi = u64::from_le_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]);
        Self([lo, hi])
    }

    #[allow(clippy::should_implement_trait)]
    #[inline]
    pub fn from_str(text: &str) -> Self {
        if text.len() <= 15 {
            return Self::inline(text);
        }
        let hash = XxHash3_128::oneshot(text.as_bytes());
        let lo = hash as u64;
        let hi = (hash >> 64) as u64 & !(1u64 << 63);
        if lo == 0 && hi == 0 {
            Self([1, 0])
        } else {
            Self([lo, hi])
        }
    }

    #[inline]
    pub fn decode_inline(self) -> Option<SymStr> {
        if self.is_empty() {
            return Some(SymStr::EMPTY);
        }
        if (self.0[1] >> 63) == 0 {
            return None;
        }
        let mut buf = [0u8; 15];
        buf[0..8].copy_from_slice(&self.0[0].to_le_bytes());
        let hi = self.0[1].to_le_bytes();
        buf[8..15].copy_from_slice(&hi[0..7]);
        let len = (hi[7] >> 3) & 0x0F;
        Some(SymStr::Inline { buf, len })
    }

    #[inline]
    pub fn to_be_bytes(self) -> [u8; 16] {
        let mut out = [0u8; 16];
        out[0..8].copy_from_slice(&self.0[0].to_be_bytes());
        out[8..16].copy_from_slice(&self.0[1].to_be_bytes());
        out
    }

    #[inline]
    pub fn from_be_bytes(bytes: [u8; 16]) -> Self {
        Self([
            u64::from_be_bytes(bytes[0..8].try_into().expect("sym lo")),
            u64::from_be_bytes(bytes[8..16].try_into().expect("sym hi")),
        ])
    }
}

#[derive(Clone, Debug)]
pub enum SymStr {
    Inline { buf: [u8; 15], len: u8 },
    Shared(Arc<str>),
}

impl SymStr {
    pub const EMPTY: Self = Self::Inline {
        buf: [0u8; 15],
        len: 0,
    };

    #[inline]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Inline { buf, len } => std::str::from_utf8(&buf[..*len as usize]).unwrap_or(""),
            Self::Shared(arc) => arc,
        }
    }
}

impl Default for SymStr {
    fn default() -> Self {
        Self::EMPTY
    }
}

impl Deref for SymStr {
    type Target = str;

    #[inline]
    fn deref(&self) -> &str {
        self.as_str()
    }
}

impl AsRef<str> for SymStr {
    #[inline]
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl PartialEq for SymStr {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_str() == other.as_str()
    }
}

impl Eq for SymStr {}

impl PartialEq<str> for SymStr {
    #[inline]
    fn eq(&self, other: &str) -> bool {
        self.as_str() == other
    }
}

impl PartialEq<&str> for SymStr {
    #[inline]
    fn eq(&self, other: &&str) -> bool {
        self.as_str() == *other
    }
}

impl PartialEq<String> for SymStr {
    #[inline]
    fn eq(&self, other: &String) -> bool {
        self.as_str() == other.as_str()
    }
}

impl PartialOrd for SymStr {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SymStr {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_str().cmp(other.as_str())
    }
}

impl Hash for SymStr {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.as_str().hash(state);
    }
}

impl fmt::Display for SymStr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}
