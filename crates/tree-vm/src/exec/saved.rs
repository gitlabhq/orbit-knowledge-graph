use std::io;
use std::path::Path;

use rkyv::rancor::BoxedError;
use rkyv::util::AlignedVec;

use crate::exec::Engine;
use crate::exec::session::Session;
use crate::tree::value::Val;

const FILE: &str = "session";

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
struct Header {
    program: u64,
    symbols: [Vec<String>; 3],
    lists: Vec<Vec<Val>>,
}

impl Session {
    /// Writes the store to `dir/session`, replacing the last one only once the whole file is down.
    pub fn save(&self, dir: &Path, engine: &Engine) -> io::Result<()> {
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
        std::fs::create_dir_all(dir)?;
        let temp = dir.join(format!("{FILE}.tmp"));
        std::fs::write(&temp, out)?;
        std::fs::rename(temp, dir.join(FILE))
    }

    /// Loads the store `save` wrote, if `engine` runs the program that wrote it.
    pub fn open(dir: &Path, engine: &Engine) -> io::Result<Self> {
        let bytes = std::fs::read(dir.join(FILE))?;
        let (len, rest) = bytes
            .split_first_chunk::<8>()
            .ok_or_else(|| invalid("the saved session is truncated"))?;
        let len = usize::try_from(u64::from_le_bytes(*len)).map_err(io::Error::other)?;
        let (header, body) = (rest.split_at_checked(len))
            .ok_or_else(|| invalid("the saved session is truncated"))?;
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
        (session.slots.iter_mut().flatten())
            .flat_map(|slot| &mut slot.trees)
            .for_each(crate::tree::Tree::loaded);
        Ok(session)
    }
}

fn aligned(bytes: &[u8]) -> AlignedVec {
    let mut out = AlignedVec::with_capacity(bytes.len());
    out.extend_from_slice(bytes);
    out
}

fn invalid(why: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, why)
}
