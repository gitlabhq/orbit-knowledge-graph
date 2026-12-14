use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Mutex;
use std::thread::{self, JoinHandle};

use crossbeam_channel::{Sender, bounded};

#[derive(Clone, Debug)]
pub enum Event {
    PhaseEnd {
        phase: String,
        mode: &'static str,
        items: usize,
        laps: usize,
        edges: usize,
        memos: usize,
        hits: u64,
        misses: u64,
        cycles: u64,
        ns: u64,
    },
    Lap {
        phase: String,
        lap: usize,
        stale: usize,
        flips: usize,
        ns: u64,
    },
    EvalSummary {
        phase: String,
        rows: Vec<(u32, u8, u64, u64)>,
    },
    ItemCut {
        phase: String,
        file: String,
        reason: &'static str,
        ms: u64,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct SinkConfig {
    pub chunk_bytes: usize,
    pub channel_cap: usize,
    pub compress: bool,
    pub zstd_level: i32,
}

impl Default for SinkConfig {
    fn default() -> Self {
        Self {
            chunk_bytes: 512 * 1024,
            channel_cap: 64,
            compress: false,
            zstd_level: 3,
        }
    }
}

enum ReaderBackend {
    Empty,
    Memory(Vec<Vec<u8>>),
    TempFile { file: File, compressed: bool },
}

pub struct SinkReader {
    backend: ReaderBackend,
}

impl Default for SinkReader {
    fn default() -> Self {
        Self::empty()
    }
}

impl SinkReader {
    pub fn empty() -> Self {
        Self {
            backend: ReaderBackend::Empty,
        }
    }

    pub fn from_chunks(chunks: Vec<Vec<u8>>) -> Self {
        let chunks: Vec<Vec<u8>> = chunks.into_iter().filter(|c| !c.is_empty()).collect();
        if chunks.is_empty() {
            Self::empty()
        } else {
            Self {
                backend: ReaderBackend::Memory(chunks),
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        match &self.backend {
            ReaderBackend::Empty => true,
            ReaderBackend::Memory(chunks) => chunks.is_empty(),
            ReaderBackend::TempFile { file, .. } => {
                file.metadata().map(|meta| meta.len() == 0).unwrap_or(true)
            }
        }
    }

    pub fn for_each_chunk(
        &self,
        mut on_chunk: impl FnMut(&[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        match &self.backend {
            ReaderBackend::Empty => Ok(()),
            ReaderBackend::Memory(chunks) => {
                for chunk in chunks {
                    on_chunk(chunk)?;
                }
                Ok(())
            }
            ReaderBackend::TempFile { file, compressed } => {
                let mut reader = file.try_clone()?;
                reader.seek(SeekFrom::Start(0))?;
                let mut frame = Vec::new();
                let mut decoded = Vec::new();
                let mut decompressor = (*compressed)
                    .then(zstd::bulk::Decompressor::new)
                    .transpose()?;
                let mut header = [0u8; 4];
                loop {
                    match reader.read_exact(&mut header) {
                        Ok(()) => {}
                        Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => break,
                        Err(err) => return Err(err),
                    }
                    let len = u32::from_le_bytes(header) as usize;
                    if let Some(decomp) = decompressor.as_mut() {
                        let mut raw_header = [0u8; 4];
                        reader.read_exact(&mut raw_header)?;
                        let raw_len = u32::from_le_bytes(raw_header) as usize;
                        frame.resize(len, 0);
                        reader.read_exact(&mut frame)?;
                        decoded.resize(raw_len, 0);
                        let n = decomp.decompress_to_buffer(&frame, &mut decoded)?;
                        on_chunk(&decoded[..n])?;
                    } else {
                        frame.resize(len, 0);
                        reader.read_exact(&mut frame)?;
                        on_chunk(&frame)?;
                    }
                }
                Ok(())
            }
        }
    }

    pub fn read_all(&self) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        self.for_each_chunk(|chunk| {
            out.extend_from_slice(chunk);
            Ok(())
        })?;
        Ok(out)
    }
}

pub struct Sink<T: Send + 'static> {
    tx: Option<Sender<T>>,
    worker: Mutex<Option<JoinHandle<io::Result<SinkReader>>>>,
}

impl<T: Send + 'static> Sink<T> {
    pub fn noop() -> Self {
        Self {
            tx: None,
            worker: Mutex::new(None),
        }
    }

    pub fn send(&self, item: T) {
        if let Some(tx) = &self.tx {
            let _ = tx.send(item);
        }
    }

    pub fn is_noop(&self) -> bool {
        self.tx.is_none()
    }

    pub fn finish(mut self) -> io::Result<SinkReader> {
        self.tx.take();
        let handle = self.worker.get_mut().expect("sink worker").take();
        match handle {
            Some(join) => join
                .join()
                .map_err(|_| io::Error::other("sink writer thread panicked"))?,
            None => Ok(SinkReader::empty()),
        }
    }

    fn spawn<S: Send + 'static>(
        cfg: SinkConfig,
        mut state: S,
        encode: impl Fn(&T, &mut Vec<u8>) + Send + 'static,
        mut consume_chunk: impl FnMut(&mut S, &[u8]) -> io::Result<()> + Send + 'static,
        finalize: impl FnOnce(S) -> io::Result<SinkReader> + Send + 'static,
    ) -> Self {
        let cap = cfg.channel_cap.max(1);
        let chunk_bytes = cfg.chunk_bytes.max(1);
        let (tx, rx) = bounded::<T>(cap);
        let handle = thread::Builder::new()
            .name("tree-vm-sink".to_owned())
            .spawn(move || -> io::Result<SinkReader> {
                let mut buf = Vec::with_capacity(chunk_bytes);
                let mut item_buf = Vec::new();
                let mut result: io::Result<()> = Ok(());
                while let Ok(item) = rx.recv() {
                    if result.is_err() {
                        continue;
                    }
                    item_buf.clear();
                    encode(&item, &mut item_buf);
                    if item_buf.is_empty() {
                        continue;
                    }
                    if item_buf.len() > chunk_bytes {
                        if !buf.is_empty() {
                            result = consume_chunk(&mut state, &buf);
                            buf.clear();
                        }
                        if result.is_ok() {
                            result = consume_chunk(&mut state, &item_buf);
                        }
                    } else {
                        if buf.len() + item_buf.len() > chunk_bytes && !buf.is_empty() {
                            result = consume_chunk(&mut state, &buf);
                            buf.clear();
                        }
                        if result.is_ok() {
                            buf.extend_from_slice(&item_buf);
                        }
                    }
                }
                if result.is_ok() && !buf.is_empty() {
                    result = consume_chunk(&mut state, &buf);
                    buf.clear();
                }
                result?;
                finalize(state)
            })
            .expect("spawn sink thread");
        Self {
            tx: Some(tx),
            worker: Mutex::new(Some(handle)),
        }
    }

    pub fn streaming(
        cfg: SinkConfig,
        encode: impl Fn(&T, &mut Vec<u8>) + Send + 'static,
        mut on_chunk: impl FnMut(&[u8]) -> io::Result<()> + Send + 'static,
    ) -> Self {
        Self::spawn(
            cfg,
            (),
            encode,
            move |(), chunk| on_chunk(chunk),
            |()| Ok(SinkReader::empty()),
        )
    }

    pub fn collect(encode: impl Fn(&T, &mut Vec<u8>) + Send + 'static) -> Self {
        Self::spawn(
            SinkConfig::default(),
            Vec::<Vec<u8>>::new(),
            encode,
            |chunks, chunk| {
                chunks.push(chunk.to_vec());
                Ok(())
            },
            |chunks| Ok(SinkReader::from_chunks(chunks)),
        )
    }

    pub fn to_tempfile(
        cfg: SinkConfig,
        encode: impl Fn(&T, &mut Vec<u8>) + Send + 'static,
    ) -> io::Result<Self> {
        let file = tempfile::tempfile()?;
        let reader_file = file.try_clone()?;
        let compressor = cfg
            .compress
            .then(|| zstd::bulk::Compressor::new(cfg.zstd_level))
            .transpose()?;
        let state = TempFileWriter {
            writer: file,
            reader_file,
            compressor,
            scratch: Vec::new(),
        };
        Ok(Self::spawn(
            cfg,
            state,
            encode,
            |state, chunk| {
                if let Some(comp) = state.compressor.as_mut() {
                    let bound = zstd::zstd_safe::compress_bound(chunk.len());
                    if state.scratch.len() < bound {
                        state.scratch.resize(bound, 0);
                    }
                    let n = comp.compress_to_buffer(chunk, &mut state.scratch)?;
                    let len =
                        u32::try_from(n).map_err(|_| io::Error::other("chunk exceeds u32::MAX"))?;
                    let raw_len = u32::try_from(chunk.len())
                        .map_err(|_| io::Error::other("chunk exceeds u32::MAX"))?;
                    state.writer.write_all(&len.to_le_bytes())?;
                    state.writer.write_all(&raw_len.to_le_bytes())?;
                    state.writer.write_all(&state.scratch[..n])?;
                } else {
                    let len = u32::try_from(chunk.len())
                        .map_err(|_| io::Error::other("chunk exceeds u32::MAX"))?;
                    state.writer.write_all(&len.to_le_bytes())?;
                    state.writer.write_all(chunk)?;
                }
                Ok(())
            },
            |state| {
                Ok(SinkReader {
                    backend: ReaderBackend::TempFile {
                        file: state.reader_file,
                        compressed: state.compressor.is_some(),
                    },
                })
            },
        ))
    }

    pub fn to_file(
        path: impl AsRef<Path>,
        cfg: SinkConfig,
        encode: impl Fn(&T, &mut Vec<u8>) + Send + 'static,
    ) -> io::Result<Self> {
        let target = path.as_ref().to_path_buf();
        let parent = target
            .parent()
            .filter(|dir| !dir.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        std::fs::create_dir_all(parent)?;
        let tmp = tempfile::NamedTempFile::new_in(parent)?;
        let writer = if cfg.compress {
            FileWriter::Zstd(zstd::stream::write::Encoder::new(tmp, cfg.zstd_level)?)
        } else {
            FileWriter::Plain(tmp)
        };
        Ok(Self::spawn(
            cfg,
            writer,
            encode,
            |writer, chunk| writer.write_all(chunk),
            move |writer| {
                let mut tmp = writer.finish()?;
                tmp.flush()?;
                tmp.persist(&target).map_err(|err| err.error)?;
                Ok(SinkReader::empty())
            },
        ))
    }
}

struct TempFileWriter {
    writer: File,
    reader_file: File,
    compressor: Option<zstd::bulk::Compressor<'static>>,
    scratch: Vec<u8>,
}

enum FileWriter {
    Plain(tempfile::NamedTempFile),
    Zstd(zstd::stream::write::Encoder<'static, tempfile::NamedTempFile>),
}

impl FileWriter {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        match self {
            Self::Plain(tmp) => tmp.write_all(bytes),
            Self::Zstd(enc) => enc.write_all(bytes),
        }
    }

    fn finish(self) -> io::Result<tempfile::NamedTempFile> {
        match self {
            Self::Plain(tmp) => Ok(tmp),
            Self::Zstd(enc) => enc.finish(),
        }
    }
}

impl<T: Send + 'static> Drop for Sink<T> {
    fn drop(&mut self) {
        self.tx.take();
        if let Ok(mut guard) = self.worker.lock()
            && let Some(handle) = guard.take()
        {
            let _ = handle.join();
        }
    }
}

pub fn identity_bytes<B: AsRef<[u8]>>(bytes: &B, dst: &mut Vec<u8>) {
    dst.extend_from_slice(bytes.as_ref());
}
