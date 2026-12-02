use std::io;
use std::path::{Path, PathBuf};

use crate::session::{BLOCK, Store};

pub struct DirStore {
    dir: PathBuf,
    blocks: PathBuf,
    name: String,
}

impl DirStore {
    pub fn at(path: &Path) -> Self {
        Self {
            dir: path.parent().map(Path::to_path_buf).unwrap_or_default(),
            blocks: path.with_extension("blocks"),
            name: path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default(),
        }
    }

    pub fn staged(&self) -> PathBuf {
        self.path(&crate::session::staged(&self.name))
    }

    fn path(&self, name: &str) -> PathBuf {
        match name.strip_prefix(BLOCK) {
            Some(block) => self.blocks.join(format!("{block}.bin")),
            None => self.dir.join(name),
        }
    }
}

impl Store for DirStore {
    fn name(&self) -> &str {
        &self.name
    }

    fn get(&self, name: &str) -> io::Result<Vec<u8>> {
        std::fs::read(self.path(name))
    }

    fn put(&self, name: &str, bytes: &[u8]) -> io::Result<()> {
        let path = self.path(name);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let temporary = path.with_extension("tmp");
        std::fs::write(&temporary, bytes)?;
        std::fs::rename(&temporary, path)
    }

    fn has(&self, name: &str) -> bool {
        self.path(name).exists()
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        std::fs::remove_file(self.path(name))
    }

    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        std::fs::rename(self.path(from), self.path(to))
    }

    fn blocks(&self) -> io::Result<Vec<String>> {
        let Ok(entries) = std::fs::read_dir(&self.blocks) else {
            return Ok(Vec::new());
        };
        let mut names = Vec::new();
        for entry in entries {
            let name = entry?.file_name().to_string_lossy().into_owned();
            if let Some(block) = name.strip_suffix(".bin") {
                names.push(format!("{BLOCK}{block}"));
            }
        }
        Ok(names)
    }
}
