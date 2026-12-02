use tree_vm::Killed;

#[derive(Debug)]
pub enum Error {
    Load(tree_vm::Error),
    Killed(Killed),
    Export(arrow::error::ArrowError),
    Panic { family: String, message: String },
    Reindex { cause: Box<Error> },
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Load(e) => write!(f, "load: {e}"),
            Self::Killed(k) => write!(f, "budget: {k}"),
            Self::Export(e) => write!(f, "export: {e}"),
            Self::Panic { family, message } => write!(f, "{family} panicked: {message}"),
            Self::Reindex { cause } => write!(
                f,
                "reindex failed and dropped the session; reload the last snapshot or reindex: {cause}"
            ),
        }
    }
}

impl std::error::Error for Error {}

impl From<tree_vm::Error> for Error {
    fn from(e: tree_vm::Error) -> Self {
        Self::Load(e)
    }
}

impl From<Killed> for Error {
    fn from(k: Killed) -> Self {
        Self::Killed(k)
    }
}

impl From<arrow::error::ArrowError> for Error {
    fn from(e: arrow::error::ArrowError) -> Self {
        Self::Export(e)
    }
}

impl From<tree_vm::ext::Panicked> for Error {
    fn from(p: tree_vm::ext::Panicked) -> Self {
        Self::Panic {
            family: p.group,
            message: p.message,
        }
    }
}
