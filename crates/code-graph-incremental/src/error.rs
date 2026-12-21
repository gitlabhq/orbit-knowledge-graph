#[derive(Debug)]
pub enum Error {
    Load(String),
    Killed(String),
    Export(arrow::error::ArrowError),
    Panic { family: String, message: String },
    Reindex { cause: Box<Error> },
    Io(std::io::Error),
}

impl Error {
    pub fn load(code: &str, message: impl Into<String>) -> Self {
        Self::Load(format!("{code}: {}", message.into()))
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Load(msg) => write!(f, "load: {msg}"),
            Self::Killed(msg) => write!(f, "budget: {msg}"),
            Self::Export(err) => write!(f, "export: {err}"),
            Self::Panic { family, message } => write!(f, "{family} panicked: {message}"),
            Self::Reindex { cause } => write!(
                f,
                "reindex failed and dropped the session; reload the last snapshot or reindex: {cause}"
            ),
            Self::Io(err) => write!(f, "io: {err}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<arrow::error::ArrowError> for Error {
    fn from(err: arrow::error::ArrowError) -> Self {
        Self::Export(err)
    }
}

impl From<std::io::Error> for Error {
    fn from(err: std::io::Error) -> Self {
        Self::Io(err)
    }
}
