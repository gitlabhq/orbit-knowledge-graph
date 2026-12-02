use rule_engine::sentinel::Killed;

/// Anything a pipeline run can fail with.
#[derive(Debug)]
pub enum Error {
    Load(rule_engine::Error),
    Killed(Killed),
    Export(arrow::error::ArrowError),
    Panic {
        family: &'static str,
        message: String,
    },
    Reindex {
        cause: Box<Error>,
    },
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

impl From<rule_engine::Error> for Error {
    fn from(e: rule_engine::Error) -> Self {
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
