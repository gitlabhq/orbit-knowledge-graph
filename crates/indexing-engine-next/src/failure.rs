#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub kind: &'static str,
    pub message: String,
}

impl Failure {
    pub(crate) fn new(kind: &'static str, error: impl std::fmt::Display) -> Self {
        Self {
            kind,
            message: format!("{error:#}"),
        }
    }
}
