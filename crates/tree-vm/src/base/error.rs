#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    pub code: &'static str,
    pub message: String,
    pub span: Option<Span>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub line: u32,
    pub column: u32,
}

impl Span {
    pub fn of(src: &str, offset: usize) -> Self {
        let before = &src[..offset.min(src.len())];
        let line_start = before.rfind('\n').map_or(0, |i| i + 1);
        Self {
            line: before.matches('\n').count() as u32 + 1,
            column: before[line_start..].chars().count() as u32 + 1,
        }
    }
}

impl Error {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            span: None,
        }
    }

    pub(crate) fn at(mut self, src: &str, offset: usize) -> Self {
        self.span = Some(Span::of(src, offset));
        self
    }

    pub(crate) fn within(self, origin: Option<&Origin>, src: &str, offset: usize) -> Self {
        match origin {
            Some(origin) => origin.locate(self, offset),
            None => self.at(src, offset),
        }
    }

    pub(crate) fn context(mut self, prefix: impl std::fmt::Display) -> Self {
        self.message = format!("{prefix}: {}", self.message);
        self
    }
}

#[derive(Debug, Clone, Default)]
pub struct Origin {
    pub file: std::sync::Arc<str>,
    pub segments: Vec<(usize, usize)>,
    pub exact: bool,
}

impl Origin {
    pub(crate) fn file_offset(&self, offset: usize) -> usize {
        let at = self.segments.partition_point(|&(from, _)| from <= offset);
        match (self.exact, at.checked_sub(1).map(|at| self.segments[at])) {
            (true, Some((from, to))) => to + offset - from,
            (_, Some((_, to))) => to,
            (_, None) => self.segments.first().map_or(0, |s| s.1),
        }
    }

    pub(crate) fn locate(&self, e: Error, offset: usize) -> Error {
        e.at(&self.file, self.file_offset(offset))
    }

    pub(crate) fn shift(&self, by: usize) -> Self {
        let mut segments = vec![(0, self.file_offset(by))];
        segments.extend(
            (self.segments.iter())
                .filter(|&&(from, _)| from > by)
                .map(|&(from, to)| (from - by, to)),
        );
        Self {
            file: self.file.clone(),
            segments,
            exact: self.exact,
        }
    }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

impl From<serde_saphyr::Error> for Error {
    fn from(e: serde_saphyr::Error) -> Self {
        Self::new("yaml", format!("yaml: {e}"))
    }
}

impl From<regex::Error> for Error {
    fn from(e: regex::Error) -> Self {
        Self::new("regex", format!("regex: {e}"))
    }
}
