/// How a program sorts inputs by name: each claimed input goes to one route, whose frontend builds
/// its tree and whose whole sets its partitions read; the rest stay unclaimed.
#[derive(Clone, Debug, Default)]
pub struct Routing {
    pub routes: Vec<Route>,
    /// Tried in order; the first whose patterns match claims the input for its route.
    pub rules: Vec<Rule>,
    pub sets: Vec<WholeSet>,
    /// The routes that claim inputs; empty enables every route.
    pub enabled: Vec<String>,
}

/// A frontend name, the whole set each declared set name resolves to in its partitions, the
/// routes whose trees its trees may mount, and the other routes whose trees its lookups reach.
#[derive(Clone, Debug)]
pub struct Route {
    pub name: String,
    pub reads: Vec<String>,
    pub embeds: Vec<String>,
    pub sees: Vec<String>,
}

#[derive(Clone, Debug)]
pub struct Rule {
    pub route: String,
    pub any: Vec<Pattern>,
    pub except: Vec<Pattern>,
}

/// One whole tree of a declared whole set, walked by the rules of its scopes.
#[derive(Clone, Debug)]
pub struct WholeSet {
    pub name: String,
    pub of: String,
    pub scopes: Vec<String>,
}

/// A test on an input name's last `/` segment.
#[derive(Clone, Debug)]
pub enum Pattern {
    /// The text after the segment's last dot, as `std::path::Path::extension` reads it.
    Tail(String),
    /// The lowercased segment equals, starts with, or ends with the text.
    Is(String),
    Starts(String),
    Ends(String),
}

impl Pattern {
    fn matches(&self, (tail, lower): (Option<&str>, &str)) -> bool {
        match self {
            Pattern::Tail(text) => tail == Some(text),
            Pattern::Is(text) => lower == text,
            Pattern::Starts(text) => lower.starts_with(text.as_str()),
            Pattern::Ends(text) => lower.ends_with(text.as_str()),
        }
    }
}

impl Routing {
    pub fn enabled(&self, route: &str) -> bool {
        self.enabled.is_empty() || self.enabled.iter().any(|r| r == route)
    }

    /// Whether a route's rules compile: it is enabled, or an enabled route embeds it.
    pub(crate) fn compiled(&self, route: &str) -> bool {
        self.enabled(route)
            || (self.routes.iter())
                .any(|r| self.enabled(&r.name) && r.embeds.iter().any(|e| e == route))
    }

    /// Whether a tree of route `host` may mount a tree of route `route`.
    pub(crate) fn embeds(&self, host: &str, route: &str) -> bool {
        (self.routes.iter()).any(|r| r.name == host && r.embeds.iter().any(|e| e == route))
    }

    /// Whether a lookup from a tree of `from` reaches a tree of `to`; trees off every route reach
    /// and are reached by all.
    pub(crate) fn sees(&self, from: &str, to: &str) -> bool {
        let routed = |name| self.routes.iter().find(|r| r.name == name);
        match (routed(from), routed(to)) {
            (Some(r), Some(_)) => r.name == to || r.sees.iter().any(|s| s == to),
            _ => true,
        }
    }

    /// The enabled route that claims `name`, if any.
    pub fn route(&self, name: &str) -> Option<&str> {
        let last = name.rsplit('/').next().unwrap_or(name);
        let lower = last.to_ascii_lowercase();
        let name = (
            std::path::Path::new(last)
                .extension()
                .and_then(|e| e.to_str()),
            lower.as_str(),
        );
        (self.rules.iter())
            .find(|r| {
                r.any.iter().any(|p| p.matches(name)) && !r.except.iter().any(|p| p.matches(name))
            })
            .map(|r| r.route.as_str())
            .filter(|r| self.enabled(r))
    }

    /// The whole sets an enabled route reads, in declaration order.
    pub(crate) fn live_sets(&self) -> impl Iterator<Item = &WholeSet> {
        self.sets.iter().filter(|set| {
            (self.routes.iter()).any(|r| self.enabled(&r.name) && r.reads.contains(&set.name))
        })
    }
}
