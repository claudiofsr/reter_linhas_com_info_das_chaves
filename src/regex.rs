use regex::Regex;
use std::sync::LazyLock;

// Regex para normalização de espaços múltiplos em campos CSV
pub static RE_MULTISPACE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\s{2,}").unwrap());
