use regex::Regex;
use std::sync::LazyLock;

static BEARER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i)(authorization["']?\s*:\s*["']?bearer[ \t]+)[a-z0-9._~+/=-]+"#)
        .expect("valid bearer regex")
});
static TOKENS: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:gh[pousr]_|github_pat_|glpat-|xox[baprs]-|xapp-)[A-Za-z0-9_-]+")
        .expect("valid token regex")
});

/// Removes common GitHub, GitLab, Slack and Authorization Bearer credentials.
pub fn redact_secrets(text: &str) -> String {
    let text = BEARER.replace_all(text, "${1}[REDACTED]");
    TOKENS.replace_all(&text, "[REDACTED]").into_owned()
}
