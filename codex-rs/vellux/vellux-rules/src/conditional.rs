use std::fs;
use std::path::Path;
use std::path::PathBuf;

use globset::Glob;
use globset::GlobSet;
use globset::GlobSetBuilder;
use serde::Deserialize;
use thiserror::Error;
use vellux_core::sha256_hex;

#[derive(Debug, Error)]
pub enum RuleParseError {
    #[error("I/O error reading rule `{path}`: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid YAML frontmatter in rule `{path}`: {source}")]
    Frontmatter {
        path: PathBuf,
        #[source]
        source: serde_yaml::Error,
    },
    #[error("invalid glob `{pattern}` in rule `{path}`: {source}")]
    Glob {
        path: PathBuf,
        pattern: String,
        #[source]
        source: globset::Error,
    },
}

#[derive(Deserialize)]
#[serde(untagged)]
enum PathsSpec {
    Single(String),
    Multiple(Vec<String>),
}

#[derive(Deserialize, Default)]
struct RuleFrontmatter {
    #[serde(default)]
    paths: Option<PathsSpec>,
}

/// One `.claude/rules/*.md` rule (either unconditional or guarded by `paths:` globs).
#[derive(Debug, Clone)]
pub struct ConditionalRule {
    pub path: PathBuf,
    pub body: String,
    pub content_hash: String,
    pub path_globs: Vec<String>,
    matcher: Option<GlobSet>,
}

impl ConditionalRule {
    #[must_use]
    pub fn is_conditional(&self) -> bool {
        self.matcher.is_some()
    }

    #[must_use]
    pub fn matches(&self, relative_path: &str) -> bool {
        let normalized = relative_path.replace('\\', "/");
        match &self.matcher {
            Some(set) => set.is_match(normalized),
            None => true,
        }
    }
}

/// Parses `.claude/rules/*.md` files and matches conditional rules when paths are touched.
#[derive(Debug, Default, Clone)]
pub struct ConditionalRuleEngine {
    rules: Vec<ConditionalRule>,
}

impl ConditionalRuleEngine {
    pub fn load_directory(rules_dir: &Path) -> Result<Self, RuleParseError> {
        let mut rules = Vec::new();
        if !rules_dir.exists() {
            return Ok(Self { rules });
        }
        let entries = fs::read_dir(rules_dir).map_err(|source| RuleParseError::Io {
            path: rules_dir.to_path_buf(),
            source,
        })?;
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("md") {
                continue;
            }
            rules.push(parse_rule_file(&path)?);
        }
        rules.sort_by(|a, b| a.path.cmp(&b.path));
        Ok(Self { rules })
    }

    #[must_use]
    pub fn all_rules(&self) -> &[ConditionalRule] {
        &self.rules
    }

    #[must_use]
    pub fn unconditional_rules(&self) -> Vec<&ConditionalRule> {
        self.rules.iter().filter(|r| !r.is_conditional()).collect()
    }

    #[must_use]
    pub fn match_conditional_for_path(&self, relative_path: &str) -> Vec<&ConditionalRule> {
        self.rules
            .iter()
            .filter(|r| r.is_conditional() && r.matches(relative_path))
            .collect()
    }
}

pub fn parse_rule_file(path: &Path) -> Result<ConditionalRule, RuleParseError> {
    let raw = fs::read_to_string(path).map_err(|source| RuleParseError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let (frontmatter, body) = split_frontmatter(&raw);
    let parsed: RuleFrontmatter = if let Some(yaml) = frontmatter {
        serde_yaml::from_str(yaml).map_err(|source| RuleParseError::Frontmatter {
            path: path.to_path_buf(),
            source,
        })?
    } else {
        RuleFrontmatter::default()
    };

    let path_globs = match parsed.paths {
        Some(PathsSpec::Single(p)) => vec![p],
        Some(PathsSpec::Multiple(ps)) => ps,
        None => Vec::new(),
    };

    let matcher = if path_globs.is_empty() {
        None
    } else {
        let mut builder = GlobSetBuilder::new();
        for pattern in &path_globs {
            let glob = Glob::new(pattern).map_err(|source| RuleParseError::Glob {
                path: path.to_path_buf(),
                pattern: pattern.clone(),
                source,
            })?;
            builder.add(glob);
        }
        Some(builder.build().map_err(|source| RuleParseError::Glob {
            path: path.to_path_buf(),
            pattern: path_globs.join(","),
            source,
        })?)
    };

    Ok(ConditionalRule {
        path: path.to_path_buf(),
        body: body.to_string(),
        content_hash: sha256_hex(body.as_bytes()),
        path_globs,
        matcher,
    })
}

fn split_frontmatter(raw: &str) -> (Option<&str>, &str) {
    let trimmed = raw.strip_prefix("\u{feff}").unwrap_or(raw);
    let Some(rest) = trimmed
        .strip_prefix("---\r\n")
        .or_else(|| trimmed.strip_prefix("---\n"))
    else {
        return (None, raw);
    };
    if let Some(end) = rest.find("\n---") {
        let yaml = &rest[..end];
        let after = &rest[end + 4..];
        let body = after
            .strip_prefix("\r\n")
            .or_else(|| after.strip_prefix('\n'))
            .unwrap_or(after);
        (Some(yaml), body)
    } else {
        (None, raw)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loads_conditional_and_unconditional_rules() -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        fs::write(
            dir.path().join("rust.md"),
            "---\npaths:\n  - \"**/*.rs\"\n---\nUse Result everywhere.",
        )?;
        fs::write(dir.path().join("global.md"), "Always run tests.")?;

        let engine = ConditionalRuleEngine::load_directory(dir.path())?;
        assert_eq!(engine.unconditional_rules().len(), 1);
        assert_eq!(engine.match_conditional_for_path("src/main.rs").len(), 1);
        assert_eq!(engine.match_conditional_for_path("README.md").len(), 0);
        Ok(())
    }
}
