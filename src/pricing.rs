// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Computed cost: per-token prices from `model-prices.toml`, used only where no cost was provided.

use std::path::Path;

use serde::Deserialize;

const EMBEDDED: &str = include_str!("pricing/model-prices.toml");

#[derive(Debug, Clone, PartialEq, Deserialize)]
struct Entry {
    #[serde(rename = "match")]
    pattern: String,
    input_per_token: f64,
    output_per_token: f64,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[allow(dead_code)]
    version: String,
    #[serde(default)]
    model: Vec<Entry>,
}

#[derive(Debug)]
pub struct PricesError(String);

impl std::fmt::Display for PricesError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PricesError {}

#[derive(Debug, Clone, PartialEq)]
pub struct Prices {
    entries: Vec<Entry>,
}

impl Default for Prices {
    fn default() -> Self {
        Self::parse(EMBEDDED).expect("embedded model-prices.toml is valid")
    }
}

impl Prices {
    pub fn load(override_path: Option<&Path>) -> Result<Self, PricesError> {
        let Some(p) = override_path else {
            return Ok(Self::default());
        };
        let bad = |e: String| {
            PricesError(format!(
                "SPURDB_DASHBOARD_MODEL_PRICES {}: {e}",
                p.display()
            ))
        };
        let text = std::fs::read_to_string(p).map_err(|e| bad(e.to_string()))?;
        Self::parse(&text).map_err(bad)
    }

    #[cfg(any(test, feature = "test-util"))]
    pub fn from_toml(text: &str) -> Result<Self, String> {
        Self::parse(text)
    }

    fn parse(text: &str) -> Result<Self, String> {
        let f: File = toml::from_str(text).map_err(|e| e.to_string())?;
        for e in &f.model {
            let stem = e.pattern.strip_suffix('*').unwrap_or(&e.pattern);
            if stem.is_empty() || stem.contains('*') {
                return Err(format!(
                    "bad match {:?}: a name, or a prefix ending in *",
                    e.pattern
                ));
            }
            for p in [e.input_per_token, e.output_per_token] {
                if !p.is_finite() || p < 0.0 {
                    return Err(format!("bad price for {:?}: {p}", e.pattern));
                }
            }
        }
        Ok(Self { entries: f.model })
    }

    /// `(pattern, input, output)` in file order.
    pub fn entries(&self) -> impl Iterator<Item = (&str, f64, f64)> {
        self.entries
            .iter()
            .map(|e| (e.pattern.as_str(), e.input_per_token, e.output_per_token))
    }

    /// `(input, output)` per token; the longest matching pattern wins.
    pub fn lookup(&self, model: &str) -> Option<(f64, f64)> {
        let model = model.to_ascii_lowercase();
        self.best(&model)
            .or_else(|| bedrock_base(&model).and_then(|m| self.best(m)))
    }

    fn best(&self, model: &str) -> Option<(f64, f64)> {
        self.entries
            .iter()
            .filter_map(|e| {
                let pat = e.pattern.to_ascii_lowercase();
                let hit = match pat.strip_suffix('*') {
                    Some(prefix) => model.starts_with(prefix),
                    None => model == pat,
                };
                hit.then_some((pat.len(), (e.input_per_token, e.output_per_token)))
            })
            .max_by_key(|(len, _)| *len)
            .map(|(_, p)| p)
    }
}

/// A Bedrock id such as `us.anthropic.claude-opus-4-5-...` without its `[<region>.]anthropic.` prefix.
fn bedrock_base(model: &str) -> Option<&str> {
    const P: &str = "anthropic.";
    model.strip_prefix(P).or_else(|| {
        let (region, rest) = model.split_once('.')?;
        (!region.is_empty()).then(|| rest.strip_prefix(P)).flatten()
    })
}

/// One row: `(cost, estimated)`. A provided cost wins; an unknown model is `None`, never 0.
pub fn cost(
    provided: Option<f64>,
    model: Option<&str>,
    input: Option<f64>,
    output: Option<f64>,
    p: &Prices,
) -> (Option<f64>, bool) {
    if provided.is_some() {
        return (provided, false);
    }
    if input.is_none() && output.is_none() {
        return (None, false);
    }
    match model.and_then(|m| p.lookup(m)) {
        Some((pi, po)) => (
            Some(input.unwrap_or(0.0) * pi + output.unwrap_or(0.0) * po),
            true,
        ),
        None => (None, false),
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Part {
    pub model: Option<String>,
    pub input: Option<f64>,
    pub output: Option<f64>,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prices() -> Prices {
        Prices::parse(
            r#"
version = "t"
[[model]]
match = "gpt-4o*"
input_per_token = 1.0
output_per_token = 2.0
[[model]]
match = "gpt-4o-mini*"
input_per_token = 0.1
output_per_token = 0.2
[[model]]
match = "exact"
input_per_token = 5.0
output_per_token = 5.0
"#,
        )
        .unwrap()
    }

    #[test]
    fn a_provided_cost_wins() {
        assert_eq!(
            cost(Some(0.7), Some("gpt-4o"), Some(10.0), Some(1.0), &prices()),
            (Some(0.7), false)
        );
    }

    #[test]
    fn a_known_model_is_computed_and_estimated() {
        assert_eq!(
            cost(None, Some("gpt-4o"), Some(10.0), Some(1.0), &prices()),
            (Some(12.0), true)
        );
        assert_eq!(
            cost(None, Some("gpt-4o"), None, Some(1.0), &prices()),
            (Some(2.0), true)
        );
    }

    #[test]
    fn an_unknown_model_has_no_cost() {
        assert_eq!(
            cost(None, Some("mystery-1"), Some(10.0), Some(1.0), &prices()),
            (None, false)
        );
        assert_eq!(cost(None, None, Some(10.0), None, &prices()), (None, false));
        assert_eq!(
            cost(None, Some("gpt-4o"), None, None, &prices()),
            (None, false),
            "no usage"
        );
    }

    #[test]
    fn glob_matching() {
        let p = prices();
        assert_eq!(p.lookup("gpt-4o-2024-08-06"), Some((1.0, 2.0)));
        assert_eq!(
            p.lookup("GPT-4o-mini-2024"),
            Some((0.1, 0.2)),
            "longest wins, any case"
        );
        assert_eq!(p.lookup("exact"), Some((5.0, 5.0)));
        assert_eq!(p.lookup("exactly"), None, "no * means the whole name");
        assert_eq!(p.lookup("xgpt-4o"), None, "a prefix, not a substring");
    }

    #[test]
    fn a_bad_override_file_is_an_error() {
        let dir = std::env::temp_dir().join(format!("ui-prices-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let cases = [
            ("syntax.toml", "not = [toml"),
            ("glob.toml", "version = \"t\"\n[[model]]\nmatch = \"a*b\"\ninput_per_token = 1.0\noutput_per_token = 1.0\n"),
            ("price.toml", "version = \"t\"\n[[model]]\nmatch = \"a\"\ninput_per_token = -1.0\noutput_per_token = 1.0\n"),
            ("field.toml", "version = \"t\"\nmodels = []\n"),
        ];
        for (name, body) in cases {
            let path = dir.join(name);
            std::fs::write(&path, body).unwrap();
            assert!(Prices::load(Some(&path)).is_err(), "{name}");
        }
        assert!(Prices::load(Some(&dir.join("missing.toml"))).is_err());
        let good = dir.join("good.toml");
        std::fs::write(&good, "version = \"t\"\n[[model]]\nmatch = \"m\"\ninput_per_token = 1.0\noutput_per_token = 1.0\n").unwrap();
        assert_eq!(
            Prices::load(Some(&good)).unwrap().lookup("m"),
            Some((1.0, 1.0))
        );
    }

    #[test]
    fn the_embedded_table_parses_and_prices_current_models() {
        let p = Prices::default();
        assert_eq!(p.lookup("claude-opus-5-5"), Some((4.0e-6, 20.0e-6)));
        assert_eq!(p.lookup("claude-opus-5"), Some((5.0e-6, 25.0e-6)));
        assert_eq!(p.lookup("gpt-4o-mini-2024-07-18"), Some((0.15e-6, 0.6e-6)));
    }

    // Prices from https://platform.claude.com/docs/en/about-claude/pricing, 2026-12-21.
    #[test]
    fn the_embedded_table_prices_claude_4_5_and_the_claude_5_family() {
        let p = Prices::default();
        let cases = [
            ("claude-opus-4-5", (5.0e-6, 25.0e-6)),
            ("claude-opus-4-5-20251101", (5.0e-6, 25.0e-6)),
            ("claude-sonnet-4-5", (3.0e-6, 15.0e-6)),
            ("claude-sonnet-4-5-20250929", (3.0e-6, 15.0e-6)),
            ("claude-sonnet-5-5", (2.0e-6, 10.0e-6)),
            ("claude-haiku-5-5", (0.1e-6, 0.5e-6)),
            ("claude-fable-5-2", (8.0e-6, 40.0e-6)),
            ("claude-mythos-5-2", (8.0e-6, 40.0e-6)),
            ("claude-fable-5-1", (10.0e-6, 50.0e-6)),
            ("claude-mythos-5-1", (10.0e-6, 50.0e-6)),
            ("claude-fable-5", (10.0e-6, 50.0e-6)),
            ("claude-mythos-5", (10.0e-6, 50.0e-6)),
            ("claude-fable-5-2[1m]", (8.0e-6, 40.0e-6)),
            ("claude-mythos-5-2[1m]", (8.0e-6, 40.0e-6)),
            ("claude-fable-5-2@20270301", (8.0e-6, 40.0e-6)),
            ("claude-mythos-5-2@20270301", (8.0e-6, 40.0e-6)),
            ("claude-fable-5-20270101", (10.0e-6, 50.0e-6)),
            ("claude-mythos-5-20270101", (10.0e-6, 50.0e-6)),
        ];
        for (model, want) in cases {
            assert_eq!(p.lookup(model), Some(want), "{model}");
        }
        assert_eq!(p.lookup("claude-haiku-9-0"), None);
    }

    #[test]
    fn a_bedrock_id_prices_like_the_plain_id() {
        let p = Prices::default();
        for (bedrock, plain) in [
            ("global.anthropic.claude-fable-5-2", "claude-fable-5-2"),
            ("anthropic.claude-opus-5-5", "claude-opus-5-5"),
            (
                "us.anthropic.claude-opus-4-5-20251101-v1:0",
                "claude-opus-4-5",
            ),
            (
                "anthropic.claude-sonnet-4-5-20250929-v1:0",
                "claude-sonnet-4-5",
            ),
        ] {
            assert!(p.lookup(plain).is_some(), "{plain}");
            assert_eq!(p.lookup(bedrock), p.lookup(plain), "{bedrock}");
        }
        for unpriced in [
            "meta.llama3-70b-instruct-v1:0",
            "xanthropic.claude-opus-5-5",
            "eu.west.anthropic.claude-opus-5-5",
        ] {
            assert_eq!(p.lookup(unpriced), None, "{unpriced}");
        }
    }

    #[test]
    fn an_entry_for_the_raw_bedrock_id_wins() {
        let p = Prices::parse(
            "version = \"t\"\n\
             [[model]]\nmatch = \"anthropic.claude-x*\"\ninput_per_token = 9.0\noutput_per_token = 9.0\n\
             [[model]]\nmatch = \"claude-x*\"\ninput_per_token = 1.0\noutput_per_token = 1.0\n",
        )
        .unwrap();
        assert_eq!(p.lookup("anthropic.claude-x-1"), Some((9.0, 9.0)));
        assert_eq!(p.lookup("us.anthropic.claude-x-1"), Some((1.0, 1.0)));
    }
}
