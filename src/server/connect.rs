// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `spurdb connect <agent>`: points an agent's OpenTelemetry trace export at SpurDB.

use std::io::{BufRead, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::Value as Json;

use super::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Agent {
    ClaudeCode,
    Codex,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Options {
    pub agent: Agent,
    pub endpoint: String,
    pub query: String,
    pub detail: Option<bool>,
    pub dry_run: bool,
    pub force: bool,
    pub check: bool,
    pub wait: Duration,
}

pub(super) const HELP: &str = "\
  connect claude-code|codex [--endpoint http://127.0.0.1:4318] [--query http://127.0.0.1:8815]
          [--detail yes|no] [--dry-run] [--force] [--no-check] [--wait 30]
      Writes the agent's OpenTelemetry trace settings (~/.claude/settings.json or
      ~/.codex/config.toml), keeping a .bak copy, then sends a test span and waits up to --wait seconds to read it back.";

pub(super) fn parse(args: &[String]) -> Result<Options> {
    let mut args = args.iter();
    let agent = match args.next().map(String::as_str) {
        Some("claude-code") => Agent::ClaudeCode,
        Some("codex") => Agent::Codex,
        Some(other) => {
            return Err(format!("unknown agent {other}; use claude-code or codex").into())
        }
        None => return Err("connect needs an agent: claude-code or codex".into()),
    };
    let mut o = Options {
        agent,
        endpoint: "http://127.0.0.1:4318".into(),
        query: "http://127.0.0.1:8815".into(),
        detail: None,
        dry_run: false,
        force: false,
        check: true,
        wait: Duration::from_secs(30),
    };
    while let Some(flag) = args.next() {
        let mut value = || {
            args.next()
                .cloned()
                .ok_or_else(|| format!("{flag} needs a value"))
        };
        match flag.as_str() {
            "--endpoint" => o.endpoint = value()?.trim_end_matches('/').to_string(),
            "--query" => o.query = value()?,
            "--detail" => {
                o.detail = Some(match value()?.as_str() {
                    "yes" => true,
                    "no" => false,
                    _ => return Err("--detail expects yes or no".into()),
                })
            }
            "--dry-run" => o.dry_run = true,
            "--force" => o.force = true,
            "--no-check" => o.check = false,
            "--wait" => {
                o.wait = value()?
                    .parse()
                    .ok()
                    .filter(|s| *s > 0)
                    .map(Duration::from_secs)
                    .ok_or("--wait expects a number of seconds")?
            }
            _ => return Err(format!("unknown connect flag {flag}; use spurdb --help").into()),
        }
    }
    if !o.endpoint.starts_with("http://") && !o.endpoint.starts_with("https://") {
        return Err("--endpoint must be an http:// or https:// URL".into());
    }
    o.query = match o.query.strip_prefix("grpc://") {
        Some(rest) => format!("http://{rest}"),
        None => o.query,
    };
    Ok(o)
}

/// Asks yes/no questions; a test substitutes scripted answers.
pub(super) trait Ask {
    fn interactive(&self) -> bool;
    fn yes(&mut self, question: &str) -> Result<bool>;
}

struct Terminal;

impl Ask for Terminal {
    fn interactive(&self) -> bool {
        std::io::stdin().is_terminal()
    }
    fn yes(&mut self, question: &str) -> Result<bool> {
        print!("{question} [y/N] ");
        std::io::stdout().flush()?;
        let mut line = String::new();
        std::io::stdin().lock().read_line(&mut line)?;
        Ok(matches!(line.trim(), "y" | "Y" | "yes"))
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Val {
    Str(String),
    Bool(bool),
}

impl std::fmt::Display for Val {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Val::Str(s) => write!(f, "{s:?}"),
            Val::Bool(b) => write!(f, "{b}"),
        }
    }
}

/// The settings `connect` owns, as (key, value). Detail keys are always written, because a
/// key left out falls through to another settings layer.
fn desired(agent: Agent, endpoint: &str, detail: bool) -> Vec<(String, Val)> {
    let traces = format!("{endpoint}/v1/traces");
    let s = |k: &str, v: &str| (k.to_string(), Val::Str(v.to_string()));
    match agent {
        Agent::ClaudeCode => {
            let flag = if detail { "1" } else { "0" };
            vec![
                s("CLAUDE_CODE_ENABLE_TELEMETRY", "1"),
                s("CLAUDE_CODE_ENHANCED_TELEMETRY_BETA", "1"),
                s("OTEL_TRACES_EXPORTER", "otlp"),
                s("OTEL_METRICS_EXPORTER", "none"),
                s("OTEL_LOGS_EXPORTER", "none"),
                s("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "http/protobuf"),
                s("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", &traces),
                s("OTEL_LOG_USER_PROMPTS", flag),
                s("OTEL_LOG_TOOL_DETAILS", flag),
                s("OTEL_LOG_TOOL_CONTENT", flag),
            ]
        }
        Agent::Codex => vec![
            ("otel.log_user_prompt".into(), Val::Bool(detail)),
            s("otel.trace_exporter.otlp-http.endpoint", &traces),
            s("otel.trace_exporter.otlp-http.protocol", "binary"),
        ],
    }
}

const RESOURCE_ATTRIBUTES: &str = "OTEL_RESOURCE_ATTRIBUTES";

fn setup_pair(pair: &str) -> Option<&str> {
    let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
    (k.trim() == "spurdb.setup").then(|| v.trim())
}

fn has_setup_tag(attrs: &str) -> bool {
    attrs.split(',').any(|p| setup_pair(p) == Some("cli"))
}

/// Sets `spurdb.setup=cli` in an OTEL_RESOURCE_ATTRIBUTES list, keeping every other pair.
fn with_setup_tag(attrs: &str) -> String {
    let mut found = false;
    let mut pairs = Vec::new();
    for p in attrs.split(',').filter(|p| !p.trim().is_empty()) {
        match setup_pair(p) {
            None => pairs.push(p.to_string()),
            Some(_) if found => {}
            Some(v) => {
                found = true;
                pairs.push(if v == "cli" {
                    p.into()
                } else {
                    "spurdb.setup=cli".into()
                });
            }
        }
    }
    if !found {
        pairs.push("spurdb.setup=cli".into());
    }
    pairs.join(",")
}

pub(super) fn config_path(agent: Agent, env: &dyn Fn(&str) -> Option<String>) -> Result<PathBuf> {
    let (dir_var, default_dir, file) = match agent {
        Agent::ClaudeCode => ("CLAUDE_CONFIG_DIR", ".claude", "settings.json"),
        Agent::Codex => ("CODEX_HOME", ".codex", "config.toml"),
    };
    let dir = match env(dir_var).filter(|d| !d.is_empty()) {
        Some(dir) => PathBuf::from(dir),
        None => PathBuf::from(env("HOME").ok_or("HOME is not set")?).join(default_dir),
    };
    Ok(dir.join(file))
}

enum Doc {
    Json(Json),
    Toml(toml_edit::DocumentMut),
}

impl Doc {
    fn load(agent: Agent, text: &str, path: &Path) -> Result<Doc> {
        let bad = |e: &dyn std::fmt::Display| format!("cannot parse {}: {e}", path.display());
        Ok(match agent {
            Agent::ClaudeCode if text.trim().is_empty() => {
                Doc::Json(Json::Object(Default::default()))
            }
            Agent::ClaudeCode => {
                let json: Json = serde_json::from_str(text).map_err(|e| bad(&e))?;
                if !json.is_object() {
                    return Err(bad(&"not a JSON object").into());
                }
                Doc::Json(json)
            }
            Agent::Codex => Doc::Toml(text.parse().map_err(|e| bad(&e))?),
        })
    }

    fn get(&self, key: &str) -> Option<Val> {
        match self {
            Doc::Json(json) => json.get("env")?.get(key).map(|v| match v {
                Json::String(s) => Val::Str(s.clone()),
                other => Val::Str(other.to_string()),
            }),
            Doc::Toml(doc) => {
                let mut item = doc.as_item();
                for part in key.split('.') {
                    item = item.get(part)?;
                }
                let v = item.as_value()?;
                Some(match v {
                    toml_edit::Value::String(s) => Val::Str(s.value().clone()),
                    toml_edit::Value::Boolean(b) => Val::Bool(*b.value()),
                    other => Val::Str(other.to_string().trim().to_string()),
                })
            }
        }
    }

    fn set(&mut self, key: &str, val: &Val) -> Result<()> {
        match self {
            Doc::Json(json) => {
                let env = json
                    .as_object_mut()
                    .expect("loaded as an object")
                    .entry("env")
                    .or_insert_with(|| Json::Object(Default::default()));
                let env = env
                    .as_object_mut()
                    .ok_or("settings.json `env` is not an object")?;
                let Val::Str(s) = val else {
                    unreachable!("Claude Code settings are strings")
                };
                env.insert(key.to_string(), Json::String(s.clone()));
            }
            Doc::Toml(doc) => {
                let (parents, leaf) = key.rsplit_once('.').expect("dotted codex key");
                let mut table = doc.as_table_mut() as &mut dyn toml_edit::TableLike;
                let mut inline = false;
                for part in parents.split('.') {
                    // toml_edit drops a Table nested in an inline table when rendering.
                    let entry = table.entry(part).or_insert_with(|| {
                        if inline {
                            toml_edit::Item::Value(toml_edit::InlineTable::new().into())
                        } else {
                            let mut t = toml_edit::Table::new();
                            t.set_implicit(true);
                            toml_edit::Item::Table(t)
                        }
                    });
                    inline = entry.is_inline_table();
                    table = entry
                        .as_table_like_mut()
                        .ok_or_else(|| format!("`{part}` in {key} is not a table"))?;
                }
                let value = match val {
                    Val::Str(s) => toml_edit::value(s.as_str()),
                    Val::Bool(b) => toml_edit::value(*b),
                };
                table.insert(leaf, value);
            }
        }
        Ok(())
    }

    fn render(&self) -> String {
        match self {
            Doc::Json(json) => {
                serde_json::to_string_pretty(json).expect("a Value always serializes") + "\n"
            }
            Doc::Toml(doc) => doc.to_string(),
        }
    }
}

/// A Codex trace exporter of another kind (otlp-grpc, or a string form) cannot coexist with
/// otlp-http; replacing it is a conflict on the whole `otel.trace_exporter`.
fn foreign_exporter(doc: &Doc) -> Option<String> {
    let Doc::Toml(doc) = doc else { return None };
    let exporter = doc.get("otel")?.get("trace_exporter")?;
    match exporter.as_table_like() {
        Some(t) if t.iter().all(|(k, _)| k == "otlp-http") => None,
        Some(t) => Some(
            t.iter()
                .map(|(kind, v)| match v.as_table_like() {
                    Some(fields) => {
                        let fields: Vec<_> = fields
                            .iter()
                            .map(|(k, v)| format!("{k} = {}", v.to_string().trim()))
                            .collect();
                        format!("{kind} ({})", fields.join(", "))
                    }
                    None => format!("{kind} = {}", v.to_string().trim()),
                })
                .collect::<Vec<_>>()
                .join("; "),
        ),
        None => Some(exporter.to_string().trim().to_string()),
    }
}

fn drop_exporter(doc: &mut Doc) {
    if let Doc::Toml(doc) = doc {
        if let Some(otel) = doc.get_mut("otel").and_then(|o| o.as_table_like_mut()) {
            otel.remove("trace_exporter");
        }
    }
}

#[derive(Debug, PartialEq)]
pub(super) struct Plan {
    pub path: PathBuf,
    pub before: String,
    pub after: String,
    pub lines: Vec<String>,
    pub kept: Vec<String>,
}

/// Merges the desired settings into `before`, asking about each conflicting value.
fn plan(o: &Options, detail: bool, path: &Path, before: &str, ask: &mut dyn Ask) -> Result<Plan> {
    let mut doc = Doc::load(o.agent, before, path)?;
    let mut want = desired(o.agent, &o.endpoint, detail);
    if let Doc::Json(json) = &doc {
        match json.get("env").and_then(|e| e.get(RESOURCE_ATTRIBUTES)) {
            None => want.push((RESOURCE_ATTRIBUTES.into(), Val::Str(with_setup_tag("")))),
            Some(Json::String(a)) => {
                want.push((RESOURCE_ATTRIBUTES.into(), Val::Str(with_setup_tag(a))))
            }
            Some(_) => {}
        }
    }
    let mut conflicts: Vec<(String, String, String)> = Vec::new();
    let foreign = foreign_exporter(&doc);
    if let Some(old) = &foreign {
        conflicts.push((
            "otel.trace_exporter".into(),
            old.clone(),
            format!("otlp-http to {}/v1/traces", o.endpoint),
        ));
    }
    for (k, v) in want.iter().filter(|(k, _)| k != RESOURCE_ATTRIBUTES) {
        if let Some(old) = doc.get(k).filter(|old| old != v) {
            if foreign.is_none() || !k.starts_with("otel.trace_exporter.") {
                conflicts.push((k.clone(), old.to_string(), v.to_string()));
            }
        }
    }
    if !conflicts.is_empty() && !o.force && !ask.interactive() {
        let keys: Vec<_> = conflicts
            .iter()
            .map(|(k, old, new)| format!("  {k}: {old} -> {new}"))
            .collect();
        return Err(format!(
            "{} already sets these differently:\n{}\nre-run in a terminal to choose per key, or pass --force to replace them",
            path.display(),
            keys.join("\n")
        )
        .into());
    }
    let mut keep = Vec::new();
    for (k, old, new) in &conflicts {
        if !o.force && !ask.yes(&format!("{k} is {old}; replace with {new}?"))? {
            keep.push(k.clone());
        }
    }
    if foreign.is_some() && !keep.iter().any(|k| k == "otel.trace_exporter") {
        drop_exporter(&mut doc);
    }
    if !export_at_risk(&keep, &[]).is_empty() {
        want.retain(|(k, _)| k != RESOURCE_ATTRIBUTES);
    }
    let is_kept = |k: &str| {
        keep.iter().any(|kk| kk == k)
            || (k.starts_with("otel.trace_exporter.")
                && keep.iter().any(|kk| kk == "otel.trace_exporter"))
    };
    let mut lines = Vec::new();
    for (k, v) in &want {
        let kept = is_kept(k);
        let old = doc.get(k);
        if kept {
            lines.push(format!(
                "  kept    {k} = {}",
                old.map_or("-".into(), |o| o.to_string())
            ));
        } else if old.as_ref() != Some(v) {
            lines.push(match &old {
                Some(old) => format!("  changed {k}: {old} -> {v}"),
                None => format!("  added   {k} = {v}"),
            });
            doc.set(k, v)?;
        }
    }
    let after = if lines.iter().any(|l| !l.starts_with("  kept")) {
        doc.render()
    } else {
        before.to_string()
    };
    let written = Doc::load(o.agent, &after, path)?;
    if let Some((k, _)) = want
        .iter()
        .find(|(k, v)| !is_kept(k) && written.get(k).as_ref() != Some(v))
    {
        return Err(format!(
            "could not merge {k} into {}; nothing was written. Edit the file by hand or move it aside and re-run",
            path.display()
        )
        .into());
    }
    Ok(Plan {
        path: path.to_path_buf(),
        before: before.to_string(),
        after,
        lines,
        kept: keep,
    })
}

/// Writes `<file>.bak-<UTC>` when the file existed, then the new text through a rename.
fn write(plan: &Plan, existed: bool) -> Result<Option<PathBuf>> {
    if let Some(dir) = plan.path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let backup = if existed {
        let stamp = chrono::Utc::now().format("%Y%m%dT%H%M%SZ");
        let mut name = plan.path.as_os_str().to_owned();
        name.push(format!(".bak-{stamp}"));
        let backup = PathBuf::from(name);
        std::fs::copy(&plan.path, &backup)?;
        Some(backup)
    } else {
        None
    };
    let target = if existed {
        std::fs::canonicalize(&plan.path)?
    } else {
        plan.path.clone()
    };
    let mut tmp = target.as_os_str().to_owned();
    tmp.push(".spurdb-tmp");
    let tmp = PathBuf::from(tmp);
    let file = std::fs::File::create(&tmp)?;
    if existed {
        file.set_permissions(std::fs::metadata(&target)?.permissions())?;
    }
    drop(file);
    std::fs::write(&tmp, &plan.after)?;
    std::fs::rename(&tmp, &target)?;
    Ok(backup)
}

/// Settings layers that override the user file, as (key, warning); connect only reports them.
fn overrides(
    o: &Options,
    detail: bool,
    env: &dyn Fn(&str) -> Option<String>,
    project_dir: &Path,
    user_file: &Path,
) -> Vec<(String, String)> {
    if o.agent != Agent::ClaudeCode {
        return Vec::new();
    }
    let want = desired(o.agent, &o.endpoint, detail);
    let mut out = Vec::new();
    for (k, v) in &want {
        if let Some(actual) = env(k).filter(|a| Val::Str(a.clone()) != *v) {
            out.push((
                k.clone(),
                format!("environment variable {k}={actual:?} overrides the file in this shell"),
            ));
        }
    }
    let untagged = |a: &str| (!has_setup_tag(a)).then(|| a.to_string());
    if let Some(actual) = env(RESOURCE_ATTRIBUTES).and_then(|a| untagged(&a)) {
        out.push((
            RESOURCE_ATTRIBUTES.into(),
            format!("environment variable {RESOURCE_ATTRIBUTES}={actual:?} drops the spurdb.setup=cli tag in this shell"),
        ));
    }
    let managed = [
        "/Library/Application Support/ClaudeCode/managed-settings.json",
        "/etc/claude-code/managed-settings.json",
    ];
    let project =
        [".claude/settings.json", ".claude/settings.local.json"].map(|f| project_dir.join(f));
    let user_file = std::fs::canonicalize(user_file).ok();
    for file in managed.iter().map(PathBuf::from).chain(project) {
        if user_file.is_some() && std::fs::canonicalize(&file).ok() == user_file {
            continue;
        }
        let Ok(text) = std::fs::read_to_string(&file) else {
            continue;
        };
        let Ok(doc) = Doc::load(Agent::ClaudeCode, &text, &file) else {
            continue;
        };
        for (k, v) in &want {
            if let Some(actual) = doc.get(k).filter(|a| a != v) {
                out.push((
                    k.clone(),
                    format!("{} sets {k}={actual} and takes precedence", file.display()),
                ));
            }
        }
        if let Some(Val::Str(actual)) = doc.get(RESOURCE_ATTRIBUTES) {
            if let Some(actual) = untagged(&actual) {
                out.push((
                    RESOURCE_ATTRIBUTES.into(),
                    format!("{} sets {RESOURCE_ATTRIBUTES}={actual:?}, dropping the spurdb.setup=cli tag", file.display()),
                ));
            }
        }
    }
    out
}

/// The detail choice already in the file, when its keys agree.
fn stored_detail(agent: Agent, text: &str, path: &Path) -> Option<bool> {
    let doc = Doc::load(agent, text, path).ok()?;
    match agent {
        Agent::ClaudeCode => {
            let prompts = doc.get("OTEL_LOG_USER_PROMPTS")?;
            for key in ["OTEL_LOG_TOOL_DETAILS", "OTEL_LOG_TOOL_CONTENT"] {
                (doc.get(key)? == prompts).then_some(())?;
            }
            match prompts {
                Val::Str(s) if s == "1" => Some(true),
                Val::Str(s) if s == "0" => Some(false),
                _ => None,
            }
        }
        Agent::Codex => match doc.get("otel.log_user_prompt")? {
            Val::Bool(b) => Some(b),
            Val::Str(_) => None,
        },
    }
}

pub(super) async fn run(o: Options) -> Result<()> {
    let env = |k: &str| std::env::var(k).ok();
    run_with(o, &env, &mut Terminal).await
}

pub(super) async fn run_with(
    o: Options,
    env: &dyn Fn(&str) -> Option<String>,
    ask: &mut dyn Ask,
) -> Result<()> {
    let path = config_path(o.agent, env)?;
    let existed = path.exists();
    let before = if existed {
        std::fs::read_to_string(&path)?
    } else {
        String::new()
    };
    let detail = match o.detail {
        Some(d) => d,
        None if ask.interactive() => ask.yes(
            "Store full prompts, tool inputs and tool output (commands, file paths, file contents, command output)? They are redacted otherwise.",
        )?,
        None => match stored_detail(o.agent, &before, &path) {
            Some(d) => {
                println!("--detail not given: keeping the stored choice ({})", if d { "yes" } else { "no" });
                d
            }
            None => {
                println!("--detail not given and no terminal to ask: prompts and tool details stay redacted");
                false
            }
        },
    };
    let plan = plan(&o, detail, &path, &before, ask)?;
    let changed = plan.after != plan.before;
    println!("{}:", path.display());
    if plan.lines.is_empty() {
        println!("  already configured");
    }
    for line in &plan.lines {
        println!("{line}");
    }
    if o.dry_run {
        println!("dry run: nothing written, no test span sent");
        return Ok(());
    }
    if changed {
        match write(&plan, existed)? {
            Some(backup) => println!(
                "wrote {} (previous version: {})",
                path.display(),
                backup.display()
            ),
            None => println!("wrote {}", path.display()),
        }
    }
    let overridden = overrides(&o, detail, env, &std::env::current_dir()?, &path);
    for (_, warning) in &overridden {
        println!("warning: {warning}");
    }
    match o.agent {
        Agent::ClaudeCode => println!("Claude Code reads these at startup: restart running sessions."),
        Agent::Codex => println!(
            "Codex traces carry no prompt text, whatever log_user_prompt says (checked with codex-cli 0.178). \
             Run `codex doctor` to confirm it accepts the file."
        ),
    }
    if !o.check {
        return Ok(());
    }
    let trace_id = check(&o.endpoint, &o.query, o.wait).await?;
    println!(
        "SpurDB is reachable and queryable: test span {trace_id} (service spurdb-connect) was written and read back."
    );
    let at_risk = export_at_risk(&plan.kept, &overridden);
    if at_risk.is_empty() {
        println!("Your agent's own spans appear after its next session.");
    } else {
        println!(
            "But {} kept or overridden, so the agent may export elsewhere or not at all.",
            at_risk.join(", ") + if at_risk.len() == 1 { " is" } else { " are" }
        );
    }
    Ok(())
}

/// Kept or overridden keys, other than the detail opt-ins and the setup tag, that can stop the agent exporting here.
fn export_at_risk(kept: &[String], overridden: &[(String, String)]) -> Vec<String> {
    let detail = [
        "OTEL_LOG_USER_PROMPTS",
        "OTEL_LOG_TOOL_DETAILS",
        "OTEL_LOG_TOOL_CONTENT",
        "otel.log_user_prompt",
        RESOURCE_ATTRIBUTES,
    ];
    let mut keys: Vec<String> = kept
        .iter()
        .chain(overridden.iter().map(|(k, _)| k))
        .filter(|k| !detail.contains(&k.as_str()))
        .cloned()
        .collect();
    keys.dedup();
    keys
}

fn random_trace_id() -> String {
    use std::hash::{BuildHasher, Hasher};
    let mut id = String::new();
    for salt in [0u64, 1] {
        let mut h = std::collections::hash_map::RandomState::new().build_hasher();
        h.write_u64(salt);
        h.write_u128(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos(),
        );
        id.push_str(&format!("{:016x}", h.finish()));
    }
    id
}

/// Sends one span through the writer and polls the query service until it is visible.
pub(super) async fn check(endpoint: &str, query: &str, budget: Duration) -> Result<String> {
    let trace_id = random_trace_id();
    let now = chrono::Utc::now()
        .timestamp_nanos_opt()
        .ok_or("system clock out of range")?;
    let body = serde_json::json!({"resourceSpans": [{
        "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "spurdb-connect"}}]},
        "scopeSpans": [{"spans": [{
            "traceId": trace_id,
            "spanId": &trace_id[..16],
            "name": "spurdb-connect.test",
            "kind": 1,
            "startTimeUnixNano": (now - 1_000_000).to_string(),
            "endTimeUnixNano": now.to_string(),
        }]}]
    }]});
    let url = format!("{endpoint}/v1/traces");
    let response = reqwest::Client::new()
        .post(&url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .body(body.to_string())
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|e| {
            if e.is_connect() || e.is_timeout() {
                format!("could not reach a SpurDB writer at {endpoint}; start it with `spurdb start-server`, or pass --endpoint")
            } else {
                format!("sending the test span to {url} failed: {e}")
            }
        })?;
    let status = response.status();
    if !status.is_success() {
        let reply = response.text().await.unwrap_or_default();
        return Err(format!(
            "{url} answered HTTP {status}, not a SpurDB writer? {}",
            reply.chars().take(300).collect::<String>()
        )
        .into());
    }
    let read = crate::dashboard::ReadClient::connect(query)
        .await
        .map_err(|e| format!("query service address {query}: {e}"))?
        .with_timeout(Duration::from_secs(5));
    let sql = format!("SELECT count(*) FROM traces WHERE trace_id = '{trace_id}'");
    let deadline = tokio::time::Instant::now() + budget;
    loop {
        let last = match read.query(&sql).await {
            Ok(batches) if count(&batches) > 0 => return Ok(trace_id),
            Ok(_) => {
                format!("the test span {trace_id} was accepted by the writer but is not visible")
            }
            Err(e) => format!(
                "could not query SpurDB at {query} ({e}); pass --query if it listens elsewhere"
            ),
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "{last} after {}s; check that the writer and query service share one storage path",
                budget.as_secs()
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn count(batches: &[arrow::record_batch::RecordBatch]) -> i64 {
    batches
        .first()
        .and_then(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<arrow::array::Int64Array>()
                .map(|a| a.value(0))
        })
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Script {
        tty: bool,
        answers: Vec<bool>,
        asked: Vec<String>,
    }

    impl Script {
        fn new(tty: bool, answers: &[bool]) -> Self {
            Self {
                tty,
                answers: answers.to_vec(),
                asked: Vec::new(),
            }
        }
    }

    impl Ask for Script {
        fn interactive(&self) -> bool {
            self.tty
        }
        fn yes(&mut self, question: &str) -> Result<bool> {
            self.asked.push(question.to_string());
            Ok(self.answers.remove(0))
        }
    }

    fn opts(agent: Agent, args: &[&str]) -> Options {
        let name = if agent == Agent::Codex {
            "codex"
        } else {
            "claude-code"
        };
        let all: Vec<String> = std::iter::once(name)
            .chain(args.iter().copied())
            .map(String::from)
            .collect();
        parse(&all).unwrap()
    }

    fn merge(agent: Agent, args: &[&str], before: &str, ask: &mut Script) -> Result<Plan> {
        let o = opts(agent, args);
        plan(&o, o.detail.unwrap_or(false), Path::new("cfg"), before, ask)
    }

    fn env_of(text: &str) -> serde_json::Map<String, Json> {
        serde_json::from_str::<Json>(text).unwrap()["env"]
            .as_object()
            .unwrap()
            .clone()
    }

    #[test]
    fn claude_code_adds_every_key_and_keeps_unrelated_settings() {
        let before = r#"{"model": "opus", "env": {"MY_VAR": "x"}, "hooks": {"Stop": []}}"#;
        let p = merge(
            Agent::ClaudeCode,
            &["--detail", "yes"],
            before,
            &mut Script::new(false, &[]),
        )
        .unwrap();
        let after: Json = serde_json::from_str(&p.after).unwrap();
        assert_eq!(after["model"], "opus");
        assert_eq!(after["hooks"], serde_json::json!({"Stop": []}));
        let env = env_of(&p.after);
        assert_eq!(env["MY_VAR"], "x");
        assert_eq!(
            env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"],
            "http://127.0.0.1:4318/v1/traces"
        );
        assert_eq!(env["OTEL_LOG_USER_PROMPTS"], "1");
        assert_eq!(env["OTEL_LOG_TOOL_DETAILS"], "1");
        assert_eq!(env["OTEL_LOG_TOOL_CONTENT"], "1");
        assert_eq!(env.len(), 12, "{env:?}");
        let keys: Vec<_> = after.as_object().unwrap().keys().cloned().collect();
        assert_eq!(keys, ["model", "env", "hooks"], "key order is preserved");
    }

    fn resource_attrs_after(before_attrs: Option<&str>) -> (String, Plan) {
        let before = match before_attrs {
            Some(a) => serde_json::json!({"env": {"OTEL_RESOURCE_ATTRIBUTES": a}}).to_string(),
            None => String::new(),
        };
        let mut ask = Script::new(false, &[]);
        let p = merge(Agent::ClaudeCode, &["--detail", "no"], &before, &mut ask).unwrap();
        assert!(
            ask.asked.is_empty(),
            "a resource attribute merge is not a conflict"
        );
        let attrs = env_of(&p.after)["OTEL_RESOURCE_ATTRIBUTES"]
            .as_str()
            .unwrap()
            .to_string();
        (attrs, p)
    }

    #[test]
    fn claude_code_tags_the_setup_and_keeps_other_resource_attributes() {
        assert_eq!(resource_attrs_after(None).0, "spurdb.setup=cli");
        assert_eq!(
            resource_attrs_after(Some("team=infra,service.namespace=dev")).0,
            "team=infra,service.namespace=dev,spurdb.setup=cli"
        );
        assert_eq!(
            resource_attrs_after(Some("spurdb.setup=old,team=infra")).0,
            "spurdb.setup=cli,team=infra"
        );
        let (attrs, _) = resource_attrs_after(Some("spurdb.setup=cli,team=infra"));
        assert_eq!(
            attrs, "spurdb.setup=cli,team=infra",
            "an existing tag is not moved"
        );
        let (_, p) = resource_attrs_after(Some("team=infra, spurdb.setup=cli"));
        assert!(
            !p.lines
                .iter()
                .any(|l| l.contains("OTEL_RESOURCE_ATTRIBUTES")),
            "spacing is kept: {:?}",
            p.lines
        );
        assert_eq!(
            resource_attrs_after(Some("spurdb.setup=a,x=1,spurdb.setup=b")).0,
            "spurdb.setup=cli,x=1"
        );
    }

    #[test]
    fn the_tag_is_skipped_when_the_export_settings_are_kept() {
        let mut no = Script::new(true, &[false]);
        let p = merge(
            Agent::ClaudeCode,
            &["--detail", "yes"],
            HAND_WRITTEN,
            &mut no,
        )
        .unwrap();
        assert!(
            !env_of(&p.after).contains_key("OTEL_RESOURCE_ATTRIBUTES"),
            "spans going to a kept endpoint were not set up by connect"
        );
    }

    #[test]
    fn a_non_string_resource_attributes_value_is_left_alone() {
        let before = r#"{"env": {"OTEL_RESOURCE_ATTRIBUTES": null}}"#;
        let p = merge(
            Agent::ClaudeCode,
            &["--detail", "no"],
            before,
            &mut Script::new(false, &[]),
        )
        .unwrap();
        assert_eq!(env_of(&p.after)["OTEL_RESOURCE_ATTRIBUTES"], Json::Null);
    }

    #[test]
    fn an_override_that_drops_the_tag_is_named_but_does_not_risk_export() {
        let o = opts(Agent::ClaudeCode, &[]);
        let nowhere = scratch("no-project");
        let user = nowhere.join("settings.json");
        let shell = |v: &'static str| {
            move |k: &str| (k == "OTEL_RESOURCE_ATTRIBUTES").then(|| v.to_string())
        };
        let found = overrides(&o, false, &shell("team=x"), &nowhere, &user);
        let keys: Vec<_> = found.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(keys, ["OTEL_RESOURCE_ATTRIBUTES"], "{found:?}");
        assert!(export_at_risk(&[], &found).is_empty());
        let tagged = shell("team=x, spurdb.setup=cli");
        assert!(overrides(&o, false, &tagged, &nowhere, &user).is_empty());
        std::fs::create_dir_all(nowhere.join(".claude")).unwrap();
        std::fs::write(
            nowhere.join(".claude/settings.json"),
            r#"{"env": {"OTEL_RESOURCE_ATTRIBUTES": "team=y"}}"#,
        )
        .unwrap();
        let found = overrides(&o, false, &|_| None, &nowhere, &user);
        assert!(found[0].1.contains("team=y"), "{found:?}");
        std::fs::remove_dir_all(&nowhere).unwrap();
    }

    #[test]
    fn a_tagged_file_reruns_unchanged() {
        let (attrs, first) = resource_attrs_after(Some("team=infra"));
        assert_eq!(attrs, "team=infra,spurdb.setup=cli");
        let again = merge(
            Agent::ClaudeCode,
            &["--detail", "no"],
            &first.after,
            &mut Script::new(false, &[]),
        )
        .unwrap();
        assert_eq!(again.after, first.after);
        assert!(again.lines.is_empty(), "{:?}", again.lines);
    }

    #[test]
    fn codex_gets_no_setup_tag() {
        let p = merge(
            Agent::Codex,
            &["--detail", "no"],
            "",
            &mut Script::new(false, &[]),
        )
        .unwrap();
        assert!(!p.after.contains("spurdb.setup"), "{}", p.after);
    }

    #[test]
    fn detail_no_writes_explicit_zeros_not_absent_keys() {
        let p = merge(
            Agent::ClaudeCode,
            &["--detail", "no"],
            "",
            &mut Script::new(false, &[]),
        )
        .unwrap();
        let env = env_of(&p.after);
        assert_eq!(env["OTEL_LOG_USER_PROMPTS"], "0");
        assert_eq!(env["OTEL_LOG_TOOL_DETAILS"], "0");
        assert_eq!(env["OTEL_LOG_TOOL_CONTENT"], "0");
        let p = merge(
            Agent::Codex,
            &["--detail", "no"],
            "",
            &mut Script::new(false, &[]),
        )
        .unwrap();
        assert!(p.after.contains("log_user_prompt = false"), "{}", p.after);
    }

    #[test]
    fn a_second_run_changes_nothing() {
        for agent in [Agent::ClaudeCode, Agent::Codex] {
            let first = merge(
                agent,
                &["--detail", "yes"],
                "",
                &mut Script::new(false, &[]),
            )
            .unwrap();
            let again = merge(
                agent,
                &["--detail", "yes"],
                &first.after,
                &mut Script::new(false, &[]),
            )
            .unwrap();
            assert_eq!(again.after, first.after, "{agent:?}");
            assert!(again.lines.is_empty(), "{agent:?}: {:?}", again.lines);
        }
    }

    // The shape of a hand-written setup: an old endpoint, prompts on, tool details missing.
    const HAND_WRITTEN: &str = r#"{"env": {"OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": "http://10.0.0.9:4318/v1/traces", "OTEL_LOG_USER_PROMPTS": "1"}}"#;

    #[test]
    fn a_conflict_without_a_terminal_refuses_and_names_the_key() {
        let err = merge(
            Agent::ClaudeCode,
            &["--detail", "yes"],
            HAND_WRITTEN,
            &mut Script::new(false, &[]),
        )
        .unwrap_err()
        .to_string();
        assert!(err.contains("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"), "{err}");
        assert!(err.contains("10.0.0.9"), "{err}");
        assert!(
            !err.contains("OTEL_LOG_USER_PROMPTS"),
            "an equal value is not a conflict: {err}"
        );
        assert!(err.contains("--force"), "{err}");
    }

    #[test]
    fn a_conflict_in_a_terminal_is_asked_per_key() {
        let mut yes = Script::new(true, &[true]);
        let p = merge(
            Agent::ClaudeCode,
            &["--detail", "yes"],
            HAND_WRITTEN,
            &mut yes,
        )
        .unwrap();
        assert_eq!(yes.asked.len(), 1, "{:?}", yes.asked);
        assert!(yes.asked[0].contains("10.0.0.9"));
        assert_eq!(
            env_of(&p.after)["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"],
            "http://127.0.0.1:4318/v1/traces"
        );

        let mut no = Script::new(true, &[false]);
        let p = merge(
            Agent::ClaudeCode,
            &["--detail", "yes"],
            HAND_WRITTEN,
            &mut no,
        )
        .unwrap();
        let env = env_of(&p.after);
        assert_eq!(
            env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"],
            "http://10.0.0.9:4318/v1/traces"
        );
        assert_eq!(
            env["OTEL_LOG_TOOL_DETAILS"], "1",
            "other keys are still written"
        );
        assert!(
            p.lines.iter().any(|l| l.starts_with("  kept")),
            "{:?}",
            p.lines
        );
    }

    #[test]
    fn force_replaces_without_asking() {
        let mut ask = Script::new(false, &[]);
        let p = merge(
            Agent::ClaudeCode,
            &["--detail", "no", "--force"],
            HAND_WRITTEN,
            &mut ask,
        )
        .unwrap();
        assert!(ask.asked.is_empty());
        let env = env_of(&p.after);
        assert_eq!(
            env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"],
            "http://127.0.0.1:4318/v1/traces"
        );
        assert_eq!(env["OTEL_LOG_USER_PROMPTS"], "0");
    }

    #[test]
    fn codex_keeps_comments_and_writes_the_table_form() {
        let before =
            "# my codex config\nmodel = \"gpt-5\"\n\n[tui]\nnotifications = true # keep me\n";
        let p = merge(
            Agent::Codex,
            &["--detail", "yes"],
            before,
            &mut Script::new(false, &[]),
        )
        .unwrap();
        assert!(p.after.starts_with(before), "{}", p.after);
        assert!(
            p.after.contains("[otel]\nlog_user_prompt = true\n"),
            "{}",
            p.after
        );
        assert!(p.after.contains(
            "[otel.trace_exporter.otlp-http]\nendpoint = \"http://127.0.0.1:4318/v1/traces\"\nprotocol = \"binary\"\n"
        ), "{}", p.after);
        assert!(
            !p.after.contains("[otel.trace_exporter]\n"),
            "no empty parent header: {}",
            p.after
        );
    }

    #[test]
    fn codex_updates_an_inline_exporter_in_place() {
        let before = "[otel]\ntrace_exporter = { otlp-http = { endpoint = \"http://127.0.0.1:4318/v1/traces\", protocol = \"binary\" } }\n";
        let p = merge(
            Agent::Codex,
            &["--detail", "no"],
            before,
            &mut Script::new(false, &[]),
        )
        .unwrap();
        assert_eq!(p.lines, ["  added   otel.log_user_prompt = false"]);
        assert!(
            p.after.contains("trace_exporter = { otlp-http"),
            "{}",
            p.after
        );
    }

    fn assert_codex_configured(after: &str, detail: bool) {
        let doc = Doc::load(Agent::Codex, after, Path::new("cfg")).unwrap();
        for (k, v) in desired(Agent::Codex, "http://127.0.0.1:4318", detail) {
            assert_eq!(doc.get(&k), Some(v), "{k} in:\n{after}");
        }
    }

    #[test]
    fn codex_inline_otel_tables_get_the_exporter() {
        for before in [
            "otel = { environment = \"dev\" }\n",
            "[otel]\ntrace_exporter = {}\n",
        ] {
            let p = merge(
                Agent::Codex,
                &["--detail", "no"],
                before,
                &mut Script::new(false, &[]),
            )
            .unwrap();
            assert_codex_configured(&p.after, false);
        }
        let grpc = "otel = { trace_exporter = { otlp-grpc = { endpoint = \"http://c:4317\" } } }\n";
        let p = merge(
            Agent::Codex,
            &["--detail", "no", "--force"],
            grpc,
            &mut Script::new(false, &[]),
        )
        .unwrap();
        assert_codex_configured(&p.after, false);
        assert!(!p.after.contains("otlp-grpc"), "{}", p.after);
    }

    #[test]
    fn codex_another_exporter_kind_is_one_conflict() {
        let both = "[otel.trace_exporter.otlp-grpc]\nendpoint = \"http://collector:4317\"\n\
                    [otel.trace_exporter.otlp-http]\nendpoint = \"http://old:4318/v1/traces\"\n";
        let err = merge(Agent::Codex, &[], both, &mut Script::new(false, &[]))
            .unwrap_err()
            .to_string();
        assert_eq!(err.matches(" -> ").count(), 1, "{err}");
        let mut ask = Script::new(true, &[true]);
        merge(Agent::Codex, &[], both, &mut ask).unwrap();
        assert_eq!(ask.asked.len(), 1, "{:?}", ask.asked);

        let before = "[otel.trace_exporter.otlp-grpc]\nendpoint = \"http://collector:4317\"\n";
        let err = merge(Agent::Codex, &[], before, &mut Script::new(false, &[]))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("otel.trace_exporter:") && err.contains("collector:4317"),
            "{err}"
        );
        let p = merge(
            Agent::Codex,
            &["--force"],
            before,
            &mut Script::new(false, &[]),
        )
        .unwrap();
        assert!(!p.after.contains("otlp-grpc"), "{}", p.after);
        assert!(
            p.after.contains("[otel.trace_exporter.otlp-http]"),
            "{}",
            p.after
        );
        let mut no = Script::new(true, &[false]);
        let kept = merge(Agent::Codex, &[], before, &mut no).unwrap();
        assert!(
            kept.after.contains("otlp-grpc") && !kept.after.contains("otlp-http"),
            "{}",
            kept.after
        );
    }

    #[test]
    fn config_path_honours_the_agents_own_directory_variable() {
        let env = |vars: &'static [(&'static str, &'static str)]| {
            move |k: &str| {
                vars.iter()
                    .find(|(n, _)| *n == k)
                    .map(|(_, v)| v.to_string())
            }
        };
        let home = env(&[("HOME", "/h")]);
        assert_eq!(
            config_path(Agent::ClaudeCode, &home).unwrap(),
            Path::new("/h/.claude/settings.json")
        );
        assert_eq!(
            config_path(Agent::Codex, &home).unwrap(),
            Path::new("/h/.codex/config.toml")
        );
        let own = env(&[
            ("HOME", "/h"),
            ("CLAUDE_CONFIG_DIR", "/c"),
            ("CODEX_HOME", "/x"),
        ]);
        assert_eq!(
            config_path(Agent::ClaudeCode, &own).unwrap(),
            Path::new("/c/settings.json")
        );
        assert_eq!(
            config_path(Agent::Codex, &own).unwrap(),
            Path::new("/x/config.toml")
        );
        assert!(config_path(Agent::Codex, &env(&[])).is_err());
    }

    #[test]
    fn parse_flags_and_reject_bad_input() {
        let o = opts(
            Agent::Codex,
            &[
                "--endpoint",
                "http://h:1/",
                "--query",
                "grpc://h:2",
                "--dry-run",
                "--no-check",
            ],
        );
        assert_eq!(o.endpoint, "http://h:1");
        assert_eq!(o.query, "http://h:2");
        assert!(o.dry_run && !o.check && !o.force && o.detail.is_none());
        assert_eq!(o.wait, Duration::from_secs(30));
        let s = |v: &[&str]| v.iter().map(|a| a.to_string()).collect::<Vec<_>>();
        for bad in [
            &[][..],
            &["cursor"],
            &["codex", "--detail", "maybe"],
            &["codex", "--endpoint", "h:1"],
            &["codex", "--x"],
            &["codex", "--query"],
        ] {
            assert!(parse(&s(bad)).is_err(), "{bad:?}");
        }
    }

    fn scratch(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("spurdb-connect-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn dry_run_writes_nothing_and_a_write_keeps_a_backup() {
        let home = scratch("home");
        let file = home.join(".claude/settings.json");
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, r#"{"model": "opus"}"#).unwrap();
        let h = home.to_string_lossy().to_string();
        let env = move |k: &str| (k == "HOME").then(|| h.clone());
        let mut ask = Script::new(false, &[]);
        run_with(
            opts(Agent::ClaudeCode, &["--detail", "no", "--dry-run"]),
            &env,
            &mut ask,
        )
        .await
        .unwrap();
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            r#"{"model": "opus"}"#
        );
        assert_eq!(
            std::fs::read_dir(file.parent().unwrap()).unwrap().count(),
            1
        );

        run_with(
            opts(Agent::ClaudeCode, &["--detail", "no", "--no-check"]),
            &env,
            &mut ask,
        )
        .await
        .unwrap();
        assert_eq!(
            env_of(&std::fs::read_to_string(&file).unwrap())["OTEL_LOG_USER_PROMPTS"],
            "0"
        );
        let backups: Vec<_> = std::fs::read_dir(file.parent().unwrap())
            .unwrap()
            .flatten()
            .filter(|e| {
                e.file_name()
                    .to_string_lossy()
                    .starts_with("settings.json.bak-")
            })
            .collect();
        assert_eq!(backups.len(), 1);
        assert_eq!(
            std::fs::read_to_string(backups[0].path()).unwrap(),
            r#"{"model": "opus"}"#
        );

        run_with(
            opts(Agent::ClaudeCode, &["--detail", "no", "--no-check"]),
            &env,
            &mut ask,
        )
        .await
        .unwrap();
        assert_eq!(
            std::fs::read_dir(file.parent().unwrap()).unwrap().count(),
            2,
            "an unchanged re-run writes no backup"
        );
        std::fs::remove_dir_all(&home).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn a_write_keeps_the_file_mode_and_a_symlink() {
        use std::os::unix::fs::PermissionsExt;
        let dir = scratch("mode");
        let plain = dir.join("plain.json");
        let real = dir.join("dotfiles/settings.json");
        let link = dir.join(".claude/settings.json");
        std::fs::create_dir_all(real.parent().unwrap()).unwrap();
        std::fs::create_dir_all(link.parent().unwrap()).unwrap();
        for file in [&plain, &real] {
            std::fs::write(file, "{}").unwrap();
            std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        std::os::unix::fs::symlink(&real, &link).unwrap();
        for (path, target) in [(&plain, &plain), (&link, &real)] {
            let plan = Plan {
                path: path.clone(),
                before: "{}".into(),
                after: "{\"a\": 1}\n".into(),
                lines: Vec::new(),
                kept: Vec::new(),
            };
            let backup = write(&plan, true).unwrap().unwrap();
            assert_eq!(std::fs::read_to_string(backup).unwrap(), "{}");
            assert_eq!(std::fs::read_to_string(target).unwrap(), "{\"a\": 1}\n");
            let mode = std::fs::metadata(target).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "{}", path.display());
        }
        assert!(std::fs::symlink_metadata(&link)
            .unwrap()
            .file_type()
            .is_symlink());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_stored_choice_needs_every_claude_detail_key_to_agree() {
        let stored = |env: &str| {
            stored_detail(
                Agent::ClaudeCode,
                &format!(r#"{{"env": {{{env}}}}}"#),
                Path::new("cfg"),
            )
        };
        let all = |v: &str| {
            format!(
                r#""OTEL_LOG_USER_PROMPTS": "{v}", "OTEL_LOG_TOOL_DETAILS": "{v}", "OTEL_LOG_TOOL_CONTENT": "{v}""#
            )
        };
        assert_eq!(stored(&all("1")), Some(true));
        assert_eq!(stored(&all("0")), Some(false));
        let two = r#""OTEL_LOG_USER_PROMPTS": "1", "OTEL_LOG_TOOL_DETAILS": "1""#;
        assert_eq!(
            stored(two),
            None,
            "an older two-key yes does not cover tool content"
        );
        assert_eq!(
            stored(&format!(r#"{two}, "OTEL_LOG_TOOL_CONTENT": "0""#)),
            None
        );
    }

    #[tokio::test]
    async fn the_detail_question_names_tool_output() {
        let home = scratch("question");
        let h = home.to_string_lossy().to_string();
        let env = move |k: &str| (k == "HOME").then(|| h.clone());
        let mut ask = Script::new(true, &[false]);
        run_with(opts(Agent::ClaudeCode, &["--no-check"]), &env, &mut ask)
            .await
            .unwrap();
        assert!(ask.asked[0].contains("tool output"), "{:?}", ask.asked);
        std::fs::remove_dir_all(&home).unwrap();
    }

    #[tokio::test]
    async fn a_rerun_without_detail_keeps_the_stored_choice() {
        for (agent, file) in [
            (Agent::ClaudeCode, ".claude/settings.json"),
            (Agent::Codex, ".codex/config.toml"),
        ] {
            let home = scratch(&format!("detail-{agent:?}"));
            let h = home.to_string_lossy().to_string();
            let env = move |k: &str| (k == "HOME").then(|| h.clone());
            let mut ask = Script::new(false, &[]);
            run_with(
                opts(agent, &["--detail", "yes", "--no-check"]),
                &env,
                &mut ask,
            )
            .await
            .unwrap();
            let first = std::fs::read_to_string(home.join(file)).unwrap();
            run_with(opts(agent, &["--no-check"]), &env, &mut ask)
                .await
                .unwrap();
            assert_eq!(std::fs::read_to_string(home.join(file)).unwrap(), first);
            std::fs::remove_dir_all(&home).unwrap();
        }
    }

    #[test]
    fn overrides_name_other_layers_but_not_the_user_file_itself() {
        let o = opts(Agent::ClaudeCode, &[]);
        let project = scratch("project");
        let user = scratch("user").join(".claude/settings.json");
        std::fs::create_dir_all(project.join(".claude")).unwrap();
        std::fs::create_dir_all(user.parent().unwrap()).unwrap();
        std::fs::write(
            project.join(".claude/settings.json"),
            r#"{"env": {"OTEL_TRACES_EXPORTER": "none", "OTEL_LOGS_EXPORTER": "none"}}"#,
        )
        .unwrap();
        std::fs::write(&user, r#"{"env": {"OTEL_LOG_USER_PROMPTS": "1"}}"#).unwrap();
        let env = |k: &str| {
            (k == "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").then(|| "http://elsewhere/v1/traces".into())
        };
        let found = overrides(&o, false, &env, &project, &user);
        let keys: Vec<_> = found.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(
            keys,
            ["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "OTEL_TRACES_EXPORTER"],
            "{found:?}"
        );
        let home = user.parent().unwrap().parent().unwrap();
        assert!(
            overrides(&o, false, &|_| None, home, &user).is_empty(),
            "run from $HOME, the project file is the user file"
        );
        assert!(export_at_risk(&[], &found).contains(&"OTEL_TRACES_EXPORTER".to_string()));
        let detail_only = [("OTEL_LOG_USER_PROMPTS".to_string(), String::new())];
        assert!(export_at_risk(&["otel.log_user_prompt".into()], &detail_only).is_empty());
        let content = [("OTEL_LOG_TOOL_CONTENT".to_string(), String::new())];
        assert!(export_at_risk(&["OTEL_LOG_TOOL_CONTENT".into()], &content).is_empty());
        assert_eq!(
            export_at_risk(&["otel.trace_exporter".into()], &[]),
            ["otel.trace_exporter"]
        );
        std::fs::remove_dir_all(&project).unwrap();
        std::fs::remove_dir_all(home).unwrap();
    }

    #[tokio::test]
    async fn check_names_the_unreachable_writer() {
        let free = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let err = check(
            &format!("http://{free}"),
            "http://127.0.0.1:1",
            Duration::from_secs(1),
        )
        .await
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("could not reach a SpurDB writer") && err.contains(&free.to_string()),
            "{err}"
        );
    }
}
