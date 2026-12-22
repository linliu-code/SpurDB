// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! `spurdb run -- <command>`: runs a data job an agent started, with OpenLineage pointed at
//! SpurDB and the agent's tool call as the parent run. See docs/storage-and-data-models.md#agent-write-lineage.

use std::path::{Path, PathBuf};

use crate::writer::lineage::NAMESPACE;

const SPARK: [&str; 4] = ["spark-submit", "spark-sql", "pyspark", "spark-shell"];

/// The command with the lineage settings added after the program name.
pub(super) fn with_lineage(
    command: &[String],
    traceparent: Option<&str>,
    url: &str,
) -> Result<Vec<String>, String> {
    let (program, rest) = command
        .split_first()
        .ok_or("usage: spurdb run -- <spark-submit|spark-sql|pyspark|spark-shell> ARGS")?;
    let base = std::path::Path::new(program)
        .file_name()
        .and_then(|f| f.to_str())
        .unwrap_or_default();
    if !SPARK.contains(&base) {
        return Err(format!(
            "spurdb run supports {}, not {base:?}",
            SPARK.join(", ")
        ));
    }
    // Refusing beats running untracked: a write with no lineage cannot be found to revert.
    let tp = traceparent.ok_or("TRACEPARENT is not set; run this from an agent's tool call")?;
    let (trace, span) = parse_traceparent(tp)?;
    let run_id = format!(
        "{}-{}-{}-{}-{}",
        &trace[..8],
        &trace[8..12],
        &trace[12..16],
        &trace[16..20],
        &trace[20..]
    );
    const LISTENER: &str = "io.openlineage.spark.agent.OpenLineageSparkListener";
    let mut kept = Vec::with_capacity(rest.len());
    let mut listeners = vec![];
    let mut it = rest.iter();
    // Options precede the application; what follows it is the job's own arguments.
    while let Some(arg) = it.next() {
        let conf = match arg.as_str() {
            "--conf" | "-c" => it.next().map(|v| (arg.as_str(), v.as_str())),
            a => a.strip_prefix("--conf=").map(|v| ("--conf", v)),
        };
        if let Some((flag, kv)) = conf {
            if connects_remotely(flag, kv) {
                return Err(shared_session(kv));
            }
            if let Some(l) = kv.strip_prefix("spark.extraListeners=") {
                listeners.extend(l.split(',').map(str::to_string));
            } else if kv.starts_with("spark.openlineage.") {
                return Err(format!("{kv} would override spurdb run's lineage settings"));
            } else {
                kept.extend([flag.to_string(), kv.to_string()]);
            }
            continue;
        }
        let (flag, inline) = match arg.split_once('=') {
            Some((f, v)) => (f, Some(v)),
            None => (arg.as_str(), None),
        };
        if matches!(flag, "--remote" | "--master") {
            let value = inline.or_else(|| it.as_slice().first().map(String::as_str));
            if connects_remotely(flag, value.unwrap_or_default()) {
                return Err(shared_session(arg));
            }
        }
        kept.push(arg.clone());
        if !arg.starts_with('-') {
            kept.extend(it.cloned());
            break;
        }
        if takes_value(arg) {
            kept.extend(it.next().cloned());
        }
    }
    listeners.retain(|l| !l.is_empty() && l != LISTENER);
    listeners.push(LISTENER.into());
    let confs = [
        ("spark.extraListeners", listeners.join(",")),
        ("spark.openlineage.transport.type", "http".into()),
        ("spark.openlineage.transport.url", url.into()),
        (
            "spark.openlineage.transport.endpoint",
            "/api/v1/lineage".into(),
        ),
        ("spark.openlineage.parentJobNamespace", NAMESPACE.into()),
        ("spark.openlineage.parentJobName", span.clone()),
        ("spark.openlineage.parentRunId", run_id.clone()),
        ("spark.openlineage.rootParentJobNamespace", NAMESPACE.into()),
        ("spark.openlineage.rootParentJobName", span),
        ("spark.openlineage.rootParentRunId", run_id),
    ];
    let mut out = vec![program.clone()];
    for (k, v) in confs {
        out.extend(["--conf".to_string(), format!("{k}={v}")]);
    }
    out.extend(kept);
    Ok(out)
}

/// spark-submit's options without a value; every other option takes one.
fn takes_value(arg: &str) -> bool {
    const FLAGS: [&str; 9] = [
        "--load-spark-defaults",
        "--verbose",
        "-v",
        "--version",
        "--help",
        "-h",
        "--supervise",
        "--silent",
        "-S",
    ];
    !arg.contains('=') && !FLAGS.contains(&arg)
}

/// `00-<trace>-<span>-<flags>` (W3C), as Claude Code sets it for each tool call.
fn parse_traceparent(tp: &str) -> Result<(String, String), String> {
    let parts: Vec<_> = tp.trim().split('-').collect();
    let ok = |s: &str, n| {
        s.len() == n && s.bytes().all(|b| b.is_ascii_hexdigit()) && s.bytes().any(|b| b != b'0')
    };
    match parts.as_slice() {
        [_, trace, span, _] if ok(trace, 32) && ok(span, 16) => {
            Ok((trace.to_ascii_lowercase(), span.to_ascii_lowercase()))
        }
        _ => Err(format!("TRACEPARENT {tp:?} is not a W3C traceparent")),
    }
}

/// Spark also reads the master and mode from its environment and properties files.
pub(super) fn refuse_spark_connect_outside_argv(
    command: &[String],
    env: impl Fn(&str) -> Option<String>,
    read: impl Fn(&Path) -> Option<String>,
) -> Result<(), String> {
    let set = |k: &str| env(k).filter(|v| !v.is_empty());
    if let Some(r) = set("SPARK_REMOTE") {
        return Err(shared_session(&format!("SPARK_REMOTE={r}")));
    }
    if let Some(m) = set("MASTER").filter(|m| m.starts_with("sc://")) {
        return Err(shared_session(&format!("MASTER={m}")));
    }
    let mut files = vec![];
    let mut it = command.iter().skip(1);
    while let Some(arg) = it.next() {
        if arg == "--properties-file" {
            files.extend(it.next().map(PathBuf::from));
        } else if let Some(f) = arg.strip_prefix("--properties-file=") {
            files.push(f.into());
        } else if !arg.starts_with('-') {
            break;
        } else if takes_value(arg) {
            it.next();
        }
    }
    let conf_dir = set("SPARK_CONF_DIR")
        .map(PathBuf::from)
        .or_else(|| set("SPARK_HOME").map(|h| Path::new(&h).join("conf")))
        .or_else(|| {
            let program = locate(command.first()?, env("PATH").as_deref())?;
            Some(program.parent()?.join("../conf"))
        });
    files.extend(conf_dir.map(|d| d.join("spark-defaults.conf")));
    for file in files {
        let Some(text) = read(&file) else { continue };
        for (k, v) in properties(&text) {
            let kv = format!("{k}={v}");
            if connects_remotely("--conf", &kv) {
                return Err(shared_session(&format!("{kv} in {}", file.display())));
            }
        }
    }
    Ok(())
}

/// java.util.Properties lines, as Spark reads them: `k v`, `k=v`, `k:v`, escapes, `\` continues a line.
fn properties(text: &str) -> Vec<(String, String)> {
    const WS: [char; 3] = [' ', '\t', '\x0c'];
    let mut out = vec![];
    let mut logical = String::new();
    let normalized = text.replace("\r\n", "\n");
    let mut flush = |entry: String| {
        let mut escaped = false;
        let end = entry
            .char_indices()
            .find(|&(_, c)| {
                let sep = !escaped && (c == '=' || c == ':' || WS.contains(&c));
                escaped = !escaped && c == '\\';
                sep
            })
            .map_or(entry.len(), |(i, _)| i);
        let (k, rest) = entry.split_at(end);
        let rest = rest.trim_start_matches(WS);
        let rest = rest.strip_prefix(['=', ':']).unwrap_or(rest);
        let v = rest.trim_start_matches(WS);
        if !k.is_empty() {
            out.push((unescape(k), unescape(v).trim().to_string()));
        }
    };
    for line in normalized.split(['\n', '\r']) {
        let line = line.trim_start_matches(WS);
        if logical.is_empty() && (line.is_empty() || line.starts_with(['#', '!'])) {
            continue;
        }
        let trailing = line.len() - line.trim_end_matches('\\').len();
        if trailing % 2 == 1 {
            logical.push_str(&line[..line.len() - 1]);
            continue;
        }
        logical.push_str(line);
        flush(std::mem::take(&mut logical));
    }
    if !logical.is_empty() {
        flush(logical);
    }
    out
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('f') => out.push('\x0c'),
            Some('u') => {
                let hex: String = chars.by_ref().take(4).collect();
                out.extend(u32::from_str_radix(&hex, 16).ok().and_then(char::from_u32));
            }
            Some(other) => out.push(other),
            None => {}
        }
    }
    out
}

#[cfg(unix)]
fn is_executable(p: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;
    std::fs::metadata(p).is_ok_and(|m| m.is_file() && m.permissions().mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn is_executable(p: &Path) -> bool {
    p.is_file()
}

/// The launcher's real path, so its `../conf` is Spark's even through a symlink on PATH.
fn locate(program: &str, path: Option<&str>) -> Option<PathBuf> {
    if program.contains('/') {
        return Some(program.into());
    }
    std::env::split_paths(path?)
        .map(|d| d.join(program))
        .find(|p| is_executable(p))
        .and_then(|p| p.canonicalize().ok())
}

/// Every commit in a shared application carries its app id, so the revert would claim them all.
fn shared_session(what: &str) -> String {
    format!(
        "{what} runs on a shared Spark Connect server; spurdb run needs its own Spark application"
    )
}

fn connects_remotely(flag: &str, value: &str) -> bool {
    let kv = |k: &str| value.strip_prefix(k).and_then(|v| v.strip_prefix('='));
    match flag {
        "--remote" => true,
        "--master" => value.starts_with("sc://"),
        _ => {
            kv("spark.remote").is_some()
                || kv("spark.master").is_some_and(|m| m.starts_with("sc://"))
                || kv("spark.api.mode").is_some_and(|m| m.eq_ignore_ascii_case("connect"))
        }
    }
}

/// Runs the command with lineage on and exits with its status.
pub(super) fn run(command: &[String]) -> Result<std::process::ExitStatus, String> {
    let url =
        std::env::var("SPURDB_LINEAGE_URL").unwrap_or_else(|_| "http://127.0.0.1:4318".into());
    let tp = std::env::var("TRACEPARENT").ok();
    refuse_spark_connect_outside_argv(
        command,
        |k| std::env::var(k).ok(),
        |p| std::fs::read_to_string(p).ok(),
    )?;
    let argv = with_lineage(command, tp.as_deref(), &url)?;
    std::process::Command::new(&argv[0])
        .args(&argv[1..])
        .status()
        .map_err(|e| format!("{}: {e}", argv[0]))
}

#[cfg(test)]
mod tests {
    use super::*;

    const TP: &str = "00-0807b9ea03f0e4d8c54908749c9350b8-1d3bb9877134f5cc-01";

    fn args(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn conf(out: &[String], key: &str) -> Option<String> {
        out.windows(2)
            .find(|w| w[0] == "--conf" && w[1].starts_with(&format!("{key}=")))
            .map(|w| w[1][key.len() + 1..].to_string())
    }

    #[test]
    fn a_spark_job_reports_to_spurdb_under_the_agent_tool_call() {
        let out = with_lineage(
            &args(&[
                "/opt/spark/bin/spark-submit",
                "--master",
                "local[2]",
                "job.py",
                "--x",
            ]),
            Some(TP),
            "http://127.0.0.1:4318",
        )
        .unwrap();
        assert_eq!(out[0], "/opt/spark/bin/spark-submit");
        assert_eq!(
            &out[out.len() - 4..],
            &args(&["--master", "local[2]", "job.py", "--x"])
        );
        for (k, v) in [
            (
                "spark.extraListeners",
                "io.openlineage.spark.agent.OpenLineageSparkListener",
            ),
            ("spark.openlineage.transport.type", "http"),
            ("spark.openlineage.transport.url", "http://127.0.0.1:4318"),
            ("spark.openlineage.transport.endpoint", "/api/v1/lineage"),
            ("spark.openlineage.parentJobNamespace", "spurdb"),
            ("spark.openlineage.parentJobName", "1d3bb9877134f5cc"),
            (
                "spark.openlineage.parentRunId",
                "0807b9ea-03f0-e4d8-c549-08749c9350b8",
            ),
            ("spark.openlineage.rootParentJobNamespace", "spurdb"),
            ("spark.openlineage.rootParentJobName", "1d3bb9877134f5cc"),
            (
                "spark.openlineage.rootParentRunId",
                "0807b9ea-03f0-e4d8-c549-08749c9350b8",
            ),
        ] {
            assert_eq!(conf(&out, k).as_deref(), Some(v), "{k}");
        }
    }

    #[test]
    fn the_converter_accepts_the_parent_this_command_sets() {
        let out = with_lineage(
            &args(&["spark-sql", "-e", "select 1"]),
            Some(TP),
            "http://h:1",
        )
        .unwrap();
        let event = serde_json::json!({
            "eventTime": "2026-12-22T08:59:09.245Z", "eventType": "COMPLETE", "producer": "p",
            "schemaURL": "s", "job": {"namespace": "spark", "name": "j"},
            "run": {"runId": "01a29cf9-d612-7138-926d-c2839c49a36e", "facets": {"parent": {
                "job": {"namespace": conf(&out, "spark.openlineage.parentJobNamespace"),
                        "name": conf(&out, "spark.openlineage.parentJobName")},
                "run": {"runId": conf(&out, "spark.openlineage.parentRunId")}}}}});
        let span = crate::writer::lineage::to_span(&event).unwrap().unwrap();
        assert_eq!(span.trace_id, "0807b9ea03f0e4d8c54908749c9350b8");
        assert_eq!(span.parent_span_id, "1d3bb9877134f5cc");
    }

    #[test]
    fn an_existing_listener_is_kept_alongside_openlineage() {
        let out = with_lineage(
            &args(&["pyspark", "--conf", "spark.extraListeners=com.acme.Audit"]),
            Some(TP),
            "http://h:1",
        )
        .unwrap();
        let listeners: Vec<_> = out
            .windows(2)
            .filter(|w| w[0] == "--conf" && w[1].starts_with("spark.extraListeners="))
            .collect();
        assert_eq!(listeners.len(), 1, "{out:?}");
        assert_eq!(
            listeners[0][1],
            "spark.extraListeners=com.acme.Audit,io.openlineage.spark.agent.OpenLineageSparkListener"
        );
    }

    #[test]
    fn every_spelling_of_a_listener_conf_is_merged() {
        for spelling in [
            &["--conf=spark.extraListeners=com.acme.Audit"][..],
            &["-c", "spark.extraListeners=com.acme.Audit"],
        ] {
            let mut cmd = vec!["spark-submit"];
            cmd.extend_from_slice(spelling);
            cmd.push("job.py");
            let out = with_lineage(&args(&cmd), Some(TP), "http://h:1").unwrap();
            assert_eq!(
                conf(&out, "spark.extraListeners").as_deref(),
                Some("com.acme.Audit,io.openlineage.spark.agent.OpenLineageSparkListener")
            );
            assert!(
                !out.iter()
                    .any(|a| a.contains("com.acme.Audit") && !a.contains("OpenLineage")),
                "{out:?}"
            );
        }
    }

    #[test]
    fn a_user_openlineage_conf_that_would_override_attribution_is_refused() {
        for arg in [
            "spark.openlineage.parentJobNamespace=other",
            "spark.openlineage.transport.url=http://elsewhere",
        ] {
            let cmd = args(&["spark-submit", "--conf", arg, "job.py"]);
            assert!(with_lineage(&cmd, Some(TP), "http://h:1").is_err(), "{arg}");
        }
    }

    #[test]
    fn the_job_arguments_after_the_application_are_passed_through_untouched() {
        let tail = ["job.py", "--conf", "spark.extraListeners=x", "-c", "y"];
        let mut cmd = vec!["spark-submit", "--master", "local", "--verbose"];
        cmd.extend_from_slice(&tail);
        let out = with_lineage(&args(&cmd), Some(TP), "http://h:1").unwrap();
        assert_eq!(&out[out.len() - tail.len()..], &args(&tail)[..]);
        assert_eq!(
            &out[out.len() - tail.len() - 3..out.len() - tail.len()],
            &args(&["--master", "local", "--verbose"])[..]
        );
    }

    #[test]
    fn a_shared_spark_connect_session_is_refused() {
        for cmd in [
            &["pyspark", "--remote", "sc://host:15002"][..],
            &["spark-submit", "--remote=sc://host", "job.py"],
            &["spark-submit", "--master", "sc://host", "job.py"],
            &["spark-submit", "--master=sc://host", "job.py"],
            &["spark-submit", "--conf", "spark.remote=sc://host", "job.py"],
            &["spark-submit", "-c", "spark.master=sc://host", "job.py"],
            &["spark-submit", "--conf=spark.api.mode=connect", "job.py"],
        ] {
            let err = with_lineage(&args(cmd), Some(TP), "http://h:1").unwrap_err();
            assert!(err.contains("Spark Connect"), "{cmd:?}: {err}");
        }
        let local = args(&[
            "spark-submit",
            "--master",
            "local[2]",
            "job.py",
            "--remote",
            "x",
        ]);
        assert!(with_lineage(&local, Some(TP), "http://h:1").is_ok());
    }

    #[test]
    fn spark_connect_set_outside_the_command_line_is_refused() {
        use std::collections::HashMap;
        let check = |cmd: &[&str], env: &[(&str, &str)], files: &[(&str, &str)]| {
            let env: HashMap<_, _> = env
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            let files: HashMap<_, _> = files
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            refuse_spark_connect_outside_argv(
                &args(cmd),
                |k| env.get(k).cloned(),
                |p| files.get(p.to_str()?).cloned(),
            )
        };
        let job = ["spark-submit", "job.py"];
        assert!(check(&job, &[], &[]).is_ok());
        assert!(check(&job, &[("SPARK_REMOTE", "")], &[]).is_ok());
        assert!(check(&job, &[("SPARK_REMOTE", "sc://h")], &[]).is_err());
        assert!(check(&job, &[("MASTER", "sc://h")], &[]).is_err());
        assert!(check(&job, &[("MASTER", "local[2]")], &[]).is_ok());
        let props = ["spark-submit", "--properties-file", "/p.conf", "job.py"];
        let props_eq = ["spark-submit", "--properties-file=/p.conf", "job.py"];
        for text in [
            "spark.remote sc://shared:15002",
            "# comment\nspark.api.mode   connect",
            "spark.master=sc://shared",
        ] {
            assert!(check(&props, &[], &[("/p.conf", text)]).is_err(), "{text}");
            assert!(
                check(&props_eq, &[], &[("/p.conf", text)]).is_err(),
                "{text}"
            );
        }
        assert!(check(
            &props,
            &[],
            &[("/p.conf", "spark.master local[2]\n# spark.remote sc://x")]
        )
        .is_ok());
        let defaults = "spark.remote sc://shared";
        assert!(check(
            &job,
            &[("SPARK_CONF_DIR", "/c")],
            &[("/c/spark-defaults.conf", defaults)]
        )
        .is_err());
        assert!(check(
            &job,
            &[("SPARK_HOME", "/s")],
            &[("/s/conf/spark-defaults.conf", defaults)]
        )
        .is_err());
        let by_path = ["/opt/spark/bin/spark-submit", "job.py"];
        assert!(check(
            &by_path,
            &[],
            &[("/opt/spark/bin/../conf/spark-defaults.conf", defaults)]
        )
        .is_err());
        for text in [
            "spark.master = sc://h",
            "spark.api.mode : connect",
            "spark.remote:sc://h",
            "  spark.master \\\n    sc://h",
        ] {
            assert!(
                check(&props, &[], &[("/p.conf", text)]).is_err(),
                "{text:?}"
            );
        }
        assert!(check(&props, &[], &[("/p.conf", "! spark.remote sc://h")]).is_ok());
        for text in [
            "spark\\.remote sc://h",
            "spark.master=\\sc://h",
            "spark.api.mode=conn\\u0065ct",
            "spark.master local\rspark.remote sc://h",
            "spark.remote sc://h\\",
        ] {
            assert!(
                check(&props, &[], &[("/p.conf", text)]).is_err(),
                "{text:?}"
            );
        }
        let spark4 = [
            "spark-submit",
            "--load-spark-defaults",
            "--properties-file",
            "/p.conf",
            "job.py",
        ];
        assert!(check(&spark4, &[], &[("/p.conf", defaults)]).is_err());
        let late = [
            "spark-submit",
            "--master",
            "local",
            "--properties-file",
            "/p.conf",
            "job.py",
        ];
        assert!(check(&late, &[], &[("/p.conf", defaults)]).is_err());
        let after_app = ["spark-submit", "job.py", "--properties-file", "/p.conf"];
        assert!(check(&after_app, &[], &[("/p.conf", defaults)]).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn a_launcher_found_on_path_is_located_through_its_symlink() {
        let dir = std::env::temp_dir().join(format!("spurdb-run-{}", std::process::id()));
        let (home, bin) = (dir.join("spark"), dir.join("bin"));
        std::fs::create_dir_all(home.join("bin")).unwrap();
        std::fs::create_dir_all(&bin).unwrap();
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(home.join("bin/spark-submit"), "").unwrap();
        let exec = std::fs::Permissions::from_mode(0o755);
        std::fs::set_permissions(home.join("bin/spark-submit"), exec).unwrap();
        let decoy = dir.join("decoy");
        std::fs::create_dir_all(&decoy).unwrap();
        std::fs::write(decoy.join("spark-submit"), "").unwrap();
        let _ = std::fs::remove_file(bin.join("spark-submit"));
        std::os::unix::fs::symlink(home.join("bin/spark-submit"), bin.join("spark-submit"))
            .unwrap();
        let path = std::env::join_paths([dir.join("missing"), decoy, bin]).unwrap();
        let found = locate("spark-submit", path.to_str()).unwrap();
        assert_eq!(found, home.join("bin/spark-submit").canonicalize().unwrap());
        let defaults = found.parent().unwrap().join("../conf/spark-defaults.conf");
        let refused = refuse_spark_connect_outside_argv(
            &args(&["spark-submit", "job.py"]),
            |k| (k == "PATH").then(|| path.to_str().unwrap().to_string()),
            |p| (p == defaults).then(|| "spark.remote sc://shared".to_string()),
        );
        assert!(refused.is_err(), "{refused:?}");
        assert_eq!(
            locate("/x/spark-submit", None),
            Some("/x/spark-submit".into())
        );
        assert_eq!(locate("spark-submit", None), None);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn without_the_agent_context_or_a_spark_command_nothing_runs_untracked() {
        let spark = args(&["spark-submit", "job.py"]);
        assert!(with_lineage(&spark, None, "http://h:1").is_err());
        for bad in [
            "garbage",
            "00-00000000000000000000000000000000-1d3bb9877134f5cc-01",
            "00-0807b9ea03f0e4d8c54908749c9350b8-xyz-01",
        ] {
            assert!(
                with_lineage(&spark, Some(bad), "http://h:1").is_err(),
                "{bad}"
            );
        }
        assert!(with_lineage(&args(&["python", "job.py"]), Some(TP), "http://h:1").is_err());
        assert!(with_lineage(&[], Some(TP), "http://h:1").is_err());
    }
}
