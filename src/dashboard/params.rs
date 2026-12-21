// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Typed list parameters: everything the browser sends is parsed here, before any SQL exists.

use std::time::SystemTime;

use base64::Engine as _;
use chrono::{DateTime, Datelike, SecondsFormat, TimeDelta, Utc};
use serde::{Deserialize, Serialize};

use super::errors::UiError;

pub const MAX_TEXT: usize = 256;
pub const MAX_RANGE_DAYS: i64 = 31;
const MAX_CURSOR_BYTES: usize = 8 * 1024;

fn bad(msg: impl Into<String>) -> UiError {
    UiError::BadRequest(msg.into())
}

pub fn now() -> DateTime<Utc> {
    DateTime::<Utc>::from(SystemTime::now())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeRange {
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
}

fn parse_ts(name: &str, v: &str) -> Result<DateTime<Utc>, UiError> {
    DateTime::parse_from_rfc3339(v)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|_| bad(format!("{name} must be an RFC 3339 timestamp")))
}

impl TimeRange {
    /// Missing `to` is now; missing `from` is 24h before `to`.
    pub fn parse(
        from: Option<&str>,
        to: Option<&str>,
        now: DateTime<Utc>,
    ) -> Result<Self, UiError> {
        let to = match nonempty(to) {
            Some(v) => parse_ts("to", v)?,
            None => now,
        };
        let from = match nonempty(from) {
            Some(v) => parse_ts("from", v)?,
            None => to - TimeDelta::hours(24),
        };
        Self::new(from, to)
    }

    pub fn new(from: DateTime<Utc>, to: DateTime<Utc>) -> Result<Self, UiError> {
        if !in_bounds(from) || !in_bounds(to) {
            return Err(bad("timestamps must fall in years 1970 to 9999"));
        }
        if from >= to {
            return Err(bad("from must be before to"));
        }
        if to - from > TimeDelta::days(MAX_RANGE_DAYS) {
            return Err(bad(format!("the range is at most {MAX_RANGE_DAYS} days")));
        }
        Ok(Self { from, to })
    }
}

/// `sql_ts` writes a four-digit year; the engine rejects anything wider.
fn in_bounds(t: DateTime<Utc>) -> bool {
    (1970..=9999).contains(&t.year())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cursor {
    /// Pinned by the first page: a defaulted `to` would slide between pages.
    pub range: TimeRange,
    pub ts: DateTime<Utc>,
    pub key: String,
    /// Span ids are unique only within a trace.
    pub sub: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct WireCursor {
    from: i64,
    to: i64,
    ts: i64,
    key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sub: Option<String>,
}

impl Cursor {
    pub fn encode(&self) -> String {
        let json = serde_json::to_vec(&WireCursor {
            from: self.range.from.timestamp_micros(),
            to: self.range.to.timestamp_micros(),
            ts: self.ts.timestamp_micros(),
            key: self.key.clone(),
            sub: self.sub.clone(),
        })
        .expect("cursor serializes");
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(json)
    }

    pub fn decode(s: &str) -> Result<Self, UiError> {
        let invalid = || bad("invalid cursor");
        if s.len() > MAX_CURSOR_BYTES.div_ceil(3) * 4 {
            return Err(invalid());
        }
        let raw = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(s)
            .map_err(|_| invalid())?;
        if raw.len() > MAX_CURSOR_BYTES {
            return Err(invalid());
        }
        let w: WireCursor = serde_json::from_slice(&raw).map_err(|_| invalid())?;
        let ts = |us| DateTime::from_timestamp_micros(us).filter(|t| in_bounds(*t));
        let c = Cursor {
            range: TimeRange::new(
                ts(w.from).ok_or_else(invalid)?,
                ts(w.to).ok_or_else(invalid)?,
            )
            .map_err(|_| invalid())?,
            ts: ts(w.ts).ok_or_else(invalid)?,
            key: w.key,
            sub: w.sub,
        };
        for k in std::iter::once(&c.key).chain(c.sub.as_ref()) {
            sql_value(k).map_err(|_| invalid())?;
        }
        Ok(c)
    }
}

fn check_text(s: &str) -> Result<(), UiError> {
    if s.chars().count() > MAX_TEXT {
        return Err(bad(format!(
            "text filters are at most {MAX_TEXT} characters"
        )));
    }
    if s.contains('\0') {
        return Err(bad("text filters cannot contain NUL"));
    }
    Ok(())
}

/// The only way text reaches a template.
pub fn sql_string(s: &str) -> Result<String, UiError> {
    check_text(s)?;
    Ok(format!("'{}'", s.replace('\'', "''")))
}

pub fn sql_value(s: &str) -> Result<String, UiError> {
    if s.contains('\0') {
        return Err(bad("a value cannot contain NUL"));
    }
    Ok(format!("'{}'", s.replace('\'', "''")))
}

/// Use with `ESCAPE '\'`.
pub fn sql_like(s: &str) -> Result<String, UiError> {
    check_text(s)?;
    let escaped = s
        .replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_");
    Ok(format!("'%{}%'", escaped.replace('\'', "''")))
}

pub fn sql_ts(t: DateTime<Utc>) -> String {
    format!("TIMESTAMP '{}'", t.format("%Y-%m-%d %H:%M:%S%.6f"))
}

pub fn rfc3339(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Micros, true)
}

fn nonempty(v: Option<&str>) -> Option<&str> {
    v.filter(|s| !s.is_empty())
}

fn text(v: Option<&str>) -> Result<Option<String>, UiError> {
    nonempty(v)
        .map(|s| check_text(s).map(|_| s.to_string()))
        .transpose()
}

fn cursor(v: Option<&str>) -> Result<Option<Cursor>, UiError> {
    nonempty(v).map(Cursor::decode).transpose()
}

fn flag(name: &str, v: Option<&str>) -> Result<bool, UiError> {
    match nonempty(v) {
        None | Some("false") | Some("0") => Ok(false),
        Some("true") | Some("1") => Ok(true),
        Some(_) => Err(bad(format!("{name} must be true or false"))),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObsType {
    Span,
    Generation,
    Event,
    Agent,
    Tool,
    Chain,
    Retriever,
    Evaluator,
    Embedding,
    Guardrail,
}

impl ObsType {
    const ALL: [(ObsType, &'static str); 10] = [
        (ObsType::Span, "SPAN"),
        (ObsType::Generation, "GENERATION"),
        (ObsType::Event, "EVENT"),
        (ObsType::Agent, "AGENT"),
        (ObsType::Tool, "TOOL"),
        (ObsType::Chain, "CHAIN"),
        (ObsType::Retriever, "RETRIEVER"),
        (ObsType::Evaluator, "EVALUATOR"),
        (ObsType::Embedding, "EMBEDDING"),
        (ObsType::Guardrail, "GUARDRAIL"),
    ];

    pub fn as_str(self) -> &'static str {
        Self::ALL
            .iter()
            .find(|(t, _)| *t == self)
            .expect("listed")
            .1
    }

    pub fn parse(s: &str) -> Result<Self, UiError> {
        Self::ALL
            .iter()
            .find(|(_, n)| n.eq_ignore_ascii_case(s))
            .map(|(t, _)| *t)
            .ok_or_else(|| bad("unknown observation type"))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Debug,
    Default,
    Warning,
    Error,
}

impl Level {
    pub const ALL: [Level; 4] = [Level::Debug, Level::Default, Level::Warning, Level::Error];

    pub fn as_str(self) -> &'static str {
        match self {
            Level::Debug => "DEBUG",
            Level::Default => "DEFAULT",
            Level::Warning => "WARNING",
            Level::Error => "ERROR",
        }
    }

    pub fn parse(s: &str) -> Result<Self, UiError> {
        Self::ALL
            .into_iter()
            .find(|l| l.as_str().eq_ignore_ascii_case(s))
            .ok_or_else(|| bad("unknown level"))
    }

    pub fn from_rank(rank: i64) -> Self {
        match rank {
            3 => Level::Error,
            2 => Level::Warning,
            1 => Level::Default,
            _ => Level::Debug,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct TraceFilter {
    pub range: TimeRange,
    pub name: Option<String>,
    pub user_id: Option<String>,
    pub session_id: Option<String>,
    pub service: Option<String>,
    pub tag: Option<String>,
    pub has_error: bool,
    pub cursor: Option<Cursor>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ObservationFilter {
    pub range: TimeRange,
    pub r#type: Option<ObsType>,
    pub name: Option<String>,
    pub model: Option<String>,
    pub min_level: Option<Level>,
    pub cursor: Option<Cursor>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct GroupFilter {
    pub range: TimeRange,
    pub text: Option<String>,
    pub user_id: Option<String>,
    pub service: Option<String>,
    pub cursor: Option<Cursor>,
}

#[derive(Debug, Default, Deserialize)]
pub struct RawQuery {
    pub from: Option<String>,
    pub to: Option<String>,
    pub cursor: Option<String>,
    pub name: Option<String>,
    pub user_id: Option<String>,
    pub session_id: Option<String>,
    pub service: Option<String>,
    pub tag: Option<String>,
    pub has_error: Option<String>,
    pub r#type: Option<String>,
    pub model: Option<String>,
    pub level: Option<String>,
    pub q: Option<String>,
}

impl RawQuery {
    fn range(&self, now: DateTime<Utc>, c: Option<&Cursor>) -> Result<TimeRange, UiError> {
        match c {
            Some(c) => Ok(c.range),
            None => TimeRange::parse(self.from.as_deref(), self.to.as_deref(), now),
        }
    }

    pub fn detail_range(&self, now: DateTime<Utc>) -> Result<TimeRange, UiError> {
        let to = match nonempty(self.to.as_deref()) {
            Some(v) => parse_ts("to", v)?,
            None => now,
        };
        let from = match nonempty(self.from.as_deref()) {
            Some(v) => parse_ts("from", v)?,
            None => to - TimeDelta::days(MAX_RANGE_DAYS),
        };
        TimeRange::new(from, to)
    }

    pub fn traces(&self, now: DateTime<Utc>) -> Result<TraceFilter, UiError> {
        let cursor = cursor(self.cursor.as_deref())?;
        Ok(TraceFilter {
            range: self.range(now, cursor.as_ref())?,
            name: text(self.name.as_deref())?,
            user_id: text(self.user_id.as_deref())?,
            session_id: text(self.session_id.as_deref())?,
            service: text(self.service.as_deref())?,
            tag: text(self.tag.as_deref())?,
            has_error: flag("has_error", self.has_error.as_deref())?,
            cursor,
        })
    }

    pub fn observations(&self, now: DateTime<Utc>) -> Result<ObservationFilter, UiError> {
        let cursor = cursor(self.cursor.as_deref())?;
        Ok(ObservationFilter {
            range: self.range(now, cursor.as_ref())?,
            r#type: nonempty(self.r#type.as_deref())
                .map(ObsType::parse)
                .transpose()?,
            name: text(self.name.as_deref())?,
            model: text(self.model.as_deref())?,
            min_level: nonempty(self.level.as_deref())
                .map(Level::parse)
                .transpose()?,
            cursor,
        })
    }

    pub fn groups(&self, now: DateTime<Utc>) -> Result<GroupFilter, UiError> {
        let cursor = cursor(self.cursor.as_deref())?;
        Ok(GroupFilter {
            range: self.range(now, cursor.as_ref())?,
            text: text(self.q.as_deref())?,
            user_id: text(self.user_id.as_deref())?,
            service: text(self.service.as_deref())?,
            cursor,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn t(s: &str) -> DateTime<Utc> {
        parse_ts("t", s).unwrap()
    }

    const NOW: &str = "2026-09-29T12:00:00Z";

    #[test]
    fn range_bounds() {
        let now = t(NOW);
        let r = TimeRange::parse(None, None, now).unwrap();
        assert_eq!(
            (r.from, r.to),
            (t("2026-09-28T12:00:00Z"), now),
            "24h default"
        );
        let r = TimeRange::parse(None, Some("2026-09-01T00:00:00Z"), now).unwrap();
        assert_eq!(r.from, t("2026-08-31T00:00:00Z"), "from defaults off to");
        let r = TimeRange::parse(Some("2026-09-29T11:00:00Z"), None, now).unwrap();
        assert_eq!(r.to, now, "to defaults to now");
        for (from, to) in [
            (NOW, NOW),
            ("2026-09-29T13:00:00Z", NOW),
            ("2026-08-28T12:00:00Z", NOW),
        ] {
            let e = TimeRange::parse(Some(from), Some(to), now).unwrap_err();
            assert!(matches!(e, UiError::BadRequest(_)), "{from}..{to}: {e:?}");
        }
        TimeRange::parse(Some("2026-08-29T12:00:00Z"), Some(NOW), now).expect("31 days");
        assert!(TimeRange::parse(
            Some("1969-12-31T23:00:00Z"),
            Some("1970-01-01T01:00:00Z"),
            now
        )
        .is_err());
        assert!(TimeRange::parse(Some("yesterday"), None, now).is_err());
    }

    fn day() -> TimeRange {
        TimeRange::new(t("2026-09-28T12:00:00Z"), t(NOW)).unwrap()
    }

    fn crafted(from: i64, to: i64, ts: i64) -> String {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(format!(
            r#"{{"from":{from},"to":{to},"ts":{ts},"key":"k"}}"#
        ))
    }

    #[test]
    fn cursor_round_trips_and_garbage_is_rejected() {
        let c = Cursor {
            range: day(),
            ts: t("2026-09-29T11:59:59.123456Z"),
            key: "trace-'1".into(),
            sub: Some("s1".into()),
        };
        assert_eq!(Cursor::decode(&c.encode()).unwrap(), c);
        let past_filter_cap = Cursor {
            key: "x".repeat(MAX_TEXT + 100),
            sub: Some("y".repeat(MAX_TEXT + 100)),
            ..c.clone()
        };
        assert_eq!(
            Cursor::decode(&past_filter_cap.encode()).unwrap(),
            past_filter_cap
        );
        let long = Cursor {
            key: "x".repeat(MAX_CURSOR_BYTES),
            sub: None,
            ..c.clone()
        };
        let nul = Cursor {
            key: "a\0b".into(),
            sub: None,
            ..c.clone()
        };
        let not_json = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("{nope");
        let (from, to) = (day().from.timestamp_micros(), day().to.timestamp_micros());
        let (y10k, y1969) = (253_402_300_800_000_000, -1);
        for bad in [
            "!!!".to_string(),
            not_json,
            long.encode(),
            nul.encode(),
            "A".repeat(MAX_CURSOR_BYTES.div_ceil(3) * 4 + 1),
            crafted(from, to, y10k),
            crafted(from, to, y1969),
            crafted(from, y10k, from),
            crafted(to, from, from),
            crafted(from - 40 * 86_400_000_000, to, from),
        ] {
            assert_eq!(
                Cursor::decode(&bad),
                Err(UiError::BadRequest("invalid cursor".into())),
                "{bad}"
            );
        }
        Cursor::decode(&crafted(from, to, from)).expect("in bounds");
    }

    #[test]
    fn a_cursor_pins_the_range_over_the_query() {
        let c = Cursor {
            range: day(),
            ts: t("2026-09-29T11:00:00Z"),
            key: "k".into(),
            sub: Some("s".into()),
        };
        let q = RawQuery {
            from: Some("2020-01-01T00:00:00Z".into()),
            to: Some("nonsense".into()),
            cursor: Some(c.encode()),
            ..Default::default()
        };
        let later = t("2026-09-30T00:00:00Z");
        assert_eq!(q.traces(later).unwrap().range, day());
        assert_eq!(q.observations(later).unwrap().range, day());
        assert_eq!(q.groups(later).unwrap().range, day());
        let q = RawQuery { cursor: None, ..q };
        assert!(
            q.traces(later).is_err(),
            "without a cursor the query's range is parsed"
        );
    }

    #[test]
    fn sql_string_quotes_and_bounds() {
        assert_eq!(sql_string("o'brien").unwrap(), "'o''brien'");
        assert!(sql_string(&"a".repeat(256)).is_ok());
        assert!(sql_string(&"a".repeat(257)).is_err());
        assert!(sql_string("a\0").is_err());
    }

    #[test]
    fn sql_value_quotes_without_a_length_cap() {
        assert_eq!(sql_value("o'brien").unwrap(), "'o''brien'");
        let long = "a".repeat(10_000);
        assert_eq!(sql_value(&long).unwrap(), format!("'{long}'"));
        assert!(sql_value("a\0").is_err());
    }

    #[test]
    fn sql_like_escapes_all_three() {
        assert_eq!(sql_like("50%_a\\b").unwrap(), r"'%50\%\_a\\b%'");
        assert_eq!(sql_like("o'b").unwrap(), "'%o''b%'");
        assert!(sql_like("\0").is_err());
    }

    #[test]
    fn sql_ts_is_a_microsecond_literal() {
        assert_eq!(
            sql_ts(t("2026-09-29T01:02:03.5Z")),
            "TIMESTAMP '2026-09-29 01:02:03.500000'"
        );
    }

    #[test]
    fn enums_come_from_fixed_sets() {
        assert_eq!(ObsType::parse("generation").unwrap(), ObsType::Generation);
        assert!(ObsType::parse("GENERATION' OR 1=1").is_err());
        assert_eq!(Level::parse("warning").unwrap(), Level::Warning);
        assert!(Level::Warning < Level::Error && Level::Debug < Level::Default);
        let q = RawQuery {
            has_error: Some("yes".into()),
            ..Default::default()
        };
        assert!(q.traces(t(NOW)).is_err());
    }

    #[test]
    fn detail_range_defaults_to_the_31_day_ceiling_ending_now() {
        let now = t("2026-09-29T12:00:00Z");
        let r = RawQuery::default().detail_range(now).unwrap();
        assert_eq!((r.to, r.to - r.from), (now, TimeDelta::days(31)));
        let q = RawQuery {
            to: Some("2026-02-11T00:00:00Z".into()),
            ..Default::default()
        };
        let r = q.detail_range(now).unwrap();
        assert_eq!(r.to - r.from, TimeDelta::days(31));
        let q = RawQuery {
            from: Some("2026-01-01T00:00:00Z".into()),
            ..Default::default()
        };
        assert!(q.detail_range(now).is_err(), "from to now is over 31 days");
    }
}
