// Copyright 2026 Onehouse, Inc.
// SPDX-License-Identifier: Apache-2.0

//! Trace span rows to a nested tree. Iterative throughout: a trace can be thousands deep.

use std::collections::{HashMap, HashSet};

use serde::Serialize;
use serde_json::{Map, Value};

use crate::pricing::{cost, Prices};

#[cfg_attr(test, derive(Serialize))]
pub struct Node {
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub name: String,
    pub r#type: Option<String>,
    pub level: Option<String>,
    pub start: String,
    pub end: Option<String>,
    pub model: Option<String>,
    pub usage_input: Option<f64>,
    pub usage_output: Option<f64>,
    pub usage_total: Option<f64>,
    pub cost: Option<f64>,
    pub cost_estimated: bool,
    pub orphan: bool,
    pub children: Vec<Node>,
}

/// The derived drop would recurse once per level.
impl Drop for Node {
    fn drop(&mut self) {
        let mut stack = std::mem::take(&mut self.children);
        while let Some(mut n) = stack.pop() {
            stack.append(&mut n.children);
        }
    }
}

type Row = Map<String, Value>;

fn text(r: &Row, k: &str) -> Option<String> {
    r.get(k).and_then(Value::as_str).map(str::to_string)
}

fn num(r: &Row, k: &str) -> Option<f64> {
    r.get(k).and_then(Value::as_f64)
}

fn real_parent(r: &Row) -> Option<String> {
    let p = text(r, "parent_span_id").filter(|p| !p.is_empty())?;
    let wrapper = text(r, "trace_id").map(|t| format!("t-{t}"));
    (wrapper.as_deref() != Some(p.as_str())).then_some(p)
}

fn node(r: &Row, parent: Option<String>, prices: &Prices) -> Option<Node> {
    let model = text(r, "provided_model_name");
    let (c, est) = cost(
        num(r, "cost_total"),
        model.as_deref(),
        num(r, "usage_input"),
        num(r, "usage_output"),
        prices,
    );
    Some(Node {
        span_id: text(r, "span_id")?,
        parent_span_id: parent,
        name: text(r, "name").unwrap_or_default(),
        r#type: text(r, "type"),
        level: text(r, "level"),
        start: text(r, "start_time")?,
        end: text(r, "end_time"),
        model,
        usage_input: num(r, "usage_input"),
        usage_output: num(r, "usage_output"),
        usage_total: num(r, "usage_total"),
        cost: c,
        cost_estimated: est,
        orphan: false,
        children: Vec::new(),
    })
}

/// A span whose parent is absent, itself, or on a cycle attaches under the first root as `orphan`.
pub fn build(rows: Vec<Row>, prices: &Prices) -> Vec<Node> {
    let mut nodes: Vec<Node> = Vec::with_capacity(rows.len());
    let mut seen = HashSet::new();
    for r in &rows {
        if let Some(n) = node(r, real_parent(r), prices) {
            if seen.insert(n.span_id.clone()) {
                nodes.push(n);
            }
        }
    }
    nodes.sort_by(|a, b| (&a.start, &a.span_id).cmp(&(&b.start, &b.span_id)));

    let index: HashMap<&str, usize> = nodes
        .iter()
        .enumerate()
        .map(|(i, n)| (n.span_id.as_str(), i))
        .collect();
    let mut kids: Vec<Vec<usize>> = vec![Vec::new(); nodes.len()];
    let mut roots = Vec::new();
    let mut stray = Vec::new();
    for (i, n) in nodes.iter().enumerate() {
        match n.parent_span_id.as_deref() {
            None => roots.push(i),
            Some(p) => match index.get(p) {
                Some(&pi) if pi != i => kids[pi].push(i),
                _ => stray.push(i),
            },
        }
    }

    // A visited set makes a cycle unreachable rather than endless.
    let mut order = Vec::with_capacity(nodes.len());
    let mut visited = vec![false; nodes.len()];
    for &r in &roots {
        preorder(&kids, &mut visited, r, &mut order);
    }
    let mut orphan = vec![false; nodes.len()];
    for i in stray.into_iter().chain(0..nodes.len()) {
        if !visited[i] {
            orphan[i] = true;
            preorder(&kids, &mut visited, i, &mut order);
        }
    }

    // Reverse preorder finishes every descendant before its parent.
    let parents: Vec<Option<usize>> = nodes
        .iter()
        .enumerate()
        .map(|(i, n)| {
            let p = n.parent_span_id.as_deref()?;
            index.get(p).copied().filter(|&pi| pi != i)
        })
        .collect();
    let mut slots: Vec<Option<Node>> = nodes.into_iter().map(Some).collect();
    let mut top: Vec<Node> = Vec::new();
    let mut lost: Vec<Node> = Vec::new();
    for &i in order.iter().rev() {
        let mut n = slots[i].take().expect("each index is ordered once");
        n.children.reverse();
        if orphan[i] {
            n.orphan = true;
            lost.push(n);
            continue;
        }
        match parents[i].and_then(|pi| slots[pi].as_mut()) {
            Some(p) => p.children.push(n),
            None => top.push(n),
        }
    }
    top.reverse();
    lost.reverse();
    match top.first_mut() {
        Some(root) => root.children.extend(lost),
        None => top.extend(lost),
    }
    top
}

#[derive(Serialize)]
struct Head<'a> {
    span_id: &'a str,
    parent_span_id: &'a Option<String>,
    name: &'a str,
    r#type: &'a Option<String>,
    level: &'a Option<String>,
    start: &'a str,
    end: &'a Option<String>,
    model: &'a Option<String>,
    usage_input: Option<f64>,
    usage_output: Option<f64>,
    usage_total: Option<f64>,
    cost: Option<f64>,
    cost_estimated: bool,
    orphan: bool,
}

/// Without recursion: serde's derive would recurse per level.
pub fn to_json(nodes: &[Node]) -> String {
    let mut out = String::from("[");
    let mut stack: Vec<(&[Node], usize)> = vec![(nodes, 0)];
    while let Some((list, next)) = stack.last_mut() {
        if *next == list.len() {
            out.push(']');
            stack.pop();
            if !stack.is_empty() {
                out.push('}');
            }
            continue;
        }
        let n = &list[*next];
        if *next > 0 {
            out.push(',');
        }
        *next += 1;
        let head = serde_json::to_string(&Head {
            span_id: &n.span_id,
            parent_span_id: &n.parent_span_id,
            name: &n.name,
            r#type: &n.r#type,
            level: &n.level,
            start: &n.start,
            end: &n.end,
            model: &n.model,
            usage_input: n.usage_input,
            usage_output: n.usage_output,
            usage_total: n.usage_total,
            cost: n.cost,
            cost_estimated: n.cost_estimated,
            orphan: n.orphan,
        })
        .expect("plain fields serialize");
        out.push_str(&head[..head.len() - 1]);
        out.push_str(",\"children\":[");
        stack.push((&n.children, 0));
    }
    out
}

fn preorder(kids: &[Vec<usize>], visited: &mut [bool], from: usize, order: &mut Vec<usize>) {
    let mut stack = vec![from];
    while let Some(i) = stack.pop() {
        if std::mem::replace(&mut visited[i], true) {
            continue;
        }
        order.push(i);
        stack.extend(kids[i].iter().rev());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn row(id: &str, parent: Option<&str>, start_s: u32) -> Row {
        let mut r = json!({
            "trace_id": "t",
            "span_id": id,
            "name": id,
            "start_time": format!("2026-02-10T00:{:02}:{:02}.000000Z", start_s / 60, start_s % 60),
        });
        r["parent_span_id"] = parent.map_or(Value::Null, |p| json!(p));
        r.as_object().unwrap().clone()
    }

    fn build_rows(rows: Vec<Row>) -> Vec<Node> {
        build(rows, &Prices::default())
    }

    fn ids(ns: &[Node]) -> Vec<&str> {
        ns.iter().map(|n| n.span_id.as_str()).collect()
    }

    #[test]
    fn a_normal_tree_nests_under_its_root() {
        let t = build_rows(vec![
            row("root", None, 0),
            row("a", Some("root"), 1),
            row("b", Some("a"), 2),
            row("c", Some("root"), 3),
        ]);
        assert_eq!(ids(&t), ["root"]);
        assert_eq!(ids(&t[0].children), ["a", "c"]);
        assert_eq!(ids(&t[0].children[0].children), ["b"]);
        assert!(!t[0].children[0].orphan);
    }

    #[test]
    fn the_write_wrapper_and_empty_parents_are_roots_not_orphans() {
        let t = build_rows(vec![
            row("w", Some("t-t"), 0),
            row("e", Some(""), 1),
            row("n", None, 2),
            row("k", Some("w"), 3),
        ]);
        assert_eq!(ids(&t), ["w", "e", "n"]);
        assert!(t.iter().all(|n| !n.orphan && n.parent_span_id.is_none()));
        assert_eq!(ids(&t[0].children), ["k"]);
    }

    #[test]
    fn two_roots_are_both_top_level_in_start_order() {
        let t = build_rows(vec![row("r2", None, 5), row("r1", None, 1)]);
        assert_eq!(ids(&t), ["r1", "r2"]);
    }

    #[test]
    fn an_orphan_attaches_under_the_first_root_and_is_marked() {
        let t = build_rows(vec![
            row("root", None, 0),
            row("lost", Some("gone"), 1),
            row("kid", Some("lost"), 2),
        ]);
        assert_eq!(ids(&t), ["root"]);
        let lost = &t[0].children[0];
        assert_eq!((lost.span_id.as_str(), lost.orphan), ("lost", true));
        assert_eq!(ids(&lost.children), ["kid"]);
        assert!(!lost.children[0].orphan);
    }

    #[test]
    fn with_no_root_an_orphan_is_top_level() {
        let t = build_rows(vec![row("lost", Some("gone"), 1)]);
        assert_eq!(ids(&t), ["lost"]);
        assert!(t[0].orphan);
    }

    #[test]
    fn a_self_parent_is_guarded() {
        let t = build_rows(vec![row("root", None, 0), row("me", Some("me"), 1)]);
        assert_eq!(ids(&t), ["root"]);
        assert_eq!(ids(&t[0].children), ["me"]);
        assert!(t[0].children[0].orphan && t[0].children[0].children.is_empty());
    }

    #[test]
    fn a_cycle_neither_loops_nor_drops_spans() {
        let t = build_rows(vec![
            row("root", None, 0),
            row("a", Some("b"), 1),
            row("b", Some("a"), 2),
        ]);
        let mut all = 0;
        let mut stack: Vec<&Node> = t.iter().collect();
        while let Some(n) = stack.pop() {
            all += 1;
            stack.extend(&n.children);
        }
        assert_eq!(all, 3);
        assert!(t[0].children[0].orphan);
    }

    #[test]
    fn children_are_ordered_by_start_not_input_order() {
        let t = build_rows(vec![
            row("c", Some("root"), 9),
            row("root", None, 0),
            row("a", Some("root"), 3),
            row("b", Some("root"), 6),
        ]);
        assert_eq!(ids(&t[0].children), ["a", "b", "c"]);
    }

    #[test]
    fn a_5000_deep_chain_builds_without_recursion() {
        const DEPTH: u32 = 5000;
        let depth = std::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(|| {
                let rows = (0..DEPTH)
                    .map(|i| {
                        let parent = (i > 0).then(|| format!("s{}", i - 1));
                        row(&format!("s{i}"), parent.as_deref(), i)
                    })
                    .collect();
                let t = build_rows(rows);
                let (mut depth, mut cur) = (1, &t[0]);
                while let Some(next) = cur.children.first() {
                    depth += 1;
                    cur = next;
                }
                depth
            })
            .unwrap()
            .join()
            .expect("build overflowed its stack");
        assert_eq!(depth, DEPTH);
    }

    #[test]
    fn cost_is_provided_estimated_or_unknown() {
        let mut gen = row("g", Some("root"), 1);
        gen.insert("provided_model_name".into(), json!("gpt-4o"));
        gen.insert("usage_input".into(), json!(1000.0));
        gen.insert("usage_output".into(), json!(500.0));
        let mut mystery = row("m", Some("root"), 2);
        mystery.insert("provided_model_name".into(), json!("mystery-model"));
        mystery.insert("usage_input".into(), json!(10.0));
        let mut given = row("p", Some("root"), 3);
        given.insert("cost_total".into(), json!(0.25));
        let t = build_rows(vec![row("root", None, 0), gen, mystery, given]);
        let k = &t[0].children;
        assert!((k[0].cost.unwrap() - 0.0075).abs() < 1e-12 && k[0].cost_estimated);
        assert_eq!((k[1].cost, k[1].cost_estimated), (None, false));
        assert_eq!((k[2].cost, k[2].cost_estimated), (Some(0.25), false));
    }

    #[test]
    fn to_json_matches_serde_on_a_real_tree() {
        let mut gen = row("g", Some("root"), 1);
        gen.insert("provided_model_name".into(), json!("gpt-4o"));
        gen.insert("usage_input".into(), json!(10.0));
        let t = build_rows(vec![
            row("root", None, 0),
            gen,
            row("k", Some("g"), 2),
            row("lost", Some("gone"), 3),
            row("r2", None, 4),
        ]);
        let ours: Value = serde_json::from_str(&to_json(&t)).unwrap();
        assert_eq!(ours, serde_json::to_value(&t).unwrap());
        assert_eq!(to_json(&[]), "[]");
    }

    /// serde_json's parser stops at depth 128, so count spans instead.
    #[test]
    fn to_json_writes_a_5000_deep_chain_without_recursion() {
        let out = std::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(|| {
                let rows = (0..5000u32)
                    .map(|i| {
                        let parent = (i > 0).then(|| format!("s{}", i - 1));
                        row(&format!("s{i}"), parent.as_deref(), i)
                    })
                    .collect();
                to_json(&build_rows(rows))
            })
            .unwrap()
            .join()
            .expect("to_json overflowed its stack");
        assert_eq!(out.matches("\"span_id\"").count(), 5000);
        assert!(out.ends_with(&format!("[]}}{}]", "]}".repeat(4999))));
        assert_eq!(out.matches('[').count(), out.matches(']').count());
        assert_eq!(out.matches('{').count(), out.matches('}').count());
    }
}
