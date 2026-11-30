//! Port of `lib/holdouts/idempotence_check.dart` and the combine rule from
//! `tools/holdout_34/verdict.dart` in alycda/dittoxcactus. The JSON report keeps the Dart CLI's
//! `--ci` shape so evidence from either runner can be compared field for field.
#![allow(unreachable_pub)]

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq)]
pub struct StudyNote {
    pub id: String,
    pub topic: String,
    pub contributor: String,
    pub body: String,
    pub tags: Vec<String>,
    pub embedding: Vec<f64>,
    pub created_at: DateTime<Utc>,
    pub accepted_by: Vec<String>,
    pub original_note_id: String,
    pub original_contributor: String,
}

#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    #[error("snapshot is not valid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("snapshot is not a JSON array of documents")]
    NotAnArray,
    #[error("document {index}: field `{field}` is missing or has the wrong type")]
    Field { index: usize, field: &'static str },
    #[error("document {index}: `createdAt` is not RFC 3339: {source}")]
    CreatedAt {
        index: usize,
        source: chrono::ParseError,
    },
}

/// Mirrors `StudyNote.fromDittoValue`: optional fields default, `acceptedBy` is deduplicated and
/// sorted because replicas can race on adding the same contributor.
pub fn parse_snapshot(raw: &str) -> Result<Vec<StudyNote>, SnapshotError> {
    let value: serde_json::Value = serde_json::from_str(raw)?;
    let docs = value.as_array().ok_or(SnapshotError::NotAnArray)?;
    docs.iter()
        .enumerate()
        .map(|(index, doc)| parse_note(index, doc))
        .collect()
}

fn parse_note(index: usize, doc: &serde_json::Value) -> Result<StudyNote, SnapshotError> {
    let field = |field: &'static str| SnapshotError::Field { index, field };
    let string = |name: &'static str| {
        doc.get(name)
            .and_then(|v| v.as_str())
            .map(str::to_owned)
            .ok_or_else(|| field(name))
    };
    let optional_string = |name: &'static str| match doc.get(name) {
        None | Some(serde_json::Value::Null) => Ok(String::new()),
        Some(v) => v.as_str().map(str::to_owned).ok_or_else(|| field(name)),
    };
    let string_list = |name: &'static str| match doc.get(name) {
        None | Some(serde_json::Value::Null) => Ok(Vec::new()),
        Some(v) => v
            .as_array()
            .ok_or_else(|| field(name))?
            .iter()
            .map(|s| s.as_str().map(str::to_owned).ok_or_else(|| field(name)))
            .collect(),
    };
    let embedding = match doc.get("embedding") {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(v) => v
            .as_array()
            .ok_or_else(|| field("embedding"))?
            .iter()
            .map(|n| n.as_f64().ok_or_else(|| field("embedding")))
            .collect::<Result<_, _>>()?,
    };
    let created_at = DateTime::parse_from_rfc3339(&string("createdAt")?)
        .map_err(|source| SnapshotError::CreatedAt { index, source })?
        .with_timezone(&Utc);
    let accepted_by: BTreeSet<String> = string_list("acceptedBy")?.into_iter().collect();

    Ok(StudyNote {
        id: string("_id")?,
        topic: string("topic")?,
        contributor: string("contributor")?,
        body: string("body")?,
        tags: string_list("tags")?,
        embedding,
        created_at,
        accepted_by: accepted_by.into_iter().collect(),
        original_note_id: optional_string("originalNoteId")?,
        original_contributor: optional_string("originalContributor")?,
    })
}

/// R4: after the meet, both peers hold the union of their pre-meet corpora.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ConvergenceResult {
    pub pass: bool,
    pub expected_union_size: usize,
    pub actual_a_size: usize,
    pub actual_b_size: usize,
    pub missing_from_a: Vec<String>,
    pub missing_from_b: Vec<String>,
    pub diverged_ids: Vec<String>,
}

/// R3: a re-meet with no authoring changes nothing on a peer.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IdempotenceResult {
    pub pass: bool,
    pub ids_added: Vec<String>,
    pub ids_removed: Vec<String>,
    pub content_changed_ids: Vec<String>,
    #[serde(rename = "topk_drift_count")]
    pub top_k_drift_count: usize,
    #[serde(rename = "topk_length")]
    pub top_k_length: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Report {
    pub test: String,
    pub pass: bool,
    pub convergence: ConvergenceResult,
    pub idempotence: IdempotenceResult,
}

pub struct Snapshots<'a> {
    pub pre_a: &'a [StudyNote],
    pub pre_b: &'a [StudyNote],
    pub post_a: &'a [StudyNote],
    pub post_b: &'a [StudyNote],
    pub remeet_a: &'a [StudyNote],
    pub remeet_b: Option<&'a [StudyNote]>,
    pub top_k_pre: &'a [String],
    pub top_k_post: &'a [String],
}

fn index(notes: &[StudyNote]) -> BTreeMap<&str, &StudyNote> {
    notes.iter().map(|n| (n.id.as_str(), n)).collect()
}

fn ids(notes: &BTreeMap<&str, &StudyNote>) -> BTreeSet<String> {
    notes.keys().map(|id| (*id).to_owned()).collect()
}

pub fn detect_convergence(
    pre_a: &[StudyNote],
    pre_b: &[StudyNote],
    post_a: &[StudyNote],
    post_b: &[StudyNote],
) -> ConvergenceResult {
    let expected: BTreeSet<String> = pre_a.iter().chain(pre_b).map(|n| n.id.clone()).collect();
    let a = index(post_a);
    let b = index(post_b);
    let (a_ids, b_ids) = (ids(&a), ids(&b));

    let missing_from_a: Vec<String> = expected.difference(&a_ids).cloned().collect();
    let missing_from_b: Vec<String> = expected.difference(&b_ids).cloned().collect();
    // Only the intersection is diffed, so an id missing from one side is reported once, as
    // missing, rather than also as diverged.
    let diverged_ids: Vec<String> = a_ids
        .intersection(&b_ids)
        .filter(|id| a[id.as_str()] != b[id.as_str()])
        .cloned()
        .collect();

    ConvergenceResult {
        pass: missing_from_a.is_empty() && missing_from_b.is_empty() && diverged_ids.is_empty(),
        expected_union_size: expected.len(),
        actual_a_size: post_a.len(),
        actual_b_size: post_b.len(),
        missing_from_a,
        missing_from_b,
        diverged_ids,
    }
}

pub fn detect_idempotence(
    post_meet: &[StudyNote],
    post_remeet: &[StudyNote],
    top_k_pre: &[String],
    top_k_post: &[String],
) -> IdempotenceResult {
    let pre = index(post_meet);
    let post = index(post_remeet);
    let (pre_ids, post_ids) = (ids(&pre), ids(&post));

    let ids_added: Vec<String> = post_ids.difference(&pre_ids).cloned().collect();
    let ids_removed: Vec<String> = pre_ids.difference(&post_ids).cloned().collect();
    let content_changed_ids: Vec<String> = pre_ids
        .intersection(&post_ids)
        .filter(|id| pre[id.as_str()] != post[id.as_str()])
        .cloned()
        .collect();
    let drift = ordered_diff_count(top_k_pre, top_k_post);

    IdempotenceResult {
        pass: ids_added.is_empty()
            && ids_removed.is_empty()
            && content_changed_ids.is_empty()
            && drift == 0,
        ids_added,
        ids_removed,
        content_changed_ids,
        top_k_drift_count: drift,
        top_k_length: top_k_post.len(),
    }
}

pub fn ordered_diff_count(a: &[String], b: &[String]) -> usize {
    let prefix = a.iter().zip(b).filter(|(x, y)| x != y).count();
    prefix + a.len().abs_diff(b.len())
}

/// Builds the report the Dart CLI emits with `--ci`. B's re-meet snapshot is optional because R3
/// is a per-peer property; when both are present the report carries the first failing peer's
/// result, A before B, matching the Dart selection rule.
pub fn build_report(s: &Snapshots<'_>) -> Report {
    let convergence = detect_convergence(s.pre_a, s.pre_b, s.post_a, s.post_b);
    let idem_a = detect_idempotence(s.post_a, s.remeet_a, s.top_k_pre, s.top_k_post);
    let idempotence = match s.remeet_b {
        Some(remeet_b) if idem_a.pass => {
            let idem_b = detect_idempotence(s.post_b, remeet_b, s.top_k_pre, s.top_k_post);
            if idem_b.pass { idem_a } else { idem_b }
        }
        _ => idem_a,
    };
    Report {
        test: "holdout_34".to_owned(),
        pass: convergence.pass && idempotence.pass,
        convergence,
        idempotence,
    }
}

pub fn render_human(report: &Report) -> String {
    let verdict = |pass: bool| if pass { "PASS" } else { "FAIL" };
    let c = &report.convergence;
    let i = &report.idempotence;
    let mut out = format!("holdout_34: {}\n\n", verdict(report.pass));
    out += &format!("R4 (bidirectional merge): {}\n", verdict(c.pass));
    out += &format!(
        "  expected union size: {}, actual A={}, B={}\n",
        c.expected_union_size, c.actual_a_size, c.actual_b_size
    );
    for (label, list) in [
        ("missing from A", &c.missing_from_a),
        ("missing from B", &c.missing_from_b),
        ("diverged ids", &c.diverged_ids),
    ] {
        if !list.is_empty() {
            out += &format!("  {label}: {list:?}\n");
        }
    }
    out += &format!("\nR3 (sync idempotence): {}\n", verdict(i.pass));
    for (label, list) in [
        ("added on re-meet (should be empty)", &i.ids_added),
        ("removed on re-meet (should be empty)", &i.ids_removed),
        ("content changed on re-meet", &i.content_changed_ids),
    ] {
        if !list.is_empty() {
            out += &format!("  {label}: {list:?}\n");
        }
    }
    out += &format!(
        "  top-k drift count: {} (top-k length: {})\n",
        i.top_k_drift_count, i.top_k_length
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn note(id: &str, body: &str) -> StudyNote {
        StudyNote {
            id: id.to_owned(),
            topic: "saturn".to_owned(),
            contributor: "phone-a".to_owned(),
            body: body.to_owned(),
            tags: vec!["t".to_owned()],
            embedding: vec![0.1, 0.2, 0.3],
            created_at: DateTime::parse_from_rfc3339("2026-05-25T12:00:00Z")
                .unwrap()
                .with_timezone(&Utc),
            accepted_by: vec![],
            original_note_id: String::new(),
            original_contributor: String::new(),
        }
    }

    fn ids(xs: &[&str]) -> Vec<String> {
        xs.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn convergence_passes_when_both_hold_the_union() {
        let (t1, t2, t3) = (note("t1", "b"), note("t2", "b"), note("t3", "b"));
        let all = [t1.clone(), t2.clone(), t3.clone()];
        let r = detect_convergence(&[t1, t2], &[t3], &all, &all);
        assert!(r.pass);
        assert_eq!(r.expected_union_size, 3);
    }

    #[test]
    fn convergence_reports_a_note_missing_from_one_side_only_as_missing() {
        let (t1, t2) = (note("t1", "b"), note("t2", "b"));
        let both = [t1.clone(), t2.clone()];
        let r = detect_convergence(
            std::slice::from_ref(&t1),
            std::slice::from_ref(&t2),
            &both,
            std::slice::from_ref(&t1),
        );
        assert!(!r.pass);
        assert_eq!(r.missing_from_b, ids(&["t2"]));
        assert!(r.diverged_ids.is_empty());
    }

    #[test]
    fn convergence_flags_shared_ids_with_different_content() {
        let r = detect_convergence(
            &[note("t1", "b")],
            &[],
            &[note("t1", "b")],
            &[note("t1", "different")],
        );
        assert!(!r.pass);
        assert_eq!(r.diverged_ids, ids(&["t1"]));
    }

    #[test]
    fn idempotence_reports_adds_removes_changes_and_drift() {
        let before = [note("t1", "b"), note("t2", "b")];
        let after = [note("t1", "edited"), note("t3", "b")];
        let r = detect_idempotence(
            &before,
            &after,
            &ids(&["t1", "t2"]),
            &ids(&["t2", "t1", "t3"]),
        );
        assert!(!r.pass);
        assert_eq!(r.ids_added, ids(&["t3"]));
        assert_eq!(r.ids_removed, ids(&["t2"]));
        assert_eq!(r.content_changed_ids, ids(&["t1"]));
        assert_eq!(r.top_k_drift_count, 3);
    }

    #[test]
    fn report_prefers_the_failing_peer_for_idempotence() {
        let t1 = note("t1", "b");
        let ok = [t1.clone()];
        let changed = [note("t1", "changed")];
        let report = build_report(&Snapshots {
            pre_a: &ok,
            pre_b: &ok,
            post_a: &ok,
            post_b: &ok,
            remeet_a: &ok,
            remeet_b: Some(&changed),
            top_k_pre: &[],
            top_k_post: &[],
        });
        assert!(report.convergence.pass);
        assert!(!report.pass);
        assert_eq!(report.idempotence.content_changed_ids, ids(&["t1"]));
    }

    #[test]
    fn parsing_matches_dart_equality_on_timestamps_and_accepted_by() {
        let doc = |created: &str, accepted: serde_json::Value| {
            json!([{
                "_id": "t1", "topic": "saturn", "contributor": "phone-a", "body": "b",
                "tags": ["t"], "embedding": [1, 0.5], "createdAt": created,
                "acceptedBy": accepted
            }])
            .to_string()
        };
        let a = parse_snapshot(&doc("2026-05-25T12:00:00.000Z", json!(["y", "x", "y"]))).unwrap();
        let b = parse_snapshot(&doc("2026-05-25T14:00:00+02:00", json!(["x", "y"]))).unwrap();
        assert_eq!(a, b);
        assert_eq!(a[0].original_note_id, "");
    }

    #[test]
    fn report_json_keeps_the_dart_ci_field_names() {
        let t1 = note("t1", "b");
        let ok = [t1];
        let report = build_report(&Snapshots {
            pre_a: &ok,
            pre_b: &ok,
            post_a: &ok,
            post_b: &ok,
            remeet_a: &ok,
            remeet_b: None,
            top_k_pre: &[],
            top_k_post: &[],
        });
        let v = serde_json::to_value(&report).unwrap();
        assert_eq!(v["test"], "holdout_34");
        assert!(v["convergence"]["expected_union_size"].is_number());
        assert!(v["idempotence"]["topk_drift_count"].is_number());
    }
}
