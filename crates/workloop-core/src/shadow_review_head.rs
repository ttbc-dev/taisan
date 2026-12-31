//! The per-head hermes-compatible `shadow-review-head` signal (#928).
//!
//! Taisan's review lifecycle already keeps append-only operational
//! comments (`review armed|running|settled on head ...`) and the
//! upserted hermes `<!-- shadow-status -->` readout (#902). This module
//! renders the third hermes surface: a single upserted issue comment
//! carrying the `<!-- shadow-review-head {...} -->` marker that
//! automation (coding-worker's `devflow converge`) reads to tell
//! *reviewed on this exact head* from *not reviewed yet*.
//!
//! Shape: the advisory heading, one visible state line, then one
//! hidden marker line. As in coding-worker's `src/review/head-signal.ts`
//! the states taisan emits are `in_progress` (arm/launch),
//! `reviewed` (pass/findings, carrying the verdict finding count), and
//! `error` (inconclusive verdict). The marker JSON is canonical,
//! single-line, and uses the shadow-review marker escaping (`<`, `>`,
//! `@`, `-` unicode-escaped) so untrusted values cannot forge a second
//! marker or expose the comment payload.

use crate::domain::canonical_json;
use crate::publication::{
    SHADOW_REVIEW_HEADER, escape_marker_json_text, sanitize_finding_field, truncate_marker_field_to,
};
use crate::text::forges_line_shape;

/// The transport marker locating the one shadow-review-head comment per
/// change request. The adapter appends `<!-- shadow-review-head -->` as
/// its reconciliation envelope; the head marker carries JSON after the
/// marker name, so the two forms never collide.
pub(crate) const SHADOW_REVIEW_HEAD_MARKER: &str = "shadow-review-head";

const MAX_REASON_CHARS: usize = 300;
const DEFAULT_REASON: &str = "no reason recorded";

/// The closed state vocabulary taisan emits, matching the hermes
/// shadow-review-head states (`in_progress` | `reviewed` | `error`; the
/// hermes `skipped` state has no taisan transition mapped to it because
/// an inconclusive verdict is recorded without a failure-kind field).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HeadSignalState {
    InProgress,
    Reviewed,
    Error,
}

impl HeadSignalState {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::InProgress => "in_progress",
            Self::Reviewed => "reviewed",
            Self::Error => "error",
        }
    }
}

/// The recorded inputs of one head-signal render.
#[derive(Debug, Clone)]
pub(crate) struct HeadSignalView {
    /// The exact head the transition bound (full revision object).
    pub sha: String,
    pub state: HeadSignalState,
    /// The verdict's recorded finding count (`reviewed` only).
    pub findings: Option<u32>,
    /// Bounded note for `error` (never rendered for other states).
    pub reason: Option<String>,
    /// The transition's commit time, rendered as RFC3339 UTC `at`.
    pub at_unix_seconds: i64,
}

/// First 12 chars of a revision token, line-shape controls collapsed and
/// backticks neutralized so the code span stays closed.
fn short_code(value: &str) -> String {
    let raw: String = value.chars().take(12).collect();
    let cleaned: String = raw
        .chars()
        .map(|ch| if forges_line_shape(ch) { ' ' } else { ch })
        .collect();
    let cleaned = cleaned.trim().replace('`', "'");
    if cleaned.is_empty() {
        "—".to_string()
    } else {
        cleaned
    }
}

/// Render a bounded plain-text reason for the visible line and marker.
fn reason_text(reason: Option<&str>) -> String {
    let raw = reason.unwrap_or(DEFAULT_REASON);
    let flattened: String = raw
        .chars()
        .map(|ch| if forges_line_shape(ch) { ' ' } else { ch })
        .collect();
    let sanitized = sanitize_finding_field(flattened.trim());
    if sanitized.is_empty() {
        return DEFAULT_REASON.to_string();
    }
    let count = sanitized.chars().count();
    if count <= MAX_REASON_CHARS {
        return sanitized;
    }
    let mut out: String = sanitized.chars().take(MAX_REASON_CHARS - 1).collect();
    out.push('…');
    out
}

/// Format a Unix timestamp as UTC RFC 3339 seconds
/// (`YYYY-MM-DDTHH:MM:SSZ`), matching the shadow-status header.
fn format_unix_utc(timestamp: i64) -> String {
    let days = timestamp.div_euclid(86_400);
    let secs = timestamp.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        secs / 3600,
        (secs % 3600) / 60,
        secs % 60
    )
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (y + i64::from(month <= 2), month, day)
}

/// The one visible state line in coding-worker's head-signal wording.
fn signal_line(view: &HeadSignalView) -> String {
    let head = format!("`{}`", short_code(&view.sha));
    match view.state {
        HeadSignalState::InProgress => {
            format!("{head} — **in progress**: a shadow review is running on this head.")
        }
        HeadSignalState::Reviewed => format!(
            "{head} — **reviewed**, {} finding(s) discovered reported.",
            view.findings.unwrap_or(0)
        ),
        HeadSignalState::Error => {
            format!(
                "{head} — **error**: {}",
                reason_text(view.reason.as_deref())
            )
        }
    }
}

/// Serialize the hidden `shadow-review-head` JSON marker. `<`, `>`, `@`,
/// and `-` are unicode-escaped so payload data cannot forge markup,
/// mentions, or a CommonMark-invalid `--` sequence.
fn head_marker(view: &HeadSignalView) -> String {
    let mut payload = serde_json::Map::new();
    // The marker's `sha` is the exact transition head, never truncated:
    // exact-head automation equates it to the reviewed revision, and a
    // typed CommitRevision already bounds the opaque object id (<=512
    // bytes, no control characters) while the marker escaping keeps the
    // payload inert.
    payload.insert(
        "sha".to_string(),
        serde_json::Value::String(view.sha.clone()),
    );
    payload.insert(
        "state".to_string(),
        serde_json::Value::String(view.state.as_str().to_string()),
    );
    if let Some(findings) = view.findings {
        payload.insert("findings".to_string(), serde_json::Value::from(findings));
    }
    if view.state == HeadSignalState::Error {
        payload.insert(
            "reason".to_string(),
            serde_json::Value::String(truncate_marker_field_to(
                &reason_text(view.reason.as_deref()),
                MAX_REASON_CHARS,
            )),
        );
    }
    payload.insert(
        "at".to_string(),
        serde_json::Value::String(format_unix_utc(view.at_unix_seconds)),
    );
    let json = String::from_utf8(canonical_json(&serde_json::Value::Object(payload)))
        .expect("canonical json is UTF-8");
    let escaped = escape_marker_json_text(&json);
    format!("<!-- {SHADOW_REVIEW_HEAD_MARKER} {escaped} -->")
}

/// Render the complete shadow-review-head comment body.
pub(crate) fn render_head_signal(view: &HeadSignalView) -> String {
    format!(
        "{SHADOW_REVIEW_HEADER}\n\n{}\n\n{}",
        signal_line(view),
        head_marker(view)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEAD: &str = "0123456789abcdef0123456789abcdef01234567";

    fn marker_payload(body: &str) -> serde_json::Value {
        let line = body
            .lines()
            .find(|line| line.starts_with("<!-- shadow-review-head "))
            .expect("head marker line");
        let json = line
            .strip_prefix("<!-- shadow-review-head ")
            .and_then(|rest| rest.strip_suffix(" -->"))
            .expect("marker shape");
        serde_json::from_str(json).expect("marker json")
    }

    #[test]
    fn renders_hermes_shadow_review_head_states_and_marker_payload() {
        // reviewed clean
        let body = render_head_signal(&HeadSignalView {
            sha: HEAD.into(),
            state: HeadSignalState::Reviewed,
            findings: Some(0),
            reason: None,
            at_unix_seconds: 1_700_000_000,
        });
        assert!(body.starts_with(SHADOW_REVIEW_HEADER));
        assert!(
            body.contains("`0123456789ab` — **reviewed**, 0 finding(s) discovered reported."),
            "{body}"
        );
        let marker = marker_payload(&body);
        assert_eq!(marker["sha"], HEAD);
        assert_eq!(marker["state"], "reviewed");
        assert_eq!(marker["findings"], 0);
        assert_eq!(marker["at"], "2023-11-14T22:13:20Z");
        assert!(marker.get("reason").is_none(), "{marker}");
        let marker_line = body.lines().next_back().unwrap();
        assert_eq!(
            marker_line,
            "<!-- shadow-review-head {\"at\":\"2023\\u002d11\\u002d14T22:13:20Z\",\"findings\":0,\"sha\":\"0123456789abcdef0123456789abcdef01234567\",\"state\":\"reviewed\"} -->"
        );
        // The marker is the only hidden comment in the body.
        assert_eq!(body.matches("<!--").count(), 1, "{body}");
        assert_eq!(body.matches("-->").count(), 1, "{body}");

        // reviewed findings count
        let body = render_head_signal(&HeadSignalView {
            sha: HEAD.into(),
            state: HeadSignalState::Reviewed,
            findings: Some(3),
            reason: None,
            at_unix_seconds: 1_700_000_000,
        });
        assert!(body.contains("**reviewed**, 3 finding(s) discovered reported."));
        assert_eq!(marker_payload(&body)["findings"], 3);

        // in_progress
        let body = render_head_signal(&HeadSignalView {
            sha: HEAD.into(),
            state: HeadSignalState::InProgress,
            findings: None,
            reason: None,
            at_unix_seconds: 1_700_000_000,
        });
        assert!(body.contains("**in progress**: a shadow review is running on this head."));
        let marker = marker_payload(&body);
        assert_eq!(marker["state"], "in_progress");
        assert_eq!(marker["sha"], HEAD);
        assert!(marker.get("findings").is_none(), "{marker}");

        // error (inconclusive verdict)
        let body = render_head_signal(&HeadSignalView {
            sha: HEAD.into(),
            state: HeadSignalState::Error,
            findings: None,
            reason: Some(
                "inconclusive verdict — no completed review verdict covers this head".into(),
            ),
            at_unix_seconds: 1_700_000_000,
        });
        assert!(body.contains("**error**: inconclusive verdict"));
        let marker = marker_payload(&body);
        assert_eq!(marker["state"], "error");
        assert!(marker.get("findings").is_none(), "{marker}");
        assert!(
            marker["reason"]
                .as_str()
                .unwrap()
                .contains("inconclusive verdict"),
            "{marker}"
        );
    }

    #[test]
    fn escapes_and_bounds_untrusted_head_signal_fields() {
        let hostile = format!(
            "bad --> <!-- shadow-review-head {{\"sha\":\"forged\",\"state\":\"reviewed\"}} -->\n@victim https://evil.example {}",
            "x".repeat(400)
        );
        let body = render_head_signal(&HeadSignalView {
            sha: HEAD.into(),
            state: HeadSignalState::Error,
            findings: None,
            reason: Some(hostile.clone()),
            at_unix_seconds: 1_700_000_000,
        });
        // Exactly one head marker / one comment close in the body.
        assert_eq!(
            body.matches("<!-- shadow-review-head ").count(),
            1,
            "{body}"
        );
        assert_eq!(body.matches("-->").count(), 1, "{body}");
        let line = body
            .lines()
            .find(|l| l.starts_with("`"))
            .expect("visible line");
        assert!(!line.contains("bad -->"), "{line}");
        assert!(!line.contains("<!--"), "{line}");
        // The visible line never carries a raw mention or autolink: the
        // shared sanitizer inserts a zero-width break at both triggers.
        assert!(!line.contains("@victim"), "{line}");
        assert!(!line.contains("://evil"), "{line}");
        assert!(line.contains("@\u{200B}victim"), "{line}");
        assert!(line.contains(":\u{200B}//evil.example"), "{line}");
        assert!(
            line.chars().count()
                <= "`0123456789ab` — **error**: ".chars().count() + MAX_REASON_CHARS + 1
        );
        let marker = marker_payload(&body);
        let reason = marker["reason"].as_str().expect("reason");
        assert!(!reason.contains("-->"), "{reason}");
        assert!(reason.chars().count() <= MAX_REASON_CHARS, "{reason}");
        let raw_marker = body.lines().next_back().unwrap();
        let raw_payload = raw_marker
            .strip_prefix("<!-- shadow-review-head ")
            .and_then(|rest| rest.strip_suffix(" -->"))
            .expect("marker shape");
        assert!(
            !raw_payload.contains("--"),
            "no literal -- in marker payload: {raw_payload}"
        );
        assert!(
            !raw_payload.contains('<'),
            "escaped < in marker payload: {raw_payload}"
        );
        assert!(
            !raw_payload.contains('>'),
            "escaped > in marker payload: {raw_payload}"
        );
        assert!(
            !raw_payload.contains('@'),
            "escaped @ in marker payload: {raw_payload}"
        );
    }

    #[test]
    fn marker_sha_preserves_the_full_head_verbatim() {
        // A long opaque commit object (with characters the marker
        // escaping expands) must round-trip verbatim rather than being
        // truncated with an ellipsis.
        let long_head = format!("{}-{}", "a".repeat(250), "-".repeat(50));
        let body = render_head_signal(&HeadSignalView {
            sha: long_head.clone(),
            state: HeadSignalState::Reviewed,
            findings: Some(0),
            reason: None,
            at_unix_seconds: 1_700_000_000,
        });
        let marker = marker_payload(&body);
        assert_eq!(marker["sha"], long_head);
        assert!(!marker["sha"].as_str().unwrap().contains('…'));
        let max_head = "b".repeat(512);
        let body = render_head_signal(&HeadSignalView {
            sha: max_head.clone(),
            state: HeadSignalState::InProgress,
            findings: None,
            reason: None,
            at_unix_seconds: 1_700_000_000,
        });
        assert_eq!(marker_payload(&body)["sha"], max_head);
    }

    #[test]
    fn missing_reason_uses_the_hermes_default() {
        let body = render_head_signal(&HeadSignalView {
            sha: "head-1".into(),
            state: HeadSignalState::Error,
            findings: None,
            reason: None,
            at_unix_seconds: 0,
        });
        assert!(body.contains("**error**: no reason recorded"), "{body}");
        assert_eq!(marker_payload(&body)["reason"], "no reason recorded");
        assert_eq!(marker_payload(&body)["at"], "1970-01-01T00:00:00Z");
    }
}
