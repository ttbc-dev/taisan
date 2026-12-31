//! The persistent hermes-format shadow review status comment (#902):
//! the upserted status artifact (`status:<state>`, with settled
//! verdicts keyed as `status:settled:<publication_id>`; see
//! `docs/review-signals.md`) rewrites ONE issue comment per change
//! request with the
//! `<!-- shadow-status -->` marker so readers see the current-head
//! review state, open findings, and footer evidence at a glance.
//!
//! The rendering is derived from the latest committed verdict
//! publication and its sealed round at commit time and stored in the
//! signal row; retries reuse the stored body unchanged. All untrusted
//! finding fields use the same plain-text sanitization and marker
//! escaping as the verdict artifact (`publication.rs`, #882).

use crate::domain::canonical_json;
use crate::publication::{
    PublicationVerdict, ReconciledCounts, escape_marker_json_text, severity_icon,
    truncate_finding_field, truncate_marker_field_to,
};
use crate::text::forges_line_shape;

/// The public marker locating the one shadow status comment. The
/// adapter wraps this as `<!-- shadow-status -->` for the upsert key.
pub(crate) const SHADOW_STATUS_MARKER: &str = "shadow-status";
/// The InProgress headline text, shared with the resettle check so a
/// stored judgment row rendered while a review was running can be
/// recognized as in-progress even after the per-attempt armed/running
/// artifact was superseded.
pub(crate) const IN_PROGRESS_HEADLINE: &str = "⏳ Review in progress on this head";
/// The hidden heads marker line prefix.
const STATUS_HEADS_PREFIX: &str = "<!-- shadow-status ";
/// At most 20 open-finding rows are listed (the same bound as the
/// verdict findings block); the full body stays under 60000 chars.
const MAX_STATUS_ROWS: usize = 20;
const STATUS_BODY_LIMIT: usize = 60_000;
const MAX_MARKER_FIELD_BYTES: usize = 200;
const MAX_STATUS_FIELD_CHARS: usize = 200;

/// The derived headline state of the status comment, matching the
/// hermes `ShadowStatusState` vocabulary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShadowStatusState {
    Clean,
    Open,
    FixPending,
    InProgress,
    Inconclusive,
    Stale,
}

/// One open finding row for the status table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ShadowStatusRow {
    pub severity: Option<String>,
    pub position: Option<String>,
    pub summary: Option<String>,
    pub thread_id: Option<String>,
}

/// The recorded inputs of one status render.
#[derive(Debug, Clone)]
pub(crate) struct ShadowStatusView {
    pub state: ShadowStatusState,
    /// The live head this status reports (full revision object).
    pub current_head: String,
    /// The head the latest committed verdict examined, when one exists.
    pub verdict_head: Option<String>,
    /// Hex digest of the latest committed verdict artifact.
    pub verdict_digest: Option<String>,
    /// The displayed verdict's snapshot digest (taisan's
    /// `snapshot_sha256`, with the legacy `review-snapshot-<sha12>`
    /// id as a fallback). The footer renders its first 12 characters,
    /// matching the hermes `snapshot <sha12>` footer.
    pub snapshot_id: Option<String>,
    /// The recorded reconciliation counts of the displayed verdict.
    /// `None` when no verdict publication exists yet.
    pub reconciled: Option<ReconciledCounts>,
    /// Count of findings the displayed verdict's publication carries
    /// (`findings_count`), rendered as the hermes `posted` count.
    pub posted_findings: u32,
    /// The open findings of the latest verdict's sealed round.
    pub open: Vec<ShadowStatusRow>,
    /// Optional bounded note for an inconclusive outcome.
    pub note: Option<String>,
    /// Commit time recorded in the header (`updated <ts>`).
    pub updated_unix_seconds: i64,
}

/// Derive the headline state from the displayed verdict and head /
/// in-flight relationship (the hermes `deriveStatusState` table):
/// inconclusive dominates; a completed verdict on the live head is
/// clean/open; on a moved head an in-flight review wins, then
/// addressed findings, then a not-yet-dispatched new head.
pub(crate) fn derive_state(
    result: Option<PublicationVerdict>,
    head_moved: bool,
    in_flight: bool,
    open_total: usize,
    reported: u32,
) -> ShadowStatusState {
    // An in-flight armed/running transition is the current lifecycle
    // state and dominates any prior verdict on the same head (e.g. a
    // same-head re-review): the comment must say the review is running,
    // not repeat the previous verdict/inconclusive readout.
    if in_flight {
        return ShadowStatusState::InProgress;
    }
    let Some(result) = result else {
        return ShadowStatusState::Stale;
    };
    if result == PublicationVerdict::Inconclusive {
        return ShadowStatusState::Inconclusive;
    }
    if !head_moved {
        return if open_total == 0 {
            ShadowStatusState::Clean
        } else {
            ShadowStatusState::Open
        };
    }
    if open_total == 0 && reported > 0 {
        ShadowStatusState::FixPending
    } else {
        ShadowStatusState::Stale
    }
}

/// A short visible revision/digest token: first 12 chars, line-shape
/// controls collapsed, backticks kept from closing the code span.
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

/// Render the snapshot footer token: the first 12 characters of the
/// snapshot digest (line-shape controls collapsed, backticks replaced
/// so the code span stays closed), matching the hermes
/// `snapshot\`<sha12>\`` footer.
fn snapshot_token(value: &str) -> String {
    let collapsed: String = value
        .chars()
        .map(|ch| if forges_line_shape(ch) { ' ' } else { ch })
        .collect();
    let cleaned: String = collapsed
        .trim()
        .replace('`', "'")
        .chars()
        .take(12)
        .collect();
    if cleaned.is_empty() {
        "—".to_string()
    } else {
        cleaned
    }
}

/// Render one untrusted field as bounded plain table text.
fn status_field(value: Option<&str>, placeholder: &str) -> String {
    let rendered = value
        .map(|v| {
            let sanitized = truncate_finding_field(v);
            if sanitized.chars().count() > MAX_STATUS_FIELD_CHARS {
                sanitized.chars().take(MAX_STATUS_FIELD_CHARS).collect()
            } else {
                sanitized
            }
        })
        .unwrap_or_default();
    if rendered.is_empty() {
        placeholder.to_string()
    } else {
        rendered
    }
}

/// Table cell escape: single line, raw `|` backslash-escaped.
fn table_cell(value: &str) -> String {
    value.replace('|', "\\|")
}

/// A table cell field bounded to MAX_STATUS_FIELD_CHARS *after*
/// pipe escaping, so a pipe-heavy untrusted field cannot double past
/// the documented per-field bound.
fn table_field(value: Option<&str>, placeholder: &str) -> String {
    let base = status_field(value, placeholder);
    let escaped = table_cell(&base);
    if escaped.chars().count() <= MAX_STATUS_FIELD_CHARS {
        return escaped;
    }
    let budget = MAX_STATUS_FIELD_CHARS - 1;
    let mut out = String::new();
    let mut used = 0usize;
    for ch in base.chars() {
        let piece_len = 1 + usize::from(ch == '|');
        if used + piece_len > budget {
            break;
        }
        if ch == '|' {
            out.push('\\');
        }
        out.push(ch);
        used += piece_len;
    }
    out.push('…');
    out
}

fn render_row(row: &ShadowStatusRow) -> String {
    let severity = table_field(row.severity.as_deref(), "unspecified");
    let icon = severity_icon(row.severity.as_deref().unwrap_or(""));
    let position = table_field(row.position.as_deref(), "(no position)");
    let summary = table_field(row.summary.as_deref(), "(no summary)");
    let thread = table_field(row.thread_id.as_deref(), "—");
    format!(
        "| {} {} | {} — {} | {} |",
        icon, severity, position, summary, thread
    )
}

/// Serialize one hidden shadow-status JSON marker deterministically,
/// escaping `<`, `>`, `@`, and `-` so payload data cannot forge markup,
/// mentions, or a CommonMark-invalid `--` sequence.
fn status_heads_marker(view: &ShadowStatusView) -> String {
    let mut payload = serde_json::Map::new();
    payload.insert(
        "current_head".to_string(),
        serde_json::Value::String(truncate_marker_field_to(
            &view.current_head,
            MAX_MARKER_FIELD_BYTES,
        )),
    );
    if let Some(verdict_head) = &view.verdict_head {
        payload.insert(
            "verdict_head".to_string(),
            serde_json::Value::String(truncate_marker_field_to(
                verdict_head,
                MAX_MARKER_FIELD_BYTES,
            )),
        );
    }
    let json = String::from_utf8(canonical_json(&serde_json::Value::Object(payload)))
        .expect("canonical json is UTF-8");
    let escaped = escape_marker_json_text(&json);
    format!("{STATUS_HEADS_PREFIX}{escaped} -->")
}

/// Format a Unix timestamp as UTC RFC 3339 seconds (`YYYY-MM-DDTHH:MM:SSZ`).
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

/// Days since 1970-01-01 to a proleptic Gregorian `(year, month, day)`.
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

fn omission_note(omitted: usize, total: usize) -> String {
    format!("_… {omitted} of {total} open-finding row(s) omitted to fit the comment size limit._")
}

fn verdict_ref(view: &ShadowStatusView) -> Option<String> {
    let digest = view.verdict_digest.as_deref()?;
    let head = view.verdict_head.as_deref()?;
    Some(format!(
        "`{}` on `{}`",
        short_code(digest),
        short_code(head)
    ))
}

/// Render the complete shadow status comment body.
pub(crate) fn render_status(view: &ShadowStatusView) -> String {
    let head = format!("`{}`", short_code(&view.current_head));
    let updated = format_unix_utc(view.updated_unix_seconds);
    let reference = verdict_ref(view);
    let head_moved = view.verdict_head.as_deref() != Some(view.current_head.as_str());
    let stale = view.verdict_head.is_some() && head_moved;
    let note = view
        .note
        .as_deref()
        .map(|n| status_field(Some(n), ""))
        .filter(|n| !n.is_empty());

    let (headline, explanation, next): (String, String, String) = match view.state {
        ShadowStatusState::Clean => {
            let explanation = match &reference {
                Some(reference) => format!(
                    "The latest verdict ({reference}) reported no open findings at this head."
                ),
                None => "No open findings are recorded at this head.".to_string(),
            };
            (
                "✅ No open findings — merge-ready candidate".to_string(),
                explanation,
                "nothing to chase — land the PR or keep working; any later finding appears as a fresh thread."
                    .to_string(),
            )
        }
        ShadowStatusState::Open => {
            let explanation = match &reference {
                Some(reference) => format!(
                    "The latest verdict ({reference}) reported findings that are still open."
                ),
                None => "Findings recorded for this head are still open.".to_string(),
            };
            (
                format!("🔴 {} finding(s) open at this head", view.open.len()),
                explanation,
                "address the open findings — a follow-up review re-checks them on the next head."
                    .to_string(),
            )
        }
        ShadowStatusState::FixPending => {
            let explanation = match &reference {
                Some(reference) => format!(
                    "The last verdict ({reference}) reported findings; all are \
                     accepted or dismissed. A review of the current head has not \
                     completed yet."
                ),
                None => "Findings were reported earlier and a review of the current head has \
                         not completed yet."
                    .to_string(),
            };
            (
                "🟡 Findings addressed — re-review pending".to_string(),
                explanation,
                format!(
                    "a re-review of {head} runs on the next dispatch — new findings (if any) \
                     appear as fresh threads."
                ),
            )
        }
        ShadowStatusState::InProgress => {
            let explanation = match (&reference, view.verdict_head.as_deref()) {
                (Some(reference), Some(verdict_head)) => format!(
                    "A review of {head} is dispatched and has not concluded. The last \
                     completed verdict ({reference}) belongs to `{}`.",
                    short_code(verdict_head)
                ),
                _ => format!("A review of {head} is dispatched and has not concluded."),
            };
            (
                IN_PROGRESS_HEADLINE.to_string(),
                explanation,
                "wait for the in-flight review — its verdict replaces this state.".to_string(),
            )
        }
        ShadowStatusState::Inconclusive => {
            let verdict_head = view
                .verdict_head
                .as_deref()
                .map(|h| format!("`{}`", short_code(h)));
            let mut explanation = match (verdict_head, &note) {
                (Some(vh), Some(note)) => {
                    format!("The judge could not conclude on {vh} — {note}.")
                }
                (Some(vh), None) => format!("The judge could not conclude on {vh}."),
                (None, Some(note)) => format!("The judge could not conclude — {note}."),
                (None, None) => "The judge could not conclude.".to_string(),
            };
            if stale {
                explanation.push_str(&format!(" The head has since moved to {head}."));
            }
            (
                "⚪ Review inconclusive on this head — retry on the next dispatch".to_string(),
                explanation,
                "the outcome retries through its bounded path — inconclusive is a technical \
                 failure, not a review judgment, and a fresh verdict replaces this state when \
                 a review concludes."
                    .to_string(),
            )
        }
        ShadowStatusState::Stale => {
            let explanation = match (&reference, view.verdict_head.as_deref()) {
                (Some(reference), Some(verdict_head)) => format!(
                    "The head moved to {head} and nothing has been observed for it yet. \
                     The last verdict ({reference}) belongs to `{}`.",
                    short_code(verdict_head)
                ),
                _ => format!(
                    "No review verdict has been recorded for {head} yet; \
                     a review starts on the next dispatch."
                ),
            };
            (
                "⚪ New head — review not yet dispatched".to_string(),
                explanation,
                format!("a review of {head} starts on the next dispatch."),
            )
        }
    };

    let footer = format!(
        "<sub>verdict `{}` · snapshot `{}` · latest evidence head {head}</sub>",
        view.verdict_digest
            .as_deref()
            .map(short_code)
            .unwrap_or_else(|| "—".to_string()),
        view.snapshot_id
            .as_deref()
            .map(snapshot_token)
            .unwrap_or_else(|| "—".to_string()),
    );

    let reconciled_line = view.reconciled.map(|reconciled| {
        let mut line = format!(
            "Reconciled: {} posted · {} still-open · {} verified-fixed · {} kept-open · {} already-reported",
            view.posted_findings,
            reconciled.still_open,
            reconciled.verified_fixed,
            reconciled.kept_open,
            reconciled.already_reported,
        );
        if reconciled.inconclusive_withheld > 0 {
            line.push_str(&format!(
                " · {} inconclusive withheld",
                reconciled.inconclusive_withheld
            ));
        }
        line
    });

    let mut prefix_lines = vec![
        format!("<!-- {SHADOW_STATUS_MARKER} -->"),
        status_heads_marker(view),
        format!("🤖 **Shadow review status** — head {head} · updated {updated}"),
        String::new(),
        format!("**{headline}**"),
        explanation,
        String::new(),
    ];
    if stale && !view.open.is_empty() {
        prefix_lines.push(format!(
            "_Open findings below belong to the verdict on `{}` — the current head {head} \
             has no completed review yet._",
            short_code(view.verdict_head.as_deref().unwrap_or(""))
        ));
        prefix_lines.push(String::new());
    }
    prefix_lines.push("| Severity | Finding | Thread |".to_string());
    prefix_lines.push("|---|---|---|".to_string());
    let prefix = prefix_lines.join("\n");

    let total = view.open.len();
    let rows: Vec<String> = if total == 0 {
        vec!["| — | (none open at last verdict) | — |".to_string()]
    } else {
        view.open.iter().map(render_row).collect()
    };
    let candidate_rows = rows.len().min(if total == 0 { 1 } else { MAX_STATUS_ROWS });
    let mut tail_lines = Vec::new();
    if let Some(line) = reconciled_line {
        tail_lines.push(line);
        tail_lines.push(String::new());
    }
    tail_lines.push(format!("Next: {next}"));
    tail_lines.push(String::new());
    tail_lines.push(footer);
    let tail = format!("\n\n{}", tail_lines.join("\n"));
    let prefix_len = prefix.chars().count();
    let tail_len = tail.chars().count();

    let mut included = 0usize;
    let mut rows_len = 0usize;
    for (i, row) in rows.iter().take(candidate_rows).enumerate() {
        let row_len = 1 + row.chars().count();
        let omitted_if = if total == 0 { 0 } else { total - (i + 1) };
        let note_len = if omitted_if > 0 {
            2 + omission_note(omitted_if, total).chars().count()
        } else {
            0
        };
        if prefix_len + rows_len + row_len + note_len + tail_len > STATUS_BODY_LIMIT {
            break;
        }
        included += 1;
        rows_len += row_len;
    }

    let mut body = prefix;
    for row in rows.iter().take(included) {
        body.push('\n');
        body.push_str(row);
    }
    let omitted = total.saturating_sub(included);
    if omitted > 0 {
        body.push_str("\n\n");
        body.push_str(&omission_note(omitted, total));
    }
    body.push_str(&tail);
    body
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(state: ShadowStatusState, open: Vec<ShadowStatusRow>) -> ShadowStatusView {
        ShadowStatusView {
            state,
            current_head: "b".repeat(40),
            verdict_head: Some("b".repeat(40)),
            verdict_digest: Some("v".repeat(64)),
            snapshot_id: Some("round-abc".into()),
            reconciled: None,
            posted_findings: 0,
            open,
            note: None,
            updated_unix_seconds: 1_700_000_000,
        }
    }

    fn row(severity: &str, position: &str, summary: &str, thread: Option<&str>) -> ShadowStatusRow {
        ShadowStatusRow {
            severity: Some(severity.into()),
            position: Some(position.into()),
            summary: Some(summary.into()),
            thread_id: thread.map(str::to_string),
        }
    }

    fn status_markers(body: &str) -> Vec<serde_json::Value> {
        body.lines()
            .filter_map(|line| {
                line.strip_prefix(STATUS_HEADS_PREFIX)
                    .and_then(|rest| rest.strip_suffix(" -->"))
            })
            .map(|json| {
                serde_json::from_str(json).unwrap_or_else(|err| panic!("marker json {json}: {err}"))
            })
            .collect()
    }

    #[test]
    fn renders_every_hermes_status_state_with_required_sections() {
        let states = [
            (
                ShadowStatusState::Clean,
                "✅ No open findings — merge-ready candidate",
                vec![],
                "Next: nothing to chase — land the PR or keep working; any later finding appears as a fresh thread.",
            ),
            (
                ShadowStatusState::Open,
                "🔴 1 finding(s) open at this head",
                vec![row("high", "src/a.rs:10", "boundary bug", Some("thr-1"))],
                "Next: address the open findings — a follow-up review re-checks them on the next head.",
            ),
            (
                ShadowStatusState::FixPending,
                "🟡 Findings addressed — re-review pending",
                vec![],
                "Next: a re-review of `bbbbbbbbbbbb` runs on the next dispatch — new findings (if any) appear as fresh threads.",
            ),
            (
                ShadowStatusState::InProgress,
                "⏳ Review in progress on this head",
                vec![],
                "Next: wait for the in-flight review — its verdict replaces this state.",
            ),
            (
                ShadowStatusState::Inconclusive,
                "⚪ Review inconclusive on this head — retry on the next dispatch",
                vec![],
                "Next: the outcome retries through its bounded path — inconclusive is a technical failure, not a review judgment, and a fresh verdict replaces this state when a review concludes.",
            ),
            (
                ShadowStatusState::Stale,
                "⚪ New head — review not yet dispatched",
                vec![],
                "Next: a review of `bbbbbbbbbbbb` starts on the next dispatch.",
            ),
        ];
        for (state, headline, open, next) in states {
            let body = render_status(&view(state, open));
            assert_eq!(body.lines().next(), Some("<!-- shadow-status -->"));
            assert!(
                body.contains("🤖 **Shadow review status** — head `bbbbbbbbbbbb` · updated 2023-11-14T22:13:20Z"),
                "{body}"
            );
            assert!(body.contains(&format!("**{headline}**")), "{body}");
            assert!(body.contains(&format!("\n{next}\n")), "{body}");
            assert!(body.contains("| Severity | Finding | Thread |"), "{body}");
            assert!(body.contains("|---|---|---|"), "{body}");
            assert!(body.contains(
                "<sub>verdict `vvvvvvvvvvvv` · snapshot `round-abc` · latest evidence head `bbbbbbbbbbbb`</sub>"
            ), "{body}");
            // The table (and reconciled line, when present) sit before
            // Next, which precedes the footer — the hermes order.
            let table = body.find("| Severity | Finding | Thread |").unwrap();
            let next_at = body.find(next).unwrap();
            let footer = body.find("<sub>verdict ").unwrap();
            assert!(table < next_at && next_at < footer, "{body}");
            let markers = status_markers(&body);
            assert_eq!(markers.len(), 1, "{body}");
            assert_eq!(markers[0]["current_head"], "b".repeat(40));
            assert_eq!(markers[0]["verdict_head"], "b".repeat(40));
        }
    }

    #[test]
    fn hermes_fixture_renders_matching_clean_status_shape() {
        // Reference captured from hermes-setup PR #879 (coding-worker
        // shadow status). The taisan acceptance for #926 omits the
        // zero `0 inconclusive withheld` suffix, keeps taisan's
        // seconds-precision timestamp, and renders the 12-char snapshot
        // digest; everything else matches byte-for-byte.
        let view = ShadowStatusView {
            state: ShadowStatusState::Clean,
            current_head: "17bfaadef837c57ed86ffb5093243c48a45b1db2".into(),
            verdict_head: Some("17bfaadef837c57ed86ffb5093243c48a45b1db2".into()),
            verdict_digest: Some("87b5cc14cd42".into()),
            snapshot_id: Some("e6dfce70848b".into()),
            reconciled: Some(ReconciledCounts::default()),
            posted_findings: 0,
            open: vec![],
            note: None,
            updated_unix_seconds: 1_798_167_120,
        };
        let rendered = render_status(&view);
        let fixture =
            include_str!("../../../fixtures/review-signals/hermes-shadow-status-pr879.md");
        let expected = fixture
            .trim_end()
            .replace("updated 2026-12-25T02:52Z", "updated 2026-12-25T02:52:00Z")
            .replace(" · 0 inconclusive withheld", "");
        assert_eq!(rendered, expected);
    }

    #[test]
    fn reconciled_line_emits_for_verdicts_and_withheld_only_when_nonzero() {
        let mut v = view(ShadowStatusState::Open, vec![]);
        // No verdict publication: no reconciled line.
        assert!(!render_status(&v).contains("Reconciled:"));
        v.reconciled = Some(ReconciledCounts {
            still_open: 2,
            regressed: 1,
            verified_fixed: 3,
            kept_open: 4,
            already_reported: 5,
            inconclusive_withheld: 0,
        });
        v.posted_findings = 2;
        let body = render_status(&v);
        assert!(
            body.contains(
                "Reconciled: 2 posted · 2 still-open · 3 verified-fixed · 4 kept-open · 5 already-reported"
            ),
            "{body}"
        );
        assert!(!body.contains("inconclusive withheld"), "{body}");
        let table = body.find("| Severity | Finding | Thread |").unwrap();
        let reconciled = body.find("Reconciled: ").unwrap();
        let next = body.find("Next: ").unwrap();
        let footer = body.find("<sub>verdict ").unwrap();
        assert!(
            table < reconciled && reconciled < next && next < footer,
            "{body}"
        );

        v.reconciled = Some(ReconciledCounts {
            inconclusive_withheld: 2,
            ..ReconciledCounts::default()
        });
        let body = render_status(&v);
        assert!(
            body.contains(
                "Reconciled: 2 posted · 0 still-open · 0 verified-fixed · 0 kept-open · 0 already-reported · 2 inconclusive withheld"
            ),
            "{body}"
        );
    }

    #[test]
    fn derive_state_table_and_open_rows_follow_latest_verdict_and_dispositions() {
        // No verdict, in-flight vs not.
        assert_eq!(
            derive_state(None, false, true, 0, 0),
            ShadowStatusState::InProgress
        );
        assert_eq!(
            derive_state(None, false, false, 0, 0),
            ShadowStatusState::Stale
        );
        // In-flight dominates; otherwise inconclusive dominates
        // head/open state.
        for (moved, open) in [(false, 0), (true, 0)] {
            assert_eq!(
                derive_state(
                    Some(PublicationVerdict::Inconclusive),
                    moved,
                    false,
                    open,
                    0
                ),
                ShadowStatusState::Inconclusive
            );
        }
        assert_eq!(
            derive_state(Some(PublicationVerdict::Inconclusive), true, true, 3, 0),
            ShadowStatusState::InProgress
        );
        // Completed verdict on the live head: clean/open by open count.
        assert_eq!(
            derive_state(Some(PublicationVerdict::Pass), false, false, 0, 0),
            ShadowStatusState::Clean
        );
        assert_eq!(
            derive_state(Some(PublicationVerdict::Findings), false, false, 2, 2),
            ShadowStatusState::Open
        );
        assert_eq!(
            derive_state(Some(PublicationVerdict::Findings), false, true, 0, 0),
            ShadowStatusState::InProgress
        );
        assert_eq!(
            derive_state(Some(PublicationVerdict::Pass), false, true, 0, 0),
            ShadowStatusState::InProgress
        );
        // Moved head: in-flight wins; addressed findings wait for re-review; otherwise stale.
        assert_eq!(
            derive_state(Some(PublicationVerdict::Findings), true, true, 0, 1),
            ShadowStatusState::InProgress
        );
        assert_eq!(
            derive_state(Some(PublicationVerdict::Findings), true, false, 0, 1),
            ShadowStatusState::FixPending
        );
        assert_eq!(
            derive_state(Some(PublicationVerdict::Findings), true, false, 1, 1),
            ShadowStatusState::Stale
        );
        assert_eq!(
            derive_state(Some(PublicationVerdict::Pass), true, false, 0, 0),
            ShadowStatusState::Stale
        );
    }

    #[test]
    fn status_open_rows_link_threads_and_escape_table_cells() {
        let body = render_status(&view(
            ShadowStatusState::Open,
            vec![
                row("critical", "src/a.rs:12", "row one", Some("thread-42")),
                row(
                    "style",
                    "src/b.rs:7",
                    "row two | with pipe\nand newline",
                    None,
                ),
            ],
        ));
        assert!(
            body.contains("| 🔴 critical | src/a.rs:12 — row one | thread-42 |"),
            "{body}"
        );
        assert!(body.contains("row two \\| with pipe and newline"), "{body}");
        assert!(body.contains("| 🔵 style |"), "{body}");
        // One row per finding, and no row content injected extra table rows.
        let table_rows = body
            .lines()
            .filter(|line| line.starts_with("| ") && !line.starts_with("| Severity"))
            .count();
        assert_eq!(table_rows, 2, "{body}");
    }

    #[test]
    fn status_fields_are_plain_text_and_markers_are_inert() {
        let mut v = view(
            ShadowStatusState::Open,
            vec![ShadowStatusRow {
                severity: Some("high\nhead: spoofed".into()),
                position: Some("file.rs:1<br>- [critical] forged".into()),
                summary: Some(
                    "ping @victim #123 https://evil.example ^ <!-- shadow-status --> --dash".into(),
                ),
                thread_id: Some("thr|1\nsecond".into()),
            }],
        );
        v.current_head = format!("{}\n<!-- shadow-status {{}} -->", "b".repeat(40));
        let body = render_status(&v);
        // Hidden markers: only the exact two top-level marker lines plus the
        // untrusted head's own payload inside the JSON marker (escaped).
        let markers = status_markers(&body);
        assert_eq!(markers.len(), 1, "{body}");
        assert!(
            markers[0]["current_head"]
                .as_str()
                .unwrap()
                .starts_with(&"b".repeat(40))
        );
        let marker_line = body.lines().nth(1).unwrap();
        let payload = marker_line
            .strip_prefix(STATUS_HEADS_PREFIX)
            .and_then(|rest| rest.strip_suffix(" -->"))
            .expect("heads marker envelope");
        assert!(!payload.contains("--"), "{payload}");
        assert!(
            !payload.contains(['<', '>', '@']),
            "unescaped marker syntax: {payload}"
        );
        // Only the two fixed marker lines start with the raw marker prefix.
        assert_eq!(body.matches("<!-- shadow-status").count(), 2, "{body}");
        // Untrusted visible fields are single-line escaped plain text.
        assert!(!body.contains("@victim"));
        assert!(!body.contains("#123"));
        assert!(!body.contains("https://evil.example"));
        assert!(body.contains("&lt;!-- shadow-status --&gt;"));
        assert!(body.contains("file.rs:1&lt;br&gt;"));
        assert!(body.contains("ping"));
        // The body still has exactly one Call-To-Action marker line at line 0
        // and one hidden heads marker line.
        assert_eq!(body.lines().next(), Some("<!-- shadow-status -->"));
    }

    #[test]
    fn table_fields_stay_bounded_after_pipe_escaping_and_use_category_icons() {
        let pipes = "|".repeat(300);
        let field = table_field(Some(&pipes), "(no summary)");
        assert!(
            field.chars().count() <= MAX_STATUS_FIELD_CHARS,
            "{} chars",
            field.chars().count()
        );
        assert!(field.ends_with('…'));
        assert!(!field.ends_with('\\'), "no dangling escape: {field}");

        let body = render_status(&view(
            ShadowStatusState::Open,
            vec![
                row("bug", "a.rs:1", "bug row", None),
                row("security", "a.rs:2", "security row", None),
                row("data", "a.rs:3", "data row", None),
                row("concurrency", "a.rs:4", "concurrency row", None),
                row("docs", "a.rs:5", "docs row", None),
            ],
        ));
        assert!(body.contains("| 🔴 bug |"), "{body}");
        assert!(body.contains("| 🔴 security |"), "{body}");
        assert!(body.contains("| 🟡 data |"), "{body}");
        assert!(body.contains("| 🟡 concurrency |"), "{body}");
        assert!(body.contains("| 🔵 docs |"), "{body}");
    }

    #[test]
    fn a_large_open_table_is_bounded_with_an_omission_note() {
        let open: Vec<_> = (0..25)
            .map(|i| {
                row(
                    "low",
                    &format!("src/f{i}.rs:1"),
                    &format!("finding {i}"),
                    None,
                )
            })
            .collect();
        let body = render_status(&view(ShadowStatusState::Open, open));
        let listed = body
            .lines()
            .filter(|line| line.starts_with("| 🔵 low |"))
            .count();
        assert_eq!(listed, MAX_STATUS_ROWS, "{body}");
        assert!(
            body.contains("_… 5 of 25 open-finding row(s) omitted"),
            "{body}"
        );
        assert!(body.chars().count() <= STATUS_BODY_LIMIT);
    }

    #[test]
    fn stale_open_findings_note_names_the_older_verdict_head() {
        let mut v = view(
            ShadowStatusState::InProgress,
            vec![row("high", "a.rs:1", "leftover", None)],
        );
        v.verdict_head = Some("a".repeat(40));
        let body = render_status(&v);
        assert!(
            body.contains("**⏳ Review in progress on this head**"),
            "{body}"
        );
        assert!(
            body.contains(
                "_Open findings below belong to the verdict on `aaaaaaaaaaaa` — the current head `bbbbbbbbbbbb` has no completed review yet._"
            ),
            "{body}"
        );
        assert!(
            body.contains(
                "The last completed verdict (`vvvvvvvvvvvv` on `aaaaaaaaaaaa`) belongs to `aaaaaaaaaaaa`."
            ),
            "{body}"
        );
    }

    #[test]
    fn status_body_budget_caps_rows_and_keeps_header_footer() {
        let long = "あ".repeat(300);
        let open: Vec<_> = (0..20)
            .map(|i| {
                row(
                    &format!("sev{i}"),
                    &format!("{long}{i}"),
                    &format!("{long}{i}"),
                    Some(&long),
                )
            })
            .collect();
        let body = render_status(&view(ShadowStatusState::Open, open));
        assert!(body.chars().count() <= STATUS_BODY_LIMIT);
        assert!(body.starts_with("<!-- shadow-status -->"));
        assert!(body.contains("<sub>verdict `vvvvvvvvvvvv`"));
        // Each cell field is bounded before the body-budget pass.
        assert!(!body.contains(&"あ".repeat(201)));
    }

    #[test]
    fn stale_without_a_verdict_never_claims_the_head_moved() {
        let mut v = view(ShadowStatusState::Stale, vec![]);
        v.verdict_head = None;
        v.verdict_digest = None;
        v.snapshot_id = None;
        let body = render_status(&v);
        assert!(
            body.contains("**⚪ New head — review not yet dispatched**"),
            "{body}"
        );
        assert!(
            body.contains("No review verdict has been recorded for `bbbbbbbbbbbb` yet"),
            "{body}"
        );
        assert!(!body.contains("head moved"), "{body}");
        assert!(!body.contains("nothing has been observed"), "{body}");
        assert!(!body.contains("The last verdict"), "{body}");
    }

    #[test]
    fn footer_renders_the_12_char_snapshot_digest() {
        let mut v = view(ShadowStatusState::Clean, vec![]);
        v.snapshot_id =
            Some("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".into());
        let body = render_status(&v);
        assert!(body.contains("snapshot `0123456789ab`"), "{body}");
        v.snapshot_id = Some("round-`x`".into());
        let body = render_status(&v);
        assert!(body.contains("snapshot `round-'x'`"), "{body}");
        v.snapshot_id = Some("\n".into());
        let body = render_status(&v);
        assert!(body.contains("snapshot `—`"), "{body}");
    }

    #[test]
    fn timestamp_formats_utc_rfc3339() {
        assert_eq!(format_unix_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(format_unix_utc(1_700_000_000), "2023-11-14T22:13:20Z");
        assert_eq!(format_unix_utc(1_702_512_000), "2023-12-14T00:00:00Z");
    }
}
