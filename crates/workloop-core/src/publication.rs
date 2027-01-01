//! The review-verdict publication ledger (#312,
//! `docs/review-publication.md`): every terminal review verdict
//! commits a durable publication obligation in the same transaction
//! as the verdict itself — a sealed complete round's pass or findings
//! ([`crate::work`]'s `seal_round`), or the review lane's terminal
//! failure classes (`park_review_failure`,
//! `collection_limit_exceeded`). The ledger row outlives the outbox
//! intent that is its current delivery vehicle: `pending` until a
//! matching applied receipt lands, `delivered` on that receipt, and
//! `superseded` when a newer head's verdict — or a head move that
//! makes the artifact un-postable under the intent's head guard —
//! retires it. A failed vehicle never fails the run: the row stays
//! `pending` and the bounded service pass re-mints a vehicle under
//! the next live Execution.

use serde::{Deserialize, Serialize};

use crate::domain::{
    EventSequence, Execution, FindingDecidability, FindingOccurrence, Work, WorkId, canonical_json,
    sha256_hex,
};
use crate::identity::{
    ActorRole, ChangeRequestRef, CommitRevision, DiffTarget, HostCapability, RepositoryRef,
};
use crate::observation::{HostActionStatus, ObservationFact};
use crate::store::{Effect, HostAction, ReadView, Store, StoreError, TxView};
use crate::text::forges_line_shape;
use crate::work::WorkloopConfig;

/// The verdict class an obligation publishes. The stored tag is the
/// closed vocabulary (`pass` / `findings` / `inconclusive`) recorded on
/// the obligation and carried by the summary state line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicationVerdict {
    Pass,
    Findings,
    Inconclusive,
}

impl PublicationVerdict {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Findings => "findings",
            Self::Inconclusive => "inconclusive",
        }
    }
}

/// One rendered category bucket the verdict artifact's count line
/// carries (#900): the display-ready category string (sanitized and
/// bounded at commit time) and how many findings fall in it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CategoryCount {
    pub category: String,
    pub count: u32,
}

/// The reconciliation recap the hermes shadow-review summary shape
/// carries (#900). Taisan does not run hermes' cross-round finding
/// reconciliation, so the five rendered counts stay zero for a fresh
/// verdict; `inconclusive_withheld` records the occurrences the
/// producer expressly marked `FindingDecidability::Inconclusive` and
/// renders as a separate line only when non-zero (#927).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ReconciledCounts {
    pub still_open: u32,
    pub regressed: u32,
    pub verified_fixed: u32,
    pub kept_open: u32,
    pub already_reported: u32,
    pub inconclusive_withheld: u32,
}

/// One inline PR review comment attached to a head-bound review
/// publication (#904): the validated safe repository path, the positive
/// line on the review's RIGHT side, and the rendered hermes finding body
/// (advisory header, category/claim/evidence, shadow-review marker).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InlineReviewComment {
    pub path: String,
    pub line: u64,
    pub body: String,
}

/// The positive fix evidence a cross-round `verified_fixed` closure
/// rests on (#936): `code_change` means the anchored line itself was
/// deleted or rewritten between the prior and current heads;
/// `region_change` means the anchored line survives as context inside
/// an edited hunk. Omission alone is never fix evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FixEvidence {
    CodeChange,
    RegionChange,
}

impl FixEvidence {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::CodeChange => "code_change",
            Self::RegionChange => "region_change",
        }
    }
}

/// One bounded unified-diff patch between two heads that the adapter
/// observed and recorded as positive-evidence input (#936). Bounded at
/// the adapter before ingest; the parser in this module also bounds
/// defensively.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReviewDiffFile {
    pub path: String,
    pub patch: String,
}

/// One prior own finding positively verified fixed against the current
/// head (#936): the durable lifecycle record carried on the publication
/// obligation so replies/resolutions and body-only closure markers are
/// deterministic across replay/restart.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedFixedTarget {
    pub finding_key: String,
    pub prior_publication_id: String,
    pub prior_head: String,
    pub path: Option<String>,
    pub line: Option<u64>,
    /// `true` when the prior finding was posted as an inline review
    /// thread; `false` when it was body-only (summary-folded), which is
    /// closed with an `outdated: true` marker in the new summary body.
    pub inline: bool,
    pub evidence: FixEvidence,
    /// Unique durable reply tracking marker for the lifecycle action.
    pub reply_marker: String,
    pub resolved_body: String,
    pub unresolved_body: String,
}

/// The reconciliation lifecycle plan recorded on a publication
/// obligation (#936). Empty for a verdict with no verified-fixed prior
/// finding.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct FindingLifecycle {
    pub verified_fixed: Vec<VerifiedFixedTarget>,
}

/// Canonical order-independent view of inline comments: the host's
/// findings listing order is not part of the payload identity, so
/// comparison and digest normalize by `(path, line, body)`.
fn inline_comment_sort_key(comment: &InlineReviewComment) -> (&str, u64, &str) {
    (comment.path.as_str(), comment.line, comment.body.as_str())
}

/// Whether two inline-comment sets carry the same entries regardless of
/// host listing order.
pub fn inline_comments_match(left: &[InlineReviewComment], right: &[InlineReviewComment]) -> bool {
    let mut left: Vec<_> = left.iter().map(inline_comment_sort_key).collect();
    let mut right: Vec<_> = right.iter().map(inline_comment_sort_key).collect();
    left.sort_unstable();
    right.sort_unstable();
    left == right
}

/// Digest of the inline comments attached to one review feedback
/// intent — the receipt-side identity that binds the stored review's
/// inline comments to the immutable action payload. Order-normalized so
/// a host listing in a different order still yields the same digest.
pub fn review_comments_digest(comments: &[InlineReviewComment]) -> String {
    let mut sorted: Vec<&InlineReviewComment> = comments.iter().collect();
    sorted.sort_unstable_by_key(|comment| inline_comment_sort_key(comment));
    sha256_hex(
        "review-comments-v1",
        &canonical_json(&serde_json::json!(sorted)),
    )
}

/// Heading for inline findings folded into the summary body after the
/// host refuses the inline-anchor review POST (#904).
const SHADOW_DEGRADED_HEADING: &str =
    "Findings not posted inline (host rejected the inline anchors):";

/// The deterministic body-only review body used when the host refuses
/// the inline-anchor review POST: the recorded summary body with the
/// inline finding entries folded in before the snapshot line (or
/// appended when the body has no snapshot line). Reconcile and the
/// own-review poll exclusion recompute this same body from the recorded
/// payload, so a degraded post is identifiable without a transport
/// marker.
pub fn degraded_review_body(body: &str, inline_comments: &[InlineReviewComment]) -> String {
    if inline_comments.is_empty() {
        return body.to_string();
    }
    let mut section = format!("\n\n{SHADOW_DEGRADED_HEADING}");
    for comment in inline_comments {
        let entry = comment
            .body
            .strip_prefix(SHADOW_REVIEW_HEADER)
            .map(str::trim_start)
            .unwrap_or(&comment.body);
        section.push_str("\n\n");
        section.push_str(entry);
    }
    if let Some(index) = body.rfind("\n\nsnapshot ") {
        let (before, after) = body.split_at(index);
        format!("{before}{section}{after}")
    } else {
        format!("{body}{section}")
    }
}

/// Delivery state of one obligation. `pending` is the only open
/// state: a `delivered` artifact landed and a `superseded` row can
/// never land — both terminal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PublicationState {
    Pending,
    Delivered,
    Superseded,
}

impl PublicationState {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Delivered => "delivered",
            Self::Superseded => "superseded",
        }
    }
}

/// One durable publication obligation — one row per
/// `(repository, change_request, head, verdict, findings_count)`,
/// enforced by the `one_publication_per_verdict` unique index.
/// `recorded_seq` doubles as the row's optimistic version, the same
/// contract `review_arms` follows.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewPublication {
    pub publication_id: String,
    pub work_id: WorkId,
    pub repository: RepositoryRef,
    pub change_request: String,
    /// The full change ref the artifact targets.
    pub change: ChangeRequestRef,
    /// The head the verdict examined — the artifact's `expected_head`
    /// guard and its stated subject.
    pub head: CommitRevision,
    pub verdict: PublicationVerdict,
    pub findings_count: u32,
    /// Content digest of the verdict (target + verdict class + the
    /// ordered finding content) — the artifact's `verdict \`<sha12>\``
    /// identity and the hidden verdict marker's `verdict_sha256`.
    pub verdict_sha256: String,
    /// The reviewed change's hermes live-snapshot identity
    /// (`live-<sanitized repository>-pr-<display number>`).
    pub snapshot_id: String,
    /// Digest of the reviewed diff-target snapshot — the artifact's
    /// `snapshot_sha256` and the hidden verdict marker field.
    pub snapshot_sha256: String,
    /// Category buckets the summary count line renders, sorted by
    /// display category. Recorded at verdict commit so the posted body
    /// and the durable obligation can never disagree.
    pub category_counts: Vec<CategoryCount>,
    /// The reconciliation recap line's counts (#900).
    pub reconciled_counts: ReconciledCounts,
    /// Run identity: the Execution whose verdict this publishes.
    pub run_id: String,
    /// The sealed round a pass/findings verdict came from.
    pub round_id: Option<String>,
    /// The obligation's durable delivery marker — unique per
    /// obligation, kept on the ledger/query surface; the PR review
    /// body omits it and reconciles by exact body, head, and author.
    pub marker: String,
    /// The exact summary artifact body the vehicle posts (inline
    /// anchored findings are carried by `inline_comments`, never
    /// duplicated here).
    pub body: String,
    /// Anchored findings posted as inline PR review comments on the
    /// same head-bound review (#904), rendered and bounded at commit
    /// time.
    #[serde(default)]
    pub inline_comments: Vec<InlineReviewComment>,
    /// Cross-round verified-fixed lifecycle plan (#936): the prior own
    /// findings positively verified fixed by this verdict, with the
    /// deterministic reply bodies/markers. Empty for rows written before
    /// the lifecycle existed.
    #[serde(default)]
    pub lifecycle: FindingLifecycle,
    /// The current delivery vehicle's action id; `None` between
    /// vehicles.
    pub action_id: Option<String>,
    pub state: PublicationState,
    /// Delivery vehicles minted for this obligation, counting the
    /// commit-time mint — the bounded re-issue budget debits here.
    pub attempts: u32,
    /// The most recent vehicle's recorded failure, for the queryable
    /// pending row.
    pub last_failure: Option<String>,
    pub recorded_seq: EventSequence,
    pub delivered_seq: Option<EventSequence>,
}

/// One append-only publication-ledger decision row — the same shape
/// `review_arm_decisions` carries (`decision`/`reason`/`seq`), without
/// a producer axis: only the verdict commit and the service pass
/// write here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicationDecision {
    pub publication_id: String,
    pub seq: EventSequence,
    /// `committed` | `vehicle_minted` | `vehicle_unavailable` |
    /// `delivered` | `delivery_failed` | `superseded` | `reissued` |
    /// `exhausted`
    pub decision: String,
    pub reason: Option<String>,
}

/// What one bounded publication-service pass decided.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct PublicationServiceReport {
    pub scanned: usize,
    pub reissued: usize,
    pub superseded: usize,
    pub exhausted: usize,
    pub delivered: usize,
    pub failed_ids: Vec<String>,
    /// The deadline cut the scan short — the unvisited tail waits for
    /// the next pass.
    pub deferred_scan: bool,
}

/// The artifact's durable obligation marker. Unique per obligation,
/// kept on the ledger row and query surface as the obligation's
/// delivery identity. The review vehicle itself does not append it to
/// the PR review body: the GitHub review transport reconciles by the
/// exact recorded body on the bound head and verifies the review
/// author is the bound review actor, so a foreign review is never
/// adopted and a retried vehicle never posts a duplicate.
fn marker_for(publication_id: &str) -> String {
    format!("wl-review-verdict-{publication_id}")
}

/// Deterministic obligation identity over the unique key: the same
/// `(change, head, verdict, findings_count)` recommitted addresses the
/// same row — the idempotency the acceptance criteria require. The
/// count rides the key because it rides the artifact: a 1-finding and a
/// 2-finding verdict are different completion artifacts, never the
/// same obligation.
fn publication_id(
    repository: &RepositoryRef,
    change_request: &str,
    head: &CommitRevision,
    verdict: PublicationVerdict,
    findings_count: u32,
) -> String {
    format!(
        "pub-{}",
        &sha256_hex(
            "pub-v1",
            &canonical_json(&serde_json::json!({
                "repository": repository,
                "change_request": change_request,
                "head": head,
                "verdict": verdict.as_str(),
                "findings_count": findings_count,
            })),
        )[..16]
    )
}

/// The advisory heading shared with the hermes shadow-review format.
pub(crate) const SHADOW_REVIEW_HEADER: &str =
    "🤖 **Shadow review** — machine-generated candidate findings (advisory; not a merge gate).";

/// The documented summary-body section for findings that cannot carry
/// a resolvable inline anchor (#904), matching the hermes shape.
const SHADOW_UNANCHORED_HEADING: &str = "Findings without a resolvable inline anchor:";

/// The documented summary-body section for prior own body-only findings
/// positively verified fixed by the current head's diff (#936).
const SHADOW_BODY_ONLY_OUTDATED_HEADING: &str =
    "Body-only findings superseded by the current diff (verified-fixed via body-only marker):";

/// The hermes-compatible hidden closure marker for a body-only prior
/// finding verified fixed by the current head (#936).
fn body_only_outdated_marker(
    publication: &ReviewPublication,
    target: &VerifiedFixedTarget,
) -> String {
    let field = |value: &str| {
        serde_json::Value::String(truncate_marker_field_to(value, MAX_MARKER_FIELD_BYTES))
    };
    let mut payload = serde_json::Map::new();
    payload.insert("finding_key".into(), field(&target.finding_key));
    payload.insert("outdated".into(), serde_json::Value::Bool(true));
    payload.insert(
        "status".into(),
        serde_json::Value::String("verified_fixed_body_only".into()),
    );
    payload.insert("head_sha".into(), field(&publication.head.object));
    payload.insert(
        "evidence".into(),
        serde_json::Value::String(target.evidence.as_str().to_string()),
    );
    shadow_review_marker(&serde_json::Value::Object(payload))
}

/// Bounds on the findings block the artifact carries (#845): at most
/// 20 findings listed, each rendered field truncated to 200 chars, and
/// the whole block capped at 4000 bytes.
const MAX_LISTED_FINDINGS: usize = 20;
const MAX_FINDING_FIELD_CHARS: usize = 200;
const MAX_FINDINGS_BLOCK_BYTES: usize = 4000;
const MAX_MARKER_FIELD_BYTES: usize = 200;
const FIRST_ENTRY_MARKER_FIELD_CAPS: [usize; 7] = [MAX_MARKER_FIELD_BYTES, 100, 50, 25, 12, 6, 3];

/// Render one finding field as a single plain-text line: control and
/// format characters (newlines, bidi/invisible controls included)
/// collapse to spaces; `&`, `<`, `>` are entity-escaped so field text
/// can emit neither HTML entities nor elements — `<br>` and friends
/// cannot fabricate rendered line breaks and `<!--`/`-->` cannot spoof
/// either the body's advisory `<!-- shadow-review {...} -->` markers or
/// the transport's trailing `<!-- wl-review-verdict-... -->` dedup
/// envelope; and the ASCII punctuation GFM turns into inline constructs
/// (emphasis, code spans, links, images, strikethrough, escape
/// sequences) is backslash-escaped so markup displays literally instead
/// of formatting the line.
///
/// GitHub's autolinks and mentions match on the *rendered* text, which
/// escapes cannot defeat — a zero-width space at each trigger point
/// (`@`+alnum, `#`+digit, `:`+`//`, `www.`/`GH-`+digit case-insensitive)
/// keeps the
/// visible text while breaking the pattern, so field text can neither
/// link to arbitrary URLs/issues nor mention-notify users through the
/// posted comment.
pub(crate) fn sanitize_finding_field(value: &str) -> String {
    let chars: Vec<char> = value.chars().collect();
    let mut cleaned = String::with_capacity(value.len());
    for (i, &ch) in chars.iter().enumerate() {
        if forges_line_shape(ch) {
            cleaned.push(' ');
            continue;
        }
        match ch {
            '&' => cleaned.push_str("&amp;"),
            '<' => cleaned.push_str("&lt;"),
            '>' => cleaned.push_str("&gt;"),
            '\\' | '`' | '*' | '_' | '[' | ']' | '~' => {
                cleaned.push('\\');
                cleaned.push(ch);
            }
            '@' if chars.get(i + 1).is_some_and(|c| c.is_ascii_alphanumeric()) => {
                cleaned.push('@');
                cleaned.push('\u{200B}');
            }
            '#' if chars.get(i + 1).is_some_and(|c| c.is_ascii_digit()) => {
                cleaned.push('#');
                cleaned.push('\u{200B}');
            }
            '-' if cleaned
                .get(cleaned.len().saturating_sub(2)..)
                .is_some_and(|s| s.eq_ignore_ascii_case("gh"))
                && chars.get(i + 1).is_some_and(|c| c.is_ascii_digit()) =>
            {
                cleaned.push('-');
                cleaned.push('\u{200B}');
            }
            ':' if chars.get(i + 1) == Some(&'/') && chars.get(i + 2) == Some(&'/') => {
                cleaned.push(':');
                cleaned.push('\u{200B}');
            }
            '.' if cleaned
                .get(cleaned.len().saturating_sub(3)..)
                .is_some_and(|s| s.eq_ignore_ascii_case("www")) =>
            {
                cleaned.push('\u{200B}');
                cleaned.push('.');
            }
            _ => cleaned.push(ch),
        }
    }
    // Collapsed edge characters would leave stray whitespace on the
    // line — the field contract is a single clean plain-text run.
    cleaned.trim().to_string()
}

/// Truncate one field to the per-field char bound, keeping the
/// ellipsis inside the bound and never splitting a UTF-8 scalar.
pub(crate) fn truncate_finding_field(value: &str) -> String {
    let sanitized = sanitize_finding_field(value.trim());
    if sanitized.chars().count() <= MAX_FINDING_FIELD_CHARS {
        return sanitized;
    }
    let mut out: String = sanitized
        .chars()
        .take(MAX_FINDING_FIELD_CHARS - 1)
        .collect();
    out.push('…');
    out
}

/// Severity/category icon for status-comment severity fields (legacy
/// severity vocabulary such as `high`/`low`).
pub(crate) fn severity_icon(severity: &str) -> &'static str {
    match severity.trim().to_ascii_lowercase().as_str() {
        "critical" | "high" | "blocker" | "error" | "bug" | "security" => "🔴",
        "medium" | "moderate" | "warning" | "warn" | "data" | "concurrency" => "🟡",
        "low" | "minor" | "info" | "nit" | "style" | "docs" => "🔵",
        "other" => "🔍",
        _ => "🔍",
    }
}

/// Category icon matching the shadow-review category marker set
/// defined by the worker repo's review-post module: bug/security → 🔴,
/// data/concurrency → 🟡, style/docs → 🔵, other (and any value outside
/// that closed vocabulary) → 🔍.
fn category_icon(category: &str) -> &'static str {
    match category {
        "bug" | "security" => "🔴",
        "data" | "concurrency" => "🟡",
        "style" | "docs" => "🔵",
        "other" => "🔍",
        _ => "🔍",
    }
}

/// Render one untrusted advisory field with its documented placeholder.
fn advisory_field(value: Option<&str>, placeholder: &str) -> String {
    value
        .map(truncate_finding_field)
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| placeholder.to_string())
}

/// Escape canonical JSON text so it stays inside the hidden HTML
/// comment marker and remains inert on Markdown surfaces: `<`, `>`,
/// `@`, and `-` are unicode-escaped. Escaping every `-` removes any
/// literal `--` sequence, which CommonMark rejects inside an HTML
/// comment and could otherwise make the supposedly hidden marker
/// render visibly.
pub(crate) fn escape_marker_json_text(json: &str) -> String {
    json.replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('@', "\\u0040")
        .replace('-', "\\u002d")
}

/// Byte length of one marker field after canonical JSON string
/// escaping and the marker's unicode escapes — the bytes actually
/// emitted inside the marker line, not the pre-escape value length.
/// Uses the same `canonical_json` serializer path as marker emission.
fn marker_escaped_field_len(value: &str) -> usize {
    let json = String::from_utf8(canonical_json(&serde_json::Value::String(
        value.to_string(),
    )))
    .expect("canonical json is UTF-8");
    let content = &json[1..json.len() - 1];
    escape_marker_json_text(content).len()
}

/// Bound a marker field so its emitted escaped JSON stays within
/// `max_bytes` even when a rendered field is 200 multibyte chars or
/// expands under JSON/unicode escaping (`@`, quotes, backslashes,
/// hyphens). Measuring the emitted encoding keeps the per-field bound
/// and lets the first finding entry shrink its marker fields if needed
/// to stay under the 4000-byte findings-block cap.
pub(crate) fn truncate_marker_field_to(value: &str, max_bytes: usize) -> String {
    if marker_escaped_field_len(value) <= max_bytes {
        return value.to_string();
    }
    let ellipsis = marker_escaped_field_len("…");
    if max_bytes <= ellipsis {
        return "…".to_string();
    }
    let budget = max_bytes - ellipsis;
    let mut out = String::new();
    let mut used = 0;
    for ch in value.chars() {
        let mut encoded = [0u8; 4];
        let ch_len = marker_escaped_field_len(ch.encode_utf8(&mut encoded));
        if used + ch_len > budget {
            break;
        }
        out.push(ch);
        used += ch_len;
    }
    out.push('…');
    out
}

/// Serialize one shadow-review JSON marker deterministically. `<`, `>`,
/// `@`, and `-` are unicode-escaped so a marker payload can never forge
/// comment markup, a mention, or a CommonMark-invalid `--` sequence on
/// any surface that renders it.
fn shadow_review_marker(payload: &serde_json::Value) -> String {
    let json = String::from_utf8(canonical_json(payload)).expect("canonical json is UTF-8");
    let escaped = escape_marker_json_text(&json);
    format!("<!-- shadow-review {escaped} -->")
}

/// Parse every `<!-- shadow-review {...} -->` marker carried in `body`.
/// Only syntactically valid JSON object markers are returned; malformed
/// or forged fragments are ignored. Used to read prior own publication
/// markers (local durable rows) and to verify remote comment markers on
/// proven own-authored threads.
pub fn shadow_marker_payloads(body: &str) -> Vec<serde_json::Value> {
    // Only a complete standalone marker line is a marker: visible
    // untrusted finding text (already HTML-escaped) can never forge one
    // by embedding a marker-shaped substring inside a prose line.
    body.lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            let json = trimmed
                .strip_prefix("<!-- shadow-review ")?
                .strip_suffix(" -->")?;
            let value = serde_json::from_str::<serde_json::Value>(json).ok()?;
            value.is_object().then_some(value)
        })
        .collect()
}

/// Stable finding identity over an occurrence's source key under the
/// documented `wl-shadow-finding-v1` domain.
pub fn finding_key_for_source_key(source_key: &str) -> String {
    sha256_hex("wl-shadow-finding-v1", source_key.as_bytes())
}

/// Whether `body` carries an active (not outdated/withheld/suppressed)
/// own finding marker matching `finding_key`, `head_sha`, and optional
/// `path`/`line` anchor. Adapter thread discovery uses this alongside a
/// proven own-author check; marker text alone is forgeable.
pub fn body_carries_own_finding_marker(
    body: &str,
    finding_key: &str,
    head_sha: &str,
    path: Option<&str>,
    line: Option<u64>,
) -> bool {
    shadow_marker_payloads(body).into_iter().any(|marker| {
        marker.get("finding_key").and_then(|v| v.as_str()) == Some(finding_key)
            && marker.get("head_sha").and_then(|v| v.as_str()) == Some(head_sha)
            && marker.get("outdated").and_then(|v| v.as_bool()) != Some(true)
            && marker.get("withheld").and_then(|v| v.as_bool()) != Some(true)
            && marker.get("suppressed").and_then(|v| v.as_bool()) != Some(true)
            && path.is_none_or(|p| marker.get("path").and_then(|v| v.as_str()) == Some(p))
            && line.is_none_or(|l| marker.get("line").and_then(|v| v.as_u64()) == Some(l))
    })
}

/// The comment-level marker for a verdict (#901, hermes verdict marker
/// payload): `verdict_sha256` and `snapshot_sha256`, plus the degraded
/// body identity (`head_sha`, `verdict_result`) when the published body
/// is degraded (`inconclusive`). Taisan records no review-failure
/// `failure_kind`/`failure_limit` on the obligation, so those optional
/// hermes fields are omitted rather than fabricated. The marker carries
/// no `finding_key`, so shadow-verdict finding inventories skip it.
fn verdict_marker(publication: &ReviewPublication) -> String {
    let mut payload = serde_json::Map::new();
    let field = |value: &str| {
        serde_json::Value::String(truncate_marker_field_to(value, MAX_MARKER_FIELD_BYTES))
    };
    payload.insert("verdict_sha256".into(), field(&publication.verdict_sha256));
    payload.insert(
        "snapshot_sha256".into(),
        field(&publication.snapshot_sha256),
    );
    if publication.verdict == PublicationVerdict::Inconclusive {
        payload.insert("head_sha".into(), field(&publication.head.object));
        payload.insert(
            "verdict_result".into(),
            serde_json::Value::String(publication.verdict.as_str().to_string()),
        );
    }
    shadow_review_marker(&serde_json::Value::Object(payload))
}

/// Whether an anchor path is a plain repository path safe to emit
/// verbatim in the machine-readable marker: ASCII path characters only
/// (`/`, `.`, `-`, `+`, `,`, and `_` only between alphanumerics so an
/// underscore cannot open/close Markdown emphasis), with no markup,
/// mention, or autolink triggers (`<`/`>`, `@`, `#`, `:`, `www.`,
/// `gh-<digit>`, Markdown punctuation). A position whose path fails this
/// grammar is unanchored rather than sanitized — sanitizing would
/// corrupt the path so it no longer resolves to the reviewed file.
fn is_safe_anchor_path(path: &str) -> bool {
    if path.is_empty() || path.starts_with('/') {
        return false;
    }
    if path
        .split('/')
        .any(|component| component.is_empty() || component == "." || component == "..")
    {
        return false;
    }
    let lower = path.to_ascii_lowercase();
    if lower.contains("www.")
        || lower.match_indices("gh-").any(|(i, _)| {
            lower[i + 3..]
                .chars()
                .next()
                .is_some_and(|c| c.is_ascii_digit())
        })
    {
        return false;
    }
    let chars: Vec<char> = path.chars().collect();
    for (i, &c) in chars.iter().enumerate() {
        if c.is_ascii_alphanumeric() || matches!(c, '/' | '.' | '-' | '+' | ',') {
            continue;
        }
        if c == '_'
            && i > 0
            && i + 1 < chars.len()
            && chars[i - 1].is_ascii_alphanumeric()
            && chars[i + 1].is_ascii_alphanumeric()
        {
            continue;
        }
        return false;
    }
    true
}

/// Parse one occurrence position as a resolvable `path:line` anchor
/// (the cloud-review shim convention). Anchored means: a non-empty
/// safe repository path ([`is_safe_anchor_path`]), a final colon, and a
/// positive decimal line number. Anything else is unanchored and emits
/// neither `path` nor `line` in the finding marker.
fn anchor_from_position(position: Option<&str>) -> Option<(String, u64)> {
    let raw = position?;
    let (path, line_str) = raw.rsplit_once(':')?;
    if !is_safe_anchor_path(path)
        || line_str.is_empty()
        || !line_str.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let line: u64 = line_str.parse().ok()?;
    if line == 0 {
        return None;
    }
    Some((path.to_string(), line))
}

/// The worker repo's review-post display-content digest over the
/// rendered displayed claim and evidence: a plain SHA-256 of canonical
/// JSON `{"claim": ..., "evidence": [...]}`. The digest input is the
/// visible entry's claim/evidence, never the marker's independently
/// bounded `claim` field (which may truncate to 200 emitted bytes or
/// shrink further for the first entry), mirroring the worker repo's
/// finding-marker payload, where the display-content digest covers the
/// displayed values while the marker payload's own claim is
/// independently bounded.
fn shadow_content_sha256(claim: &str, evidence: &str) -> String {
    use sha2::{Digest, Sha256};
    let material = canonical_json(&serde_json::json!({
        "claim": claim,
        "evidence": [evidence],
    }));
    let mut hasher = Sha256::new();
    hasher.update(&material);
    hasher
        .finalize()
        .iter()
        .fold(String::with_capacity(64), |mut s, b| {
            use std::fmt::Write;
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// One finding entry in the shadow-review body shape: the hermes
/// category marker, bold category + claim, evidence line, and the
/// per-finding `<!-- shadow-review {...} -->` marker carrying the
/// hermes finding payload (`finding_key`, `category`, `head_sha`,
/// `path`/`line` when anchored, `claim`, `content_sha256`). The
/// returned string carries no leading blank line so it can be placed
/// either in an inline review comment (with the advisory header) or in
/// the summary's unanchored-findings section.
fn render_finding_entry(
    publication: &ReviewPublication,
    finding: &FindingOccurrence,
    max_marker_bytes: usize,
) -> String {
    let category = advisory_field(finding.severity.as_deref(), "unspecified");
    let position = advisory_field(finding.position.as_deref(), "(no position)");
    let summary = advisory_field(finding.summary.as_deref(), "(no summary)");
    let icon = category_icon(&category);
    let field =
        |value: &str| serde_json::Value::String(truncate_marker_field_to(value, max_marker_bytes));
    let mut payload = serde_json::Map::new();
    payload.insert(
        "finding_key".into(),
        serde_json::Value::String(finding_key_for_source_key(&finding.source_key)),
    );
    payload.insert("category".into(), field(&category));
    payload.insert("head_sha".into(), field(&publication.head.object));
    if let Some((path, line)) = anchor_from_position(finding.position.as_deref())
        && marker_escaped_field_len(&path) <= max_marker_bytes
    {
        // The safe anchor path is emitted verbatim (JSON-escaped, not
        // Markdown-sanitized) so it resolves to the reviewed file; an
        // over-bound path drops path and line together rather than
        // emitting a fabricated truncated anchor.
        payload.insert("path".into(), serde_json::Value::String(path));
        payload.insert("line".into(), serde_json::Value::Number(line.into()));
    }
    payload.insert("claim".into(), field(&summary));
    payload.insert(
        "content_sha256".into(),
        serde_json::Value::String(shadow_content_sha256(&summary, &position)),
    );
    let marker = shadow_review_marker(&serde_json::Value::Object(payload));
    format!("{icon} **{category}** — {summary}\n\nevidence: {position}\n\n{marker}")
}

fn omission_note(omitted: usize) -> String {
    format!("\n… and {omitted} more finding(s) (see taisan store)")
}

/// The safe inline-anchor target for a finding: a resolvable `path:line`
/// whose path fits the marker-field bound. An over-long path cannot be
/// emitted as a marker anchor and is therefore folded into the summary
/// body as unanchored rather than truncated into a fabricated anchor.
fn inline_anchor_for(finding: &FindingOccurrence) -> Option<(String, u64)> {
    let (path, line) = anchor_from_position(finding.position.as_deref())?;
    (marker_escaped_field_len(&path) <= MAX_MARKER_FIELD_BYTES).then_some((path, line))
}

/// The split rendering of a `findings` verdict's occurrences (#904):
/// anchored findings become inline PR review comments; unanchored (or
/// over-budget) findings fold into a bounded summary-body section.
struct RenderedFindings {
    inline_comments: Vec<InlineReviewComment>,
    summary_block: Option<String>,
}

impl RenderedFindings {
    fn default_empty() -> Self {
        Self {
            inline_comments: Vec::new(),
            summary_block: None,
        }
    }
}

/// Render findings into inline review comments and the summary's
/// unanchored section under one shared count/char/byte bound (#845):
/// at most 20 findings are rendered, each visible field is bounded to
/// 200 chars, each marker field to 200 emitted bytes, and the combined
/// rendered findings payload (inline comment bodies plus the summary
/// section) is capped at 4000 bytes with an explicit omitted-count note.
/// A non-empty findings list always renders its first finding.
fn render_findings(
    publication: &ReviewPublication,
    findings: &[FindingOccurrence],
) -> RenderedFindings {
    if findings.is_empty() {
        return RenderedFindings::default_empty();
    }
    let total = findings.len();
    let heading_prefix_len = format!("\n\n{SHADOW_UNANCHORED_HEADING}").len();
    let mut rendered_bytes = 0usize;
    let mut rendered_count = 0usize;
    let mut inline_comments: Vec<InlineReviewComment> = Vec::new();
    let mut unanchored: Vec<String> = Vec::new();
    for finding in findings.iter().take(MAX_LISTED_FINDINGS) {
        let remaining_if_listed = total - (rendered_count + 1);
        // Reserve the worst-case omitted note (including the extra
        // leading newline used when it stands alone without an
        // unanchored section) so the cap holds for the final payload.
        let note_reserve = if remaining_if_listed > 0 {
            omission_note(remaining_if_listed).len() + 1
        } else {
            0
        };
        let anchor = inline_anchor_for(finding);
        let first_unanchored = unanchored.is_empty();
        let candidate = |cap: usize| -> (String, usize) {
            let entry = render_finding_entry(publication, finding, cap);
            if anchor.is_some() {
                let body = format!("{SHADOW_REVIEW_HEADER}\n\n{entry}");
                let cost = body.len();
                (body, cost)
            } else {
                let cost = entry.len()
                    + 2
                    + if first_unanchored {
                        heading_prefix_len
                    } else {
                        0
                    };
                (entry, cost)
            }
        };
        let rendered = if rendered_count == 0 {
            // A non-empty findings list must never collapse to only an
            // omission note: shrink the first entry's marker fields
            // deterministically until it fits, even if untrusted fields
            // or overlong identity values expand under escaping.
            FIRST_ENTRY_MARKER_FIELD_CAPS
                .iter()
                .find_map(|&cap| {
                    let (rendered, cost) = candidate(cap);
                    (rendered_bytes + cost + note_reserve <= MAX_FINDINGS_BLOCK_BYTES)
                        .then_some((rendered, cost))
                })
                .unwrap_or_else(|| {
                    let cap = *FIRST_ENTRY_MARKER_FIELD_CAPS
                        .last()
                        .expect("caps non-empty");
                    candidate(cap)
                })
        } else {
            let (rendered, cost) = candidate(MAX_MARKER_FIELD_BYTES);
            if rendered_bytes + cost + note_reserve > MAX_FINDINGS_BLOCK_BYTES {
                break;
            }
            (rendered, cost)
        };
        let (rendered, cost) = rendered;
        if rendered_bytes + cost + note_reserve > MAX_FINDINGS_BLOCK_BYTES && rendered_count > 0 {
            break;
        }
        if let Some((path, line)) = anchor {
            inline_comments.push(InlineReviewComment {
                path,
                line,
                body: rendered,
            });
        } else {
            unanchored.push(rendered);
        }
        rendered_bytes += cost;
        rendered_count += 1;
    }
    debug_assert!(
        total == 0 || rendered_count > 0,
        "first finding entry must fit"
    );
    let omitted = total - rendered_count;
    let mut summary_block = String::new();
    if !unanchored.is_empty() {
        summary_block.push_str(&format!("\n\n{SHADOW_UNANCHORED_HEADING}"));
        for entry in &unanchored {
            summary_block.push_str("\n\n");
            summary_block.push_str(entry);
        }
    }
    if omitted > 0 {
        let note = omission_note(omitted);
        if summary_block.is_empty() {
            summary_block.push_str("\n\n");
            summary_block.push_str(note.trim_start_matches('\n'));
        } else {
            summary_block.push_str(&note);
        }
    }
    debug_assert!(
        summary_block.len() + inline_comments.iter().map(|c| c.body.len()).sum::<usize>()
            <= MAX_FINDINGS_BLOCK_BYTES,
        "combined rendered findings must stay within the byte bound"
    );
    RenderedFindings {
        inline_comments,
        summary_block: (!summary_block.is_empty()).then_some(summary_block),
    }
}

/// Bound for the category-counts segment of the summary verdict line:
/// untrusted severity values are already sanitized/bounded per bucket,
/// and this keeps a verdict with many distinct categories bounded too.
const MAX_COUNTS_SEGMENT_BYTES: usize = 1000;

/// Bound for the displayed snapshot id inside its Markdown code span.
/// It covers the hermes live form for the longest valid GitHub
/// repository id (owner 39 + `/` + repo 100) plus the `live-`/`-pr-`
/// affixes and a PR number, while still bounding a legacy stored or
/// fallback opaque snapshot id (#927).
const MAX_SNAPSHOT_ID_CHARS: usize = 200;

/// Sanitize one identifier rendered inside a Markdown code span: keep
/// the safe identifier alphabet, replace anything else, and bound the
/// displayed length so an untrusted head/id can neither break the code
/// span nor grow the line without bound.
fn code_span_token(value: &str, max_chars: usize) -> String {
    let mut out: String = value
        .chars()
        .take(max_chars)
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
                ch
            } else {
                '?'
            }
        })
        .collect();
    if out.is_empty() {
        out.push_str("unknown");
    }
    out
}

/// Display identity of the reviewed change in the hermes live-snapshot
/// form `live-<owner>-<repo>-pr-<n>`: every repository-id character
/// outside `[A-Za-z0-9.-]` becomes `-` (the hermes `snapshotIdForLive`
/// rule), and the change request's display number forms the final
/// segment. A change request with no recorded display number falls
/// back to its sanitized opaque id so the visible identity stays
/// deterministic and non-empty.
fn review_snapshot_live_id(target: &DiffTarget) -> String {
    let sanitize = |value: &str| -> String {
        value
            .chars()
            .map(|ch| {
                if ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-') {
                    ch
                } else {
                    '-'
                }
            })
            .collect()
    };
    let repository = sanitize(target.change.repository.repository.as_str());
    let change = match target.change.display_number {
        Some(number) => number.to_string(),
        None => sanitize(target.change.change_request.as_str()),
    };
    format!("live-{repository}-pr-{change}")
}

/// The presentation display number durably recorded for a change, if
/// any. `DiffTarget` producers may omit it (the adopted
/// `change_bindings` row stores no display number), while the change's
/// recorded observations (an arm's head claim, an applied
/// opened-change receipt's `ChangeOpened` effect) do; the publication
/// identity resolves the number from that evidence without changing
/// any target serialization or digest (#927).
fn recorded_display_number(
    tx: &dyn ReadView,
    change: &ChangeRequestRef,
) -> Result<Option<u64>, StoreError> {
    Ok(tx
        .observations_for_change(change)?
        .iter()
        .rev()
        .flat_map(|observation| observation.fact.changes())
        .filter(|recorded| {
            recorded.repository == change.repository
                && recorded.change_request == change.change_request
        })
        .find_map(|recorded| recorded.display_number))
}

/// Digest of the reviewed diff-target snapshot and its hermes live
/// display identity (#927). The digest covers the change identity
/// (`repository`, `change_request` — presentation-only
/// `display_number` is excluded), the head, the base, and the
/// target-branch revision, so head/base/target motion is a different
/// snapshot while the same diff identity keeps one digest (#927); the
/// visible id names the live PR snapshot slot, matching the hermes
/// shadow-review summary.
fn review_snapshot(target: &DiffTarget) -> (String, String) {
    let material = canonical_json(&serde_json::json!({
        "change": {
            "repository": target.change.repository,
            "change_request": target.change.change_request,
        },
        "head": target.head,
        "base": target.base,
        "target_revision": target.target_revision,
    }));
    let sha256 = sha256_hex("review-snapshot-v1", material.as_slice());
    (review_snapshot_live_id(target), sha256)
}

/// Deterministic content digest of one terminal verdict: its snapshot
/// binding, verdict class, finding count, and the ordered occurrence
/// content the artifact renders. Round/run instance ids stay out so the
/// same verdict content has the same digest.
fn review_verdict_sha256(
    snapshot_sha256: &str,
    verdict: PublicationVerdict,
    findings_count: u32,
    findings: &[FindingOccurrence],
) -> String {
    let findings_material: Vec<serde_json::Value> = findings
        .iter()
        .map(|finding| {
            serde_json::json!({
                "source_key": finding.source_key,
                "content_digest": finding.content_digest,
                "severity": finding.severity,
                "position": finding.position,
                "thread_id": finding.thread_id,
                "summary": finding.summary,
                "disposition": finding.disposition,
            })
        })
        .collect();
    let material = canonical_json(&serde_json::json!({
        "snapshot_sha256": snapshot_sha256,
        "verdict": verdict.as_str(),
        "findings_count": findings_count,
        "findings": findings_material,
    }));
    sha256_hex("review-verdict-v1", material.as_slice())
}

/// Count every finding occurrence by its rendered category (severity),
/// keeping the deterministic display-named order. When the verdict's
/// count exceeds the supplied occurrence list (a synthetic or
/// occurrence-less findings verdict), the remainder is counted under
/// the documented `unspecified` placeholder so the buckets always sum
/// to `findings_count`.
fn category_counts_for(findings: &[FindingOccurrence], findings_count: u32) -> Vec<CategoryCount> {
    let mut counts: std::collections::BTreeMap<String, u32> = std::collections::BTreeMap::new();
    let mut counted = 0u32;
    for finding in findings {
        let category = advisory_field(finding.severity.as_deref(), "unspecified");
        *counts.entry(category).or_insert(0) += 1;
        counted += 1;
    }
    if findings_count > counted {
        *counts.entry("unspecified".to_string()).or_insert(0) += findings_count - counted;
    }
    counts
        .into_iter()
        .map(|(category, count)| CategoryCount { category, count })
        .collect()
}

/// The producer-withheld count only — the pre-lifecycle recap shape
/// kept for hand-constructed publication tests and legacy rows.
fn reconciled_counts_for(findings: &[FindingOccurrence]) -> ReconciledCounts {
    ReconciledCounts {
        inconclusive_withheld: findings
            .iter()
            .filter(|finding| finding.disposition == Some(FindingDecidability::Inconclusive))
            .count() as u32,
        ..ReconciledCounts::default()
    }
}

/// One parsed hunk from a unified-diff file patch (the hermes shape).
#[derive(Debug, Clone)]
struct Hunk {
    old_start: u64,
    old_count: u64,
    new_start: u64,
    new_count: u64,
    body: Vec<String>,
}

/// Parse `@@ -a[,b] +c[,d] @@` hunk headers and their body lines out of
/// one file patch. Bounded to the adapter-supplied patch size; malformed
/// headers are ignored rather than guessed.
fn parse_hunks(patch: &str) -> Vec<Hunk> {
    const MAX_PATCH_BYTES: usize = 256 * 1024;
    if patch.len() > MAX_PATCH_BYTES {
        return Vec::new();
    }
    let parse_range = |text: &str| -> Option<(u64, u64)> {
        let (start, count) = match text.split_once(',') {
            Some((s, c)) => (s, c),
            None => (text, "1"),
        };
        Some((start.parse().ok()?, count.parse().ok()?))
    };
    let mut hunks = Vec::new();
    let mut current: Option<Hunk> = None;
    for line in patch.split('\n') {
        if let Some(rest) = line.strip_prefix("@@ -") {
            let mut parts = rest.split_whitespace();
            let old = parts.next().and_then(parse_range);
            let new = parts
                .next()
                .and_then(|p| p.strip_prefix('+'))
                .and_then(parse_range);
            if let (Some((old_start, old_count)), Some((new_start, new_count))) = (old, new) {
                if let Some(hunk) = current.take() {
                    hunks.push(hunk);
                }
                current = Some(Hunk {
                    old_start,
                    old_count,
                    new_start,
                    new_count,
                    body: Vec::new(),
                });
                continue;
            }
        }
        if let Some(hunk) = current.as_mut() {
            hunk.body.push(line.to_string());
        }
    }
    if let Some(hunk) = current {
        hunks.push(hunk);
    }
    hunks
}

/// Map an old-head line number through a head-to-head diff: `None` when
/// the anchored line was deleted or rewritten inside a hunk, the
/// shifted line when it lies unchanged outside every hunk (hermes
/// `mapLineThroughHunks`).
fn map_line_through_hunks(hunks: &[Hunk], old_line: u64) -> Option<u64> {
    let mut delta: i64 = 0;
    for h in hunks {
        if old_line < h.old_start {
            return Some((old_line as i64 + delta).max(0) as u64);
        }
        if old_line >= h.old_start + h.old_count {
            delta += h.new_count as i64 - h.old_count as i64;
            continue;
        }
        let mut old = h.old_start;
        let mut new = h.new_start;
        for line in &h.body {
            if line.is_empty() {
                continue;
            }
            let kind = line.chars().next().unwrap_or(' ');
            match kind {
                '+' => {
                    new += 1;
                    continue;
                }
                '-' => {
                    old += 1;
                    continue;
                }
                '\\' => continue,
                _ => {}
            }
            if old == old_line {
                return Some(new);
            }
            old += 1;
            new += 1;
        }
        return None;
    }
    Some((old_line as i64 + delta).max(0) as u64)
}

/// True when `old_line` survives inside an edited hunk as context (the
/// additive-fix `region_change` evidence, hermes
/// `lineSurvivesInsideHunk`).
fn line_survives_inside_hunk(hunks: &[Hunk], old_line: u64) -> bool {
    for h in hunks {
        if old_line < h.old_start || old_line >= h.old_start + h.old_count {
            continue;
        }
        let mut old = h.old_start;
        for raw in &h.body {
            if raw.is_empty() {
                continue;
            }
            let kind = raw.chars().next().unwrap_or(' ');
            if kind == '+' || kind == '\\' {
                continue;
            }
            if old == old_line {
                return kind != '-';
            }
            old += 1;
        }
        return false;
    }
    false
}

/// Positive fix evidence for an anchored prior finding against the
/// bounded prior→current head diff files. Missing files, unchanged
/// files, or an anchor outside every hunk are never fix evidence.
fn fix_evidence_from_files(
    path: Option<&str>,
    line: Option<u64>,
    files: &[ReviewDiffFile],
) -> Option<FixEvidence> {
    let (path, line) = (path?, line?);
    let file = files.iter().find(|file| file.path == path)?;
    let hunks = parse_hunks(&file.patch);
    if hunks.is_empty() {
        return None;
    }
    if map_line_through_hunks(&hunks, line).is_none() {
        return Some(FixEvidence::CodeChange);
    }
    if line_survives_inside_hunk(&hunks, line) {
        return Some(FixEvidence::RegionChange);
    }
    None
}

/// The hermes evidence wording for a verified-fixed reply.
fn evidence_change_text(evidence: FixEvidence) -> &'static str {
    match evidence {
        FixEvidence::RegionChange => "the code around the flagged line changed between heads",
        FixEvidence::CodeChange => "the flagged code changed between heads",
    }
}

/// The deterministic duplicate-prevention tracking marker carried in
/// the reply envelope of one verified-fixed lifecycle action.
fn verified_fixed_reply_marker(
    publication_id: &str,
    target: &VerifiedFixedTargetCandidate,
) -> String {
    let digest = sha256_hex(
        "review-verified-fixed-marker-v1",
        &canonical_json(&serde_json::json!({
            "publication_id": publication_id,
            "prior_publication_id": target.prior_publication_id,
            "finding_key": target.finding_key,
            "prior_head": target.prior_head,
            "head": target.head,
        })),
    );
    format!("wl-review-verified-fixed-{}", &digest[..32])
}

/// Internal candidate shape before its reply bodies/marker are filled.
struct VerifiedFixedTargetCandidate {
    finding_key: String,
    prior_publication_id: String,
    prior_head: String,
    head: String,
    path: Option<String>,
    line: Option<u64>,
    inline: bool,
    evidence: FixEvidence,
}

/// The hermes-compatible resolved/unresolved reply bodies for one
/// verified-fixed closure (`verifiedFixedBody` /
/// `verifiedFixedUnresolvedBody`). All variable fields are escaped and
/// bounded like the summary artifact; the marker records the exact
/// head and evidence class so an audit can tell a region-change closure
/// from a deleted anchor and a confirmed resolution from a degraded one.
pub fn verified_fixed_reply_bodies(
    finding_key: &str,
    current_head: &str,
    evidence: FixEvidence,
) -> (String, String) {
    let field = |value: &str| {
        serde_json::Value::String(truncate_marker_field_to(value, MAX_MARKER_FIELD_BYTES))
    };
    let resolved_marker = {
        let mut payload = serde_json::Map::new();
        payload.insert("finding_key".into(), field(finding_key));
        payload.insert("outdated".into(), serde_json::Value::Bool(true));
        payload.insert(
            "status".into(),
            serde_json::Value::String("verified_fixed".into()),
        );
        payload.insert("head_sha".into(), field(current_head));
        payload.insert(
            "evidence".into(),
            serde_json::Value::String(evidence.as_str().to_string()),
        );
        shadow_review_marker(&serde_json::Value::Object(payload))
    };
    let unresolved_marker = {
        let mut payload = serde_json::Map::new();
        payload.insert("finding_key".into(), field(finding_key));
        payload.insert("outdated".into(), serde_json::Value::Bool(true));
        payload.insert(
            "status".into(),
            serde_json::Value::String("verified_fixed".into()),
        );
        payload.insert("head_sha".into(), field(current_head));
        payload.insert("thread_resolved".into(), serde_json::Value::Bool(false));
        payload.insert(
            "evidence".into(),
            serde_json::Value::String(evidence.as_str().to_string()),
        );
        shadow_review_marker(&serde_json::Value::Object(payload))
    };
    let short_head = code_span_token(current_head, 12);
    let change = evidence_change_text(evidence);
    let resolved = format!(
        "{SHADOW_REVIEW_HEADER}\n\nVerified fixed on `{short_head}` — {change} and this issue is \
         no longer reported. Resolving this thread. If the issue persists, reply here to reopen.\
         \n\n{resolved_marker}"
    );
    let unresolved = format!(
        "{SHADOW_REVIEW_HEADER}\n\nVerified fixed on `{short_head}` — {change} and this issue is \
         no longer reported. Automatic thread resolution could not be confirmed; the thread is \
         left open so a maintainer can review and resolve it manually. If the issue persists, \
         reply here to reopen.\n\n{unresolved_marker}"
    );
    (resolved, unresolved)
}

/// One prior own finding reconstructed from the delivered publication
/// ledger's hidden markers.
struct PriorOpenFinding {
    finding_key: String,
    path: Option<String>,
    line: Option<u64>,
    head_sha: Option<String>,
    inline: bool,
    publication_id: String,
}

/// Extract the open/closed lifecycle state of every prior own finding
/// marker from the change's delivered publication rows, oldest first.
/// Returns `(open findings, historical/closed keys)`.
fn prior_finding_state(
    tx: &dyn ReadView,
    target: &DiffTarget,
) -> Result<(Vec<PriorOpenFinding>, std::collections::BTreeSet<String>), StoreError> {
    let mut open: std::collections::BTreeMap<String, PriorOpenFinding> =
        std::collections::BTreeMap::new();
    let mut closed: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for publication in tx.publications_for_change(
        &target.change.repository,
        target.change.change_request.as_str(),
    )? {
        if publication.state != PublicationState::Delivered || publication.head == target.head {
            continue;
        }
        // A degraded body-only delivery stored `inline_comments`
        // locally while the remote review carries them folded into its
        // body (no inline threads exist): treat those prior findings as
        // body-only so closure emits an `outdated: true` marker instead
        // of minting an inline thread action that cannot find a thread.
        let delivered_degraded = match &publication.action_id {
            Some(action_id) => tx.action_intents()?.iter().any(|intent| {
                &intent.action_id == action_id
                    && intent.effects.iter().any(|effect| {
                        matches!(
                            effect,
                            crate::observation::NormalizedEffectFact::ReviewPublished {
                                comments_degraded: true,
                                ..
                            }
                        )
                    })
            }),
            None => false,
        };
        let mut marker_bodies: Vec<(String, bool)> = publication
            .inline_comments
            .iter()
            .map(|comment| (comment.body.clone(), !delivered_degraded))
            .collect();
        marker_bodies.push((publication.body.clone(), false));
        // A delivered publication's lifecycle closures are durable
        // events too: an inline closure is posted as a thread reply
        // (not embedded in the new summary body), so the ledger's
        // verified-fixed targets are the only local record that the
        // finding's latest event is a closure.
        for target in &publication.lifecycle.verified_fixed {
            open.remove(&target.finding_key);
            closed.insert(target.finding_key.clone());
        }
        for (body, inline) in marker_bodies {
            for marker in shadow_marker_payloads(&body) {
                let Some(key) = marker.get("finding_key").and_then(|v| v.as_str()) else {
                    continue;
                };
                if marker.get("withheld").and_then(|v| v.as_bool()) == Some(true)
                    || marker.get("suppressed").and_then(|v| v.as_bool()) == Some(true)
                {
                    continue;
                }
                if marker.get("outdated").and_then(|v| v.as_bool()) == Some(true) {
                    open.remove(key);
                    closed.insert(key.to_string());
                    continue;
                }
                closed.remove(key);
                open.insert(
                    key.to_string(),
                    PriorOpenFinding {
                        finding_key: key.to_string(),
                        path: marker
                            .get("path")
                            .and_then(|v| v.as_str())
                            .map(str::to_string),
                        line: marker.get("line").and_then(|v| v.as_u64()),
                        head_sha: marker
                            .get("head_sha")
                            .and_then(|v| v.as_str())
                            .map(str::to_string)
                            .or_else(|| Some(publication.head.object.clone())),
                        inline,
                        publication_id: publication.publication_id.clone(),
                    },
                );
            }
        }
    }
    Ok((open.into_values().collect(), closed))
}

/// The bounded prior→current head diff files recorded by the adapter
/// for this exact head pair, if any. Absence is never positive
/// evidence — the prior finding stays kept-open.
fn recorded_review_diff_files(
    tx: &dyn ReadView,
    target: &DiffTarget,
    prior_head: &str,
) -> Result<Option<Vec<ReviewDiffFile>>, StoreError> {
    Ok(tx
        .observations_for_change(&target.change)?
        .into_iter()
        .rev()
        .find_map(|observation| match &observation.fact {
            ObservationFact::ReviewDiff {
                change,
                from_head,
                to_head,
                files,
            } if change == &target.change
                && from_head.object.as_str() == prior_head
                && to_head == &target.head =>
            {
                Some(files.clone())
            }
            _ => None,
        }))
}

/// Compute the hermes-compatible reconciliation recap and the durable
/// verified-fixed lifecycle plan for a complete verdict (#936):
///
/// - current findings matching an open prior own finding carry
///   `still_open`;
/// - a prior own finding omitted by a complete later verdict is
///   `verified_fixed` only on positive prior→current diff evidence
///   (anchored line deleted/rewritten = `code_change`, or surviving as
///   context in an edited hunk = `region_change`); omission alone stays
///   `kept_open`;
/// - a current finding matching a prior closed finding counts
///   `regressed`;
/// - `already_reported` stays 0 (taisan runs no external-comment
///   suppression), and `inconclusive_withheld` stays the producer's
///   recorded inconclusive count.
fn reconcile_findings_for(
    tx: &dyn ReadView,
    publication_id: &str,
    target: &DiffTarget,
    verdict: PublicationVerdict,
    findings: &[FindingOccurrence],
) -> Result<(ReconciledCounts, FindingLifecycle), StoreError> {
    let mut counts = reconciled_counts_for(findings);
    if verdict == PublicationVerdict::Inconclusive {
        return Ok((counts, FindingLifecycle::default()));
    }
    let current_keys: std::collections::BTreeSet<String> = findings
        .iter()
        .map(|finding| finding_key_for_source_key(&finding.source_key))
        .collect();
    let (open, closed) = prior_finding_state(tx, target)?;
    let open_keys: std::collections::BTreeSet<String> =
        open.iter().map(|prior| prior.finding_key.clone()).collect();
    let mut lifecycle = FindingLifecycle::default();
    for prior in open {
        if current_keys.contains(&prior.finding_key) {
            counts.still_open += 1;
            continue;
        }
        let evidence = if prior.head_sha.as_deref() == Some(target.head.object.as_str()) {
            None
        } else {
            let prior_head = prior.head_sha.as_deref().unwrap_or("");
            recorded_review_diff_files(tx, target, prior_head)?
                .as_deref()
                .and_then(|files| fix_evidence_from_files(prior.path.as_deref(), prior.line, files))
        };
        let Some(evidence) = evidence else {
            counts.kept_open += 1;
            continue;
        };
        counts.verified_fixed += 1;
        let candidate = VerifiedFixedTargetCandidate {
            finding_key: prior.finding_key.clone(),
            prior_publication_id: prior.publication_id.clone(),
            prior_head: prior.head_sha.clone().unwrap_or_default(),
            head: target.head.object.clone(),
            path: prior.path.clone(),
            line: prior.line,
            inline: prior.inline,
            evidence,
        };
        let reply_marker = verified_fixed_reply_marker(publication_id, &candidate);
        let (resolved_body, unresolved_body) = verified_fixed_reply_bodies(
            &candidate.finding_key,
            &candidate.head,
            candidate.evidence,
        );
        lifecycle.verified_fixed.push(VerifiedFixedTarget {
            finding_key: candidate.finding_key,
            prior_publication_id: candidate.prior_publication_id,
            prior_head: candidate.prior_head,
            path: candidate.path,
            line: candidate.line,
            inline: candidate.inline,
            evidence: candidate.evidence,
            reply_marker,
            resolved_body,
            unresolved_body,
        });
    }
    for key in &current_keys {
        // A re-detected finding whose latest prior marker is a
        // verified-fixed closure is a regression, not a new one; an
        // open marker superseded the closure, so it stays still-open.
        if closed.contains(key) && !open_keys.contains(key) {
            counts.regressed += 1;
        }
    }
    Ok((counts, lifecycle))
}

/// The hermes summary state line for the verdict class (#927). A
/// complete zero-finding verdict renders the hermes clean/merge-ready
/// line; taisan publication obligations carry no per-verdict thread
/// resolution leg, so the `closing N resolved thread(s)` variant is
/// not applicable.
fn summary_state_line(publication: &ReviewPublication) -> String {
    match publication.verdict {
        PublicationVerdict::Pass => format!(
            "✅ clean — reviewed `{}`, no findings, all threads resolved",
            code_span_token(&publication.head.object, 12)
        ),
        PublicationVerdict::Findings => format!(
            "🔍 {} finding(s) posted — converge loop running",
            publication.findings_count
        ),
        PublicationVerdict::Inconclusive => {
            "⚠️ inconclusive verdict — no completed review verdict covers this head".to_string()
        }
    }
}

/// The category marker + count segment of the verdict line. Recorded
/// bucket labels are already sanitized and bounded; this additionally
/// bounds the whole segment and names the overflow categories count.
fn summary_counts_text(publication: &ReviewPublication) -> String {
    if publication.category_counts.is_empty() {
        return "no findings".to_string();
    }
    let tokens: Vec<String> = publication
        .category_counts
        .iter()
        .map(|bucket| {
            format!(
                "{} {}×{}",
                category_icon(&bucket.category),
                bucket.category,
                bucket.count
            )
        })
        .collect();
    let joined = tokens.join("  ");
    if joined.len() <= MAX_COUNTS_SEGMENT_BYTES {
        return joined;
    }
    // Reserve the worst-case overflow note inside the same bound so the
    // rendered count segment (note included) never exceeds it.
    let suffix_reserve = format!("  +{} more category(ies)", tokens.len()).len();
    let mut out = String::new();
    let mut omitted = 0usize;
    for token in &tokens {
        let separator = if out.is_empty() { 0 } else { 2 };
        if out.len() + separator + token.len() + suffix_reserve <= MAX_COUNTS_SEGMENT_BYTES {
            if separator > 0 {
                out.push_str("  ");
            }
            out.push_str(token);
        } else {
            omitted += 1;
        }
    }
    if omitted > 0 {
        if !out.is_empty() {
            out.push_str("  ");
        }
        out.push_str(&format!("+{omitted} more category(ies)"));
    }
    out
}

/// The artifact body the vehicle posts (#900/#901/#904/#927): the hermes
/// shadow-review summary shape — advisory heading, state line, verdict
/// sha/head/counts line, the pass no-new-findings line, the reconciled
/// recap, the non-zero withheld line, the bounded unanchored-findings
/// section for `findings`, the snapshot line, and the hidden
/// verdict-level `<!-- shadow-review {...} -->` marker carrying the
/// hermes verdict payload (`verdict_sha256`, `snapshot_sha256`, plus
/// degraded-body fields when inconclusive). Anchored findings become
/// inline PR review comments instead of summary entries (#904). Every
/// summary value comes from the recorded obligation fields. The
/// durable obligation marker (`wl-review-verdict-<publication_id>`)
/// stays on the ledger row; the review transport posts this body
/// verbatim and reconciles it by exact body, bound head, and reviewer
/// author, so the body carries only the advisory shadow-review
/// markers.
fn artifact_render(
    publication: &ReviewPublication,
    findings: &[FindingOccurrence],
) -> (String, Vec<InlineReviewComment>) {
    let state_line = summary_state_line(publication);
    let verdict_line = format!(
        "verdict `{}` on `{}` — {}.",
        code_span_token(&publication.verdict_sha256, 12),
        code_span_token(&publication.head.object, 12),
        summary_counts_text(publication)
    );
    let reconciled = publication.reconciled_counts;
    let reconciled_line = format!(
        "reconciled: {} still-open · {} regressed · {} verified-fixed · {} kept-open · {} already-reported.",
        reconciled.still_open,
        reconciled.regressed,
        reconciled.verified_fixed,
        reconciled.kept_open,
        reconciled.already_reported,
    );
    let snapshot_line = format!(
        "snapshot `{}` · snapshot_sha256 `{}`",
        code_span_token(&publication.snapshot_id, MAX_SNAPSHOT_ID_CHARS),
        code_span_token(&publication.snapshot_sha256, 16),
    );
    let mut body = format!("{SHADOW_REVIEW_HEADER}\n\n{state_line}\n{verdict_line}");
    if publication.verdict == PublicationVerdict::Pass {
        body.push('\n');
        body.push_str(
            "✅ No new findings — every detected candidate was already reported or withheld as inconclusive.",
        );
    }
    body.push('\n');
    body.push_str(&reconciled_line);
    if reconciled.inconclusive_withheld > 0 {
        body.push('\n');
        body.push_str(&format!(
            "{} inconclusive candidate(s) withheld from inline output.",
            reconciled.inconclusive_withheld
        ));
    }
    let rendered = if publication.verdict == PublicationVerdict::Findings {
        render_findings(publication, findings)
    } else {
        RenderedFindings::default_empty()
    };
    if let Some(block) = rendered.summary_block {
        body.push_str(&block);
    }
    let body_only: Vec<&VerifiedFixedTarget> = publication
        .lifecycle
        .verified_fixed
        .iter()
        .filter(|target| !target.inline)
        .collect();
    if !body_only.is_empty() {
        body.push_str(&format!("\n\n{SHADOW_BODY_ONLY_OUTDATED_HEADING}"));
        for target in body_only {
            body.push_str("\n\n");
            body.push_str(&body_only_outdated_marker(publication, target));
        }
    }
    body.push_str(&format!(
        "\n\n{snapshot_line}\n\n{}",
        verdict_marker(publication)
    ));
    (body, rendered.inline_comments)
}

/// The artifact summary body the vehicle posts (#900/#901/#904). The
/// inline anchored findings are rendered separately into the vehicle's
/// `inline_comments`; the body carries only the summary lines and the
/// unanchored-findings section.
#[cfg(test)]
fn artifact_body(publication: &ReviewPublication, findings: &[FindingOccurrence]) -> String {
    artifact_render(publication, findings).0
}

fn record_decision(
    tx: &mut dyn TxView,
    publication_id: &str,
    decision: &str,
    reason: Option<String>,
) -> Result<(), StoreError> {
    let seq = tx.alloc_seq()?;
    tx.apply(&Effect::InsertPublicationDecision {
        decision: PublicationDecision {
            publication_id: publication_id.to_string(),
            seq,
            decision: decision.to_string(),
            reason,
        },
    })
}

/// Write the publication row; `recorded_seq` doubles as the row's
/// optimistic version — every write bumps it and the update commits
/// only against the version the caller read (0 for a row believed
/// absent).
fn upsert_publication(
    tx: &mut dyn TxView,
    publication: &mut ReviewPublication,
    expected_seq: EventSequence,
) -> Result<(), StoreError> {
    publication.recorded_seq = tx.alloc_seq()?;
    tx.apply(&Effect::UpsertReviewPublication {
        publication: publication.clone(),
        expected_seq,
    })
}

/// Whether this pending obligation predates the #903 review channel:
/// a recorded `PostComment`/`UpsertComment` intent bearing its marker
/// or a pre-#903 vehicle-unavailable decision ("comment_create" /
/// "publication actor") identifies its legacy channel. New obligations
/// never carry either signal and never fall back to comments.
fn is_legacy_comment_obligation(
    tx: &dyn ReadView,
    publication: &ReviewPublication,
) -> Result<bool, StoreError> {
    if tx.action_intents()?.iter().any(|intent| {
        matches!(
            &intent.action,
            HostAction::PostComment { marker, .. } | HostAction::UpsertComment { marker, .. }
                if marker == &publication.marker
        )
    }) {
        return Ok(true);
    }
    Ok(tx
        .publication_decisions(&publication.publication_id)?
        .iter()
        .any(|decision| {
            decision.reason.as_deref().is_some_and(|reason| {
                reason.contains("comment_create") || reason.contains("publication actor")
            })
        }))
}

/// Mint the delivery vehicle — a `PublishReviewFeedback` PR review
/// intent under the review role (the Work binding's configured review
/// App identity), head-guarded through the review's `head` and
/// carrying the obligation's artifact body. Returns the action id, or
/// `None` when the binding names no review actor or the capability
/// report does not authorize `review_feedback` — the row stays
/// `pending` vehicle-less and the service pass re-offers it every
/// pass. A pre-#903 obligation whose frozen binding has no review actor
/// keeps its original publication-role `PostComment` channel so the
/// upgrade does not strand it; a new #903 obligation never falls back
/// to the publication role's issue-comment channel.
fn mint_vehicle(
    tx: &mut dyn TxView,
    work: &Work,
    publication: &ReviewPublication,
    execution: &Execution,
) -> Result<Option<String>, StoreError> {
    if work.binding.actor_for(ActorRole::Review).is_some() {
        return crate::work::record_intent(
            tx,
            work,
            ActorRole::Review,
            HostAction::PublishReviewFeedback {
                change: publication.change.clone(),
                head: publication.head.clone(),
                body: publication.body.clone(),
                inline_comments: publication.inline_comments.clone(),
            },
            execution,
        );
    }
    if !is_legacy_comment_obligation(tx, publication)?
        || work.binding.actor_for(ActorRole::Publication).is_none()
    {
        return Ok(None);
    }
    crate::work::record_intent(
        tx,
        work,
        ActorRole::Publication,
        HostAction::PostComment {
            change: publication.change.clone(),
            expected_head: publication.head.clone(),
            marker: publication.marker.clone(),
            body: publication.body.clone(),
        },
        execution,
    )
}

/// Mint the durable verified-fixed lifecycle intents for one
/// publication obligation (#936) under the Work's review role. The
/// deterministic `(publication_id, finding_key, prior_head)` identity
/// makes this idempotent across commit, receipt, and service re-issue:
/// an already recorded lifecycle intent is never minted twice, so a
/// replay/restart never duplicates a reply or resolution. Only inline
/// prior findings mint an action; body-only closures ride the summary
/// body's `outdated: true` marker.
fn ensure_lifecycle_actions(
    tx: &mut dyn TxView,
    work: &Work,
    publication: &ReviewPublication,
    execution: &Execution,
) -> Result<(), StoreError> {
    for target in &publication.lifecycle.verified_fixed {
        let prior_head_object = target.prior_head.clone();
        let already = tx.action_intents()?.iter().any(|intent| {
            matches!(
                &intent.action,
                HostAction::OutdateReviewFinding {
                    publication_id,
                    finding_key,
                    prior_head,
                    ..
                } if publication_id == &publication.publication_id
                    && finding_key == &target.finding_key
                    && prior_head == &prior_head_object
            )
        });
        if already {
            continue;
        }
        if !target.inline {
            continue;
        }
        crate::work::record_intent(
            tx,
            work,
            ActorRole::Review,
            HostAction::OutdateReviewFinding {
                change: publication.change.clone(),
                publication_id: publication.publication_id.clone(),
                head: publication.head.clone(),
                prior_head: target.prior_head.clone(),
                finding_key: target.finding_key.clone(),
                path: target.path.clone(),
                line: target.line,
                evidence: target.evidence,
                reply_marker: target.reply_marker.clone(),
                resolved_body: target.resolved_body.clone(),
                unresolved_body: target.unresolved_body.clone(),
            },
            execution,
        )?;
    }
    Ok(())
}

/// The newest Execution this Work carries when it can still own a
/// write — live and granted `host_write`, the vehicle a minted intent
/// drains under. A read-only Work (the review-arm-adopted kind)
/// offers no vehicle: its obligation stays `pending`, queryable.
fn latest_live_execution(tx: &dyn ReadView, work: &Work) -> Result<Option<Execution>, StoreError> {
    Ok(tx
        .executions_for_work(&work.id)?
        .into_iter()
        .filter(|e| e.state.is_live() && e.allowed_effects.host_write)
        .max_by_key(|e| e.ordinal))
}

/// Re-settle the shadow-status and shadow-review-head comments for an
/// already-committed verdict publication when a later same-head review
/// attempt moved them to a per-attempt in-progress state
/// (`status:armed:*` / `status:running:*`, `head:armed:*` /
/// `head:running:*`). Mints no publication row decision or vehicle;
/// only fresh settled episodes (`status:settled:<pub>:<n>` and
/// `head:settled:<pub>:<n>`) restore the verdict readout.
pub(crate) fn resettle_status_if_in_progress(
    tx: &mut dyn TxView,
    work: &Work,
    target: &DiffTarget,
    verdict: PublicationVerdict,
    findings_count: u32,
    now_unix_seconds: i64,
) -> Result<(), StoreError> {
    let change_request = target.change.change_request.as_str().to_string();
    let publication_id = publication_id(
        &target.change.repository,
        &change_request,
        &target.head,
        verdict,
        findings_count,
    );
    let existing = tx
        .publications_for_change(&target.change.repository, &change_request)?
        .into_iter()
        .find(|publication| publication.publication_id == publication_id);
    let Some(existing) = existing else {
        return Ok(());
    };
    if existing.state == PublicationState::Superseded {
        return Ok(());
    }
    let signals = tx.signals_for_change(&target.change.repository, &change_request)?;
    let status_in_progress = signals
        .iter()
        .rev()
        .find(|signal| {
            signal.artifact.starts_with("status:")
                && signal.state != crate::signal::SignalStatus::Superseded
                && signal.head == target.head
        })
        .is_some_and(crate::signal::status_signal_shows_in_progress);
    // The shadow-review-head comment is one upserted comment per change,
    // shared across heads: inspect the newest non-superseded head-class row
    // for the whole change rather than only the target head's rows. A
    // comment left in-progress by another head's delivered signal (for
    // example after a revert whose ChangeHead refresh only emits
    // `status:head`) or rendering another head must still be restored to
    // this verdict. A target head the recorded evidence already moved past
    // can never deliver a resettle vehicle.
    let head_needs_resettle = !head_moved_past(tx, &target.change, &target.head)?
        && signals
            .iter()
            .rev()
            .find(|signal| {
                signal.artifact.starts_with("head:")
                    && signal.state != crate::signal::SignalStatus::Superseded
            })
            .is_some_and(|signal| {
                crate::signal::head_signal_shows_in_progress(signal) || signal.head != target.head
            });
    if !status_in_progress && !head_needs_resettle {
        return Ok(());
    }
    let settle_run_id =
        crate::signal::signal_run_id(tx, work, &target.change, &target.head, &existing.run_id)?;
    let detail = existing
        .round_id
        .as_deref()
        .map(|id| format!("round: {id}"));
    // Each upserted comment class resettles independently: one may have
    // left in-progress (for example a head move/revert refreshes only
    // `status:head`) while the other already renders a newer state.
    if status_in_progress {
        crate::signal::commit_settled_status_episode(
            tx,
            work,
            &target.change,
            &target.head,
            &publication_id,
            &settle_run_id,
            detail.clone(),
            None,
            now_unix_seconds,
        )?;
    }
    if head_needs_resettle {
        crate::signal::commit_settled_head_episode(
            tx,
            work,
            &target.change,
            &target.head,
            &publication_id,
            &settle_run_id,
            detail,
            None,
            now_unix_seconds,
        )?;
    }
    Ok(())
}

/// Commit the durable publication obligation for a terminal review
/// verdict, in the same transaction that recorded the verdict. This
/// is the seam every verdict-commit path shares so identical verdicts
/// earn identical obligations:
///
/// - idempotent per `(change, head, verdict, findings_count)` — a
///   recommitted identical verdict addresses the existing row and
///   mints nothing;
/// - the newest verdict supersedes every other still-pending
///   obligation of the change — a moved head's artifact can never
///   land (`head_moved`), and a changed verdict on the same head
///   leaves the older rendering a lie (`verdict_changed`);
/// - a verdict committed for a head the recorded `ChangeHead`
///   evidence already moved past commits `superseded` itself — no
///   doomed vehicle is minted and the current head's own pending
///   obligation is never retired by a stale verdict;
/// - the artifact's vehicle mints under the Work's live Execution
///   when one exists; without one the row stays `pending` for the
///   service pass.
#[allow(clippy::too_many_arguments)]
pub(crate) fn commit_publication(
    tx: &mut dyn TxView,
    work: &Work,
    target: &DiffTarget,
    verdict: PublicationVerdict,
    findings_count: u32,
    findings: &[FindingOccurrence],
    run_id: &str,
    round_id: Option<&str>,
    execution: Option<&Execution>,
    now_unix_seconds: i64,
) -> Result<ReviewPublication, StoreError> {
    let change_request = target.change.change_request.as_str().to_string();
    let publication_id = publication_id(
        &target.change.repository,
        &change_request,
        &target.head,
        verdict,
        findings_count,
    );
    let siblings = tx.publications_for_change(&target.change.repository, &change_request)?;
    if let Some(existing) = siblings.iter().find(|p| p.publication_id == publication_id) {
        // The identical verdict publication is already committed; if a
        // later same-head review attempt moved the status comment to a
        // per-attempt in-progress artifact, re-settle the status comment
        // for this verdict. The publication obligation itself still
        // mints nothing and supersedes nothing.
        resettle_status_if_in_progress(
            tx,
            work,
            target,
            verdict,
            findings_count,
            now_unix_seconds,
        )?;
        return Ok(existing.clone());
    }
    let execution = match execution {
        Some(execution) => Some(execution.clone()),
        None => latest_live_execution(tx, work)?,
    };
    let run_id = if run_id.is_empty() {
        execution
            .as_ref()
            .map(|e| e.id.0.clone())
            .unwrap_or_else(|| work.id.0.clone())
    } else {
        run_id.to_string()
    };
    // Recorded head evidence proving this verdict's head moved past —
    // observed current, then observed moved — makes the artifact
    // un-postable and marks this commit stale. A verdict for a head
    // newer than anything yet recorded is the freshest claim, not a
    // stale one: the webhook path seals the round before the pull read
    // lands the new `ChangeHead`. A stale verdict may retire siblings
    // stale under the same rule but never the observed head's own
    // obligation — the latest `ChangeHead` is never moved-past.
    let stale_head = head_moved_past(tx, &target.change, &target.head)?;
    for stale in &siblings {
        if stale.state != PublicationState::Pending || stale.publication_id == publication_id {
            continue;
        }
        let reason = if stale.head == target.head {
            "verdict_changed"
        } else if head_moved_past(tx, &target.change, &stale.head)? {
            "head_moved"
        } else {
            // Head direction unproven by recorded evidence — leave the
            // pending artifact to its `expected_head` guard.
            continue;
        };
        supersede(tx, stale, reason)?;
    }
    // A resolved target may omit the change's presentation metadata
    // (the adopted `change_bindings` row carries no display number).
    // Resolve it from the change's durable record so every verdict for
    // the PR — pass, findings, or inconclusive — renders the same
    // hermes live snapshot identity (#927).
    let mut resolved_target = target.clone();
    if resolved_target.change.display_number.is_none() {
        resolved_target.change.display_number =
            recorded_display_number(tx, &resolved_target.change)?;
    }
    let (snapshot_id, snapshot_sha256) = review_snapshot(&resolved_target);
    let verdict_sha256 = review_verdict_sha256(&snapshot_sha256, verdict, findings_count, findings);
    let category_counts = if verdict == PublicationVerdict::Findings {
        category_counts_for(findings, findings_count)
    } else {
        Vec::new()
    };
    let (reconciled_counts, lifecycle) =
        reconcile_findings_for(tx, &publication_id, &resolved_target, verdict, findings)?;
    let mut publication = ReviewPublication {
        publication_id: publication_id.clone(),
        work_id: work.id.clone(),
        repository: target.change.repository.clone(),
        change_request,
        change: resolved_target.change.clone(),
        head: target.head.clone(),
        verdict,
        findings_count,
        verdict_sha256,
        snapshot_id,
        snapshot_sha256,
        category_counts,
        reconciled_counts,
        run_id,
        round_id: round_id.map(str::to_string),
        marker: marker_for(&publication_id),
        body: String::new(),
        inline_comments: Vec::new(),
        lifecycle,
        action_id: None,
        state: PublicationState::Pending,
        attempts: 0,
        last_failure: None,
        recorded_seq: 0,
        delivered_seq: None,
    };
    let (body, inline_comments) = artifact_render(&publication, findings);
    publication.body = body;
    publication.inline_comments = inline_comments;
    upsert_publication(tx, &mut publication, 0)?;
    record_decision(tx, &publication_id, "committed", None)?;
    // #334 (docs/review-signals.md §2): the terminal verdict settling
    // is itself a head-bound signal — the `settled` +
    // `status:settled:<publication_id>` obligations commit in the same transaction as
    // the verdict's publication obligation. The signal's own
    // staleness check mirrors this verdict's: a stale-head commit
    // closes superseded rather than minting a doomed vehicle. Its run
    // identity resolves from the request the arm recorded for this
    // head — the `armed`/`running` signals' own identity — else the
    // verdict's `run_id`, now held by the publication row.
    let settle_run_id =
        crate::signal::signal_run_id(tx, work, &target.change, &target.head, &publication.run_id)?;
    crate::signal::commit_lifecycle(
        tx,
        work,
        &target.change,
        &target.head,
        crate::signal::SignalState::Settled,
        &settle_run_id,
        round_id.map(|id| format!("round: {id}")),
        execution.as_ref(),
        now_unix_seconds,
        Some(&publication_id),
    )?;
    if stale_head {
        // The recorded head already moved past this verdict — the
        // obligation is on the ledger but its artifact can never
        // land; close it `superseded` rather than mint a doomed
        // vehicle.
        return supersede(tx, &publication, "head_moved");
    }
    let minted = match &execution {
        Some(execution) if execution.state.is_live() && execution.allowed_effects.host_write => {
            mint_vehicle(tx, work, &publication, execution)?
        }
        _ => None,
    };
    match minted {
        Some(action_id) => {
            let expected_seq = publication.recorded_seq;
            publication.action_id = Some(action_id.clone());
            publication.attempts = 1;
            upsert_publication(tx, &mut publication, expected_seq)?;
            record_decision(tx, &publication_id, "vehicle_minted", Some(action_id))?;
        }
        None => {
            record_decision(
                tx,
                &publication_id,
                "vehicle_unavailable",
                Some("no live execution, review actor, or review_feedback grant".into()),
            )?;
        }
    }
    if let Some(execution) = execution
        && execution.state.is_live()
        && execution.allowed_effects.host_write
    {
        ensure_lifecycle_actions(tx, work, &publication, &execution)?;
    }
    Ok(publication)
}

/// Mark one obligation `superseded` and retire its `pending` vehicle
/// in the same transaction. Returns the row as written so the caller
/// holds the current `recorded_seq`.
fn supersede(
    tx: &mut dyn TxView,
    publication: &ReviewPublication,
    reason: &str,
) -> Result<ReviewPublication, StoreError> {
    if let Some(action_id) = &publication.action_id {
        let status = tx
            .action_intents()?
            .into_iter()
            .find(|i| &i.action_id == action_id)
            .map(|i| i.status);
        // Only a `pending` vehicle retires — `unknown` is a write that
        // may already have landed at the host and stays reconcilable
        // (lifecycle.md rule 6, same as `retire_pending_intent_effects`);
        // its eventual receipt still resolves this row through the kept
        // `action_id`. An already-terminal vehicle needs no tombstone.
        if status == Some(HostActionStatus::Pending) {
            tx.apply(&Effect::UpdateHostActionIntent {
                action_id: action_id.clone(),
                status: HostActionStatus::Retired {
                    reason: "superseded".into(),
                },
                authenticated_actor: None,
                effects: vec![],
            })?;
        }
    }
    // Retire the superseded verdict's still-pending verified-fixed
    // lifecycle intents: a stale verdict must never post a reply or
    // resolve a prior thread after its publication was superseded
    // (#936). Unknown lifecycle intents stay reconcilable only to the
    // extent their write may already have landed, exactly like the
    // publication vehicle itself.
    let lifecycle_intents: Vec<String> = tx
        .action_intents()?
        .into_iter()
        .filter(|intent| {
            intent.status == HostActionStatus::Pending
                && matches!(
                    &intent.action,
                    HostAction::OutdateReviewFinding { publication_id, .. }
                        if publication_id == &publication.publication_id
                )
        })
        .map(|intent| intent.action_id)
        .collect();
    for action_id in lifecycle_intents {
        tx.apply(&Effect::UpdateHostActionIntent {
            action_id,
            status: HostActionStatus::Retired {
                reason: "superseded".into(),
            },
            authenticated_actor: None,
            effects: vec![],
        })?;
    }
    let mut next = publication.clone();
    next.state = PublicationState::Superseded;
    // `action_id` stays: it names the retired vehicle as the row's
    // publication record, and a late `applied` receipt — the artifact
    // posted before its head guard could refuse — still resolves this
    // row to `delivered` through it.
    upsert_publication(tx, &mut next, publication.recorded_seq)?;
    record_decision(
        tx,
        &publication.publication_id,
        "superseded",
        Some(reason.to_string()),
    )?;
    Ok(next)
}

/// The receipt side of the ledger: called from `reconcile_intent`
/// after an intent settles, it advances the obligation that named the
/// intent as its vehicle. `applied` marks the row delivered; a
/// terminal non-applied status records the failure and frees the row
/// for the service pass's re-issue. `pending`/`unknown` receipts are
/// not settlement — the vehicle is still in flight.
pub(crate) fn note_publication_receipt(
    tx: &mut dyn TxView,
    action_id: &str,
    status: &HostActionStatus,
) -> Result<(), StoreError> {
    let Some(publication) = tx.publication_for_action(action_id)? else {
        return Ok(());
    };
    let failure = match status {
        HostActionStatus::Applied => None,
        HostActionStatus::Failed { reason }
        | HostActionStatus::Unsupported { reason }
        | HostActionStatus::Retired { reason } => Some(reason.clone()),
        _ => return Ok(()),
    };
    let mut next = publication.clone();
    match (publication.state, &failure) {
        (PublicationState::Pending, None) => {
            next.state = PublicationState::Delivered;
            next.delivered_seq = Some(tx.alloc_seq()?);
            upsert_publication(tx, &mut next, publication.recorded_seq)?;
            record_decision(tx, &publication.publication_id, "delivered", None)?;
            // The delivered verdict's verified-fixed lifecycle actions
            // are ensured under a live write-granted Execution; the
            // durable identity check keeps a duplicate receipt
            // idempotent.
            if let Some(work) = tx.work(&publication.work_id)?
                && let Some(execution) = latest_live_execution(tx, &work)?
            {
                ensure_lifecycle_actions(tx, &work, &next, &execution)?;
            }
            Ok(())
        }
        (PublicationState::Pending, Some(reason)) => {
            next.last_failure = Some(reason.clone());
            next.action_id = None;
            upsert_publication(tx, &mut next, publication.recorded_seq)?;
            record_decision(
                tx,
                &publication.publication_id,
                "delivery_failed",
                Some(reason.clone()),
            )
        }
        (PublicationState::Superseded, None) => {
            // The artifact landed before its obligation superseded — a
            // late receipt on the retired vehicle. The row's truth is
            // the posted comment: `delivered` records what actually
            // happened and `superseded` stays in the decision log as
            // why the obligation had already closed.
            next.state = PublicationState::Delivered;
            next.delivered_seq = Some(tx.alloc_seq()?);
            upsert_publication(tx, &mut next, publication.recorded_seq)?;
            record_decision(tx, &publication.publication_id, "delivered", None)
        }
        // A receipt against a row already terminal under the same
        // outcome is idempotent — a duplicate `applied` re-enters here
        // because the terminal-intent branch in `reconcile_intent`
        // does not advance the intent status; rewriting `delivered_seq`
        // would lie, and a failure receipt against a closed row carries
        // no transition to record.
        _ => Ok(()),
    }
}

/// Pending obligations that still hold a terminal settle — the
/// ledger-side half of `settlement_blocking_actions`. A vehicle that
/// settled non-applied frees its row for re-issue, but the freed row
/// leaves no intent for the intent-side predicate to count: without
/// this one the terminal settle retires the last Execution that could
/// carry the re-issue and the obligation strands `pending` forever.
/// An obligation defers exactly while a vehicle could still deliver —
/// attempts unspent, the Work's latest Execution live and
/// write-granted, a review actor bound, `review_feedback` reported
/// usable (a pre-#903 obligation whose frozen binding has no review
/// actor defers while its legacy publication-role comment channel can
/// still deliver). An unmintable or exhausted row cannot defer: there
/// is no in-flight effect to wait for, the same rule a pending intent
/// under a denied grant follows.
pub(crate) fn settle_blocking_publications(
    tx: &dyn ReadView,
    work: &Work,
) -> Result<Vec<String>, StoreError> {
    let live_execution = tx
        .executions_for_work(&work.id)?
        .into_iter()
        .max_by_key(|e| e.ordinal)
        .is_some_and(|e| e.state.is_live() && e.allowed_effects.host_write);
    if !live_execution {
        return Ok(vec![]);
    }
    let review_actor = work.binding.actor_for(ActorRole::Review).is_some();
    let review_deliverable = review_actor
        && crate::work::capability_held(
            tx,
            &work.binding.repository.host,
            &HostCapability::ReviewFeedback,
        )?;
    let comment_deliverable = !review_actor
        && work.binding.actor_for(ActorRole::Publication).is_some()
        && crate::work::capability_held(
            tx,
            &work.binding.repository.host,
            &HostCapability::CommentWrite,
        )?;
    let mut blocking = Vec::new();
    for p in tx.pending_publications()? {
        if p.work_id != work.id || p.attempts >= work.policy.max_review_publication_attempts {
            continue;
        }
        let deliverable = if review_actor {
            review_deliverable
        } else {
            comment_deliverable && is_legacy_comment_obligation(tx, &p)?
        };
        if deliverable {
            blocking.push(p.publication_id);
        }
    }
    Ok(blocking)
}

/// Whether recorded `ChangeHead` evidence proves `head` is moved-past:
/// the change was observed at this head and then observed at a
/// different, later one. Mere inequality is not staleness — commit
/// SHAs carry no ordering, and a verdict for a head newer than
/// anything yet recorded (the webhook path seals the round before the
/// pull read lands the new `ChangeHead`) is the freshest head claim,
/// not a stale one. An obligation whose head is unproven keeps its
/// `pending` row and lets the vehicle's `expected_head` guard
/// arbitrate the truth at post time; this is the supersede predicate
/// both the verdict commit and the service pass share.
pub(crate) fn head_moved_past(
    tx: &dyn ReadView,
    target_change: &ChangeRequestRef,
    head: &CommitRevision,
) -> Result<bool, StoreError> {
    let mut positions: Vec<((i64, usize), CommitRevision)> = vec![];
    for (index, o) in tx
        .observations_for_change(target_change)?
        .iter()
        .enumerate()
    {
        if let ObservationFact::ChangeHead {
            change,
            head: recorded,
        } = &o.fact
            && change == target_change
        {
            positions.push(((o.observed_unix_seconds, index), recorded.clone()));
        }
    }
    let Some(latest) = positions.iter().max_by_key(|(key, _)| key) else {
        return Ok(false);
    };
    if &latest.1 == head {
        return Ok(false);
    }
    Ok(positions
        .iter()
        .any(|(key, recorded)| recorded == head && *key < latest.0))
}

/// One bounded pass over the pending-publication ledger — the
/// retry-on-lane-event path the acceptance criteria require. Called
/// from the run loop's timed sweep like `service_review_arms`; a
/// scoped pass services only rows bound to the scoped Work. For each
/// `pending` row whose vehicle is dead — settled non-applied, or
/// never minted — the pass, in order:
///
/// 1. marks the row `superseded` when the change's recorded head has
///    moved past the verdict's head (the head-guarded artifact can
///    never land);
/// 2. re-mints a vehicle under the Work's live Execution, bounded by
///    `work.policy.max_review_publication_attempts`;
/// 3. records `exhausted` once the bound is spent — the row stays
///    `pending`, queryable, and the decision log carries the bound
///    hit instead of a silent drop.
pub fn service_review_publications(
    store: &impl Store,
    _config: &WorkloopConfig,
    _now_unix_seconds: i64,
    clock: &mut dyn FnMut() -> i64,
    deadline_unix_seconds: Option<i64>,
    scope: Option<&WorkId>,
) -> Result<PublicationServiceReport, StoreError> {
    store.transact(|tx| {
        let mut report = PublicationServiceReport::default();
        for publication in tx.pending_publications()? {
            if !scope.is_none_or(|w| &publication.work_id == w) {
                continue;
            }
            // Same per-item deadline discipline the arm pass applies:
            // a pass that started inside budget can still cross it
            // mid-scan, and the unvisited tail waits for the next pass.
            if deadline_unix_seconds.is_some_and(|d| clock() >= d) {
                report.deferred_scan = true;
                break;
            }
            report.scanned += 1;
            tx.begin_attempt()?;
            match service_one(tx, &publication) {
                Ok(outcome) => {
                    tx.commit_attempt()?;
                    match outcome {
                        ServiceOutcome::Delivered => report.delivered += 1,
                        ServiceOutcome::Superseded => report.superseded += 1,
                        ServiceOutcome::Reissued => report.reissued += 1,
                        ServiceOutcome::Exhausted => report.exhausted += 1,
                        ServiceOutcome::Unchanged => {}
                    }
                }
                Err(_) => {
                    // One corrupt row cannot disable the pass: its
                    // attempt rolls back alone and the row stays
                    // pending for the next sweep.
                    tx.revert_attempt()?;
                    report.failed_ids.push(publication.publication_id.clone());
                }
            }
        }
        Ok(report)
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServiceOutcome {
    Unchanged,
    Delivered,
    Superseded,
    Reissued,
    Exhausted,
}

/// The per-row service decision, run inside the row's savepoint.
fn service_one(
    tx: &mut dyn TxView,
    publication: &ReviewPublication,
) -> Result<ServiceOutcome, StoreError> {
    // An outstanding vehicle is still in flight — the receipt, not
    // this pass, resolves it. A settled one the receipt hook never
    // reached — the internal `retire_pending_intents` tombstone on
    // terminal settle applies no HostActionResult — is folded in here:
    // the failure is recorded once and the row freed for re-issue.
    if let Some(action_id) = &publication.action_id {
        let intent_status = tx
            .action_intents()?
            .into_iter()
            .find(|i| &i.action_id == action_id)
            .map(|i| i.status);
        match intent_status {
            Some(HostActionStatus::Pending | HostActionStatus::Unknown { .. }) => {
                return Ok(ServiceOutcome::Unchanged);
            }
            Some(HostActionStatus::Applied) => {
                // The receipt's ledger hook is the primary mark; an
                // applied vehicle observed here repairs a pending row
                // the hook never reached.
                let mut next = publication.clone();
                next.state = PublicationState::Delivered;
                next.delivered_seq = Some(tx.alloc_seq()?);
                upsert_publication(tx, &mut next, publication.recorded_seq)?;
                record_decision(tx, &publication.publication_id, "delivered", None)?;
                return Ok(ServiceOutcome::Delivered);
            }
            Some(
                HostActionStatus::Failed { ref reason }
                | HostActionStatus::Unsupported { ref reason }
                | HostActionStatus::Retired { ref reason },
            ) => {
                let mut next = publication.clone();
                next.last_failure = Some(reason.clone());
                next.action_id = None;
                upsert_publication(tx, &mut next, publication.recorded_seq)?;
                record_decision(
                    tx,
                    &publication.publication_id,
                    "delivery_failed",
                    Some(reason.clone()),
                )?;
                return service_one(tx, &next);
            }
            None => {
                // The vehicle row is gone entirely — the intent left no
                // receipt this pass can name. Clear the pointer so the
                // re-issue below mints fresh.
                let mut next = publication.clone();
                next.action_id = None;
                upsert_publication(tx, &mut next, publication.recorded_seq)?;
                return service_one(tx, &next);
            }
        }
    }
    let Some(work) = tx.work(&publication.work_id)? else {
        // The owning Work is gone — nothing can carry the vehicle;
        // the row stays pending as the queryable record.
        return Ok(ServiceOutcome::Unchanged);
    };
    // A head the evidence proves moved-past can never take the
    // artifact — the intent's `expected_head` guard refuses it. A head
    // newer than anything yet recorded is unproven, not stale, and
    // keeps retrying until evidence or the guard resolves it.
    if head_moved_past(tx, &publication.change, &publication.head)? {
        supersede(tx, publication, "head_moved")?;
        return Ok(ServiceOutcome::Superseded);
    }
    if publication.attempts >= work.policy.max_review_publication_attempts {
        let already = tx
            .publication_decisions(&publication.publication_id)?
            .iter()
            .any(|d| d.decision == "exhausted");
        if !already {
            record_decision(
                tx,
                &publication.publication_id,
                "exhausted",
                Some(format!(
                    "max_review_publication_attempts ({}) spent",
                    work.policy.max_review_publication_attempts
                )),
            )?;
        }
        return Ok(ServiceOutcome::Exhausted);
    }
    let Some(execution) = latest_live_execution(tx, &work)? else {
        // No live Execution can own a write — the row stays pending
        // for the next lane event to pick up.
        return Ok(ServiceOutcome::Unchanged);
    };
    let mut next = publication.clone();
    match mint_vehicle(tx, &work, &next, &execution)? {
        Some(action_id) => {
            next.action_id = Some(action_id);
            next.attempts += 1;
            upsert_publication(tx, &mut next, publication.recorded_seq)?;
            record_decision(
                tx,
                &publication.publication_id,
                "reissued",
                next.action_id.clone(),
            )?;
            ensure_lifecycle_actions(tx, &work, &next, &execution)?;
            Ok(ServiceOutcome::Reissued)
        }
        None => {
            // The pass re-offers a vehicle-less row every tick — a
            // still-unavailable mint appends the decision only once
            // per unbroken run of them, so the append-only ledger does
            // not grow with the tick rate.
            let already = tx
                .publication_decisions(&publication.publication_id)?
                .last()
                .is_some_and(|d| d.decision == "vehicle_unavailable");
            if !already {
                record_decision(
                    tx,
                    &publication.publication_id,
                    "vehicle_unavailable",
                    Some("no review actor or review_feedback grant".into()),
                )?;
            }
            Ok(ServiceOutcome::Unchanged)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::{
        ChangeRequestId, ChangeRequestRef, CommitRevision, HostInstanceId, RepositoryId,
        RepositoryRef,
    };

    fn occurrence(
        severity: Option<&str>,
        position: Option<&str>,
        summary: Option<&str>,
    ) -> FindingOccurrence {
        FindingOccurrence {
            id: "occ-1".into(),
            round_id: "round-1".into(),
            source_key: "f-1".into(),
            content_digest: None,
            severity: severity.map(str::to_string),
            position: position.map(str::to_string),
            thread_id: None,
            summary: summary.map(str::to_string),
            disposition: None,
        }
    }

    fn with_disposition(
        mut occurrence: FindingOccurrence,
        disposition: FindingDecidability,
    ) -> FindingOccurrence {
        occurrence.disposition = Some(disposition);
        occurrence
    }

    /// Attach the recorded summary metadata the commit path writes, so
    /// hand-constructed obligations render the same body shape as
    /// durable rows.
    fn recorded(
        mut publication: ReviewPublication,
        findings: &[FindingOccurrence],
    ) -> ReviewPublication {
        if publication.verdict == PublicationVerdict::Findings {
            publication.category_counts = category_counts_for(findings, publication.findings_count);
        }
        publication.reconciled_counts = reconciled_counts_for(findings);
        publication
    }

    fn publication(verdict: PublicationVerdict, findings_count: u32) -> ReviewPublication {
        let repo = RepositoryRef::new(
            HostInstanceId::trusted("test-host"),
            RepositoryId::trusted("local-repo"),
        );
        let change = ChangeRequestRef {
            repository: repo.clone(),
            change_request: ChangeRequestId::trusted("cr-1"),
            display_number: Some(1),
        };
        ReviewPublication {
            publication_id: "pub-test".into(),
            work_id: WorkId("work-1".into()),
            repository: repo.clone(),
            change_request: "cr-1".into(),
            change,
            head: CommitRevision::new(repo, "head-1").unwrap(),
            verdict,
            findings_count,
            verdict_sha256: "a".repeat(64),
            snapshot_id: "live-local-repo-pr-1".into(),
            snapshot_sha256: "b".repeat(64),
            category_counts: Vec::new(),
            reconciled_counts: ReconciledCounts::default(),
            run_id: "run-1".into(),
            round_id: Some("round-1".into()),
            marker: "wl-review-verdict-pub-test".into(),
            body: String::new(),
            inline_comments: Vec::new(),
            lifecycle: FindingLifecycle::default(),
            action_id: None,
            state: PublicationState::Pending,
            attempts: 0,
            last_failure: None,
            recorded_seq: 0,
            delivered_seq: None,
        }
    }

    /// The rendered body without the hidden shadow-review marker lines.
    fn visible_body(body: &str) -> String {
        body.lines()
            .filter(|line| !line.starts_with("<!-- shadow-review "))
            .collect::<Vec<_>>()
            .join("\n")
    }

    /// Parse every hidden `<!-- shadow-review {...} -->` marker line.
    fn shadow_markers(body: &str) -> Vec<serde_json::Value> {
        body.lines()
            .filter_map(|line| {
                line.strip_prefix("<!-- shadow-review ")
                    .and_then(|rest| rest.strip_suffix(" -->"))
            })
            .map(|json| {
                serde_json::from_str(json).unwrap_or_else(|err| panic!("marker json {json}: {err}"))
            })
            .collect()
    }

    /// Only the per-finding markers (the verdict-level marker carries no
    /// `finding_key`).
    fn finding_markers(body: &str) -> Vec<serde_json::Value> {
        shadow_markers(body)
            .into_iter()
            .filter(|marker| marker.get("finding_key").is_some())
            .collect()
    }

    /// Render the summary body and inline comments together: the
    /// summary body followed by every inline comment body.
    fn rendered_text(p: &ReviewPublication, findings: &[FindingOccurrence]) -> String {
        let (body, inline) = artifact_render(p, findings);
        let mut out = body;
        for comment in inline {
            out.push_str("\n\n");
            out.push_str(&comment.body);
        }
        out
    }

    /// Every per-finding marker across the inline comments and the
    /// summary's unanchored section.
    fn rendered_markers(
        p: &ReviewPublication,
        findings: &[FindingOccurrence],
    ) -> Vec<serde_json::Value> {
        let (body, inline) = artifact_render(p, findings);
        let mut markers = Vec::new();
        for comment in &inline {
            markers.extend(finding_markers(&comment.body));
        }
        markers.extend(finding_markers(&body));
        markers
    }

    fn combined_findings_len(rendered: &RenderedFindings) -> usize {
        rendered
            .inline_comments
            .iter()
            .map(|comment| comment.body.len())
            .sum::<usize>()
            + rendered.summary_block.as_ref().map_or(0, String::len)
    }

    /// Raw JSON-string content bytes for one field in an emitted marker line.
    fn raw_marker_field<'a>(marker_line: &'a str, field: &str) -> &'a str {
        let needle = format!("\"{field}\":\"");
        let start = marker_line
            .find(&needle)
            .unwrap_or_else(|| panic!("missing {field} in {marker_line}"))
            + needle.len();
        let rest = &marker_line[start..];
        let mut escaped = false;
        for (i, byte) in rest.bytes().enumerate() {
            if escaped {
                escaped = false;
                continue;
            }
            match byte {
                b'\\' => escaped = true,
                b'"' => return &rest[..i],
                _ => {}
            }
        }
        panic!("unterminated {field} in {marker_line}")
    }

    #[test]
    fn findings_block_lists_multiple_severities_in_recorded_order() {
        let findings = vec![
            occurrence(Some("bug"), Some("src/a.rs:10"), Some("first issue")),
            occurrence(Some("style"), None, Some("second issue")),
            occurrence(None, Some("src/c.rs:3"), None),
        ];
        let p = recorded(publication(PublicationVerdict::Findings, 3), &findings);
        let (body, inline) = artifact_render(&p, &findings);
        assert!(body.starts_with(SHADOW_REVIEW_HEADER));
        assert!(body.contains(
            "verdict `aaaaaaaaaaaa` on `head-1` — 🔴 bug×1  🔵 style×1  🔍 unspecified×1."
        ));
        // Anchored findings become inline review comments at path:line;
        // the unanchored one folds into the summary body's documented
        // section. Both preserve recorded order within their surface.
        assert_eq!(inline.len(), 2);
        assert_eq!(inline[0].path, "src/a.rs");
        assert_eq!(inline[0].line, 10);
        assert!(
            inline[0]
                .body
                .contains("🔴 **bug** — first issue\n\nevidence: src/a.rs:10")
        );
        assert!(inline[0].body.starts_with(SHADOW_REVIEW_HEADER));
        assert_eq!(inline[1].path, "src/c.rs");
        assert_eq!(inline[1].line, 3);
        assert!(
            inline[1]
                .body
                .contains("🔍 **unspecified** — (no summary)\n\nevidence: src/c.rs:3")
        );
        let visible_summary = visible_body(&body);
        assert!(visible_summary.contains("Findings without a resolvable inline anchor:"));
        let low = visible_summary
            .find("🔵 **style** — second issue\n\nevidence: (no position)")
            .unwrap();
        assert!(!visible_summary.contains("first issue"));
        assert!(!visible_summary.contains("(no summary)"));
        assert!(low > 0);
        let mut markers = finding_markers(&inline[0].body);
        markers.extend(finding_markers(&body));
        markers.extend(finding_markers(&inline[1].body));
        assert_eq!(markers.len(), 3);
        let verdict_marker = shadow_markers(&body).into_iter().last().unwrap();
        assert!(verdict_marker.get("finding_key").is_none());
        assert_eq!(verdict_marker["verdict_sha256"], "a".repeat(64));
        assert_eq!(verdict_marker["snapshot_sha256"], "b".repeat(64));
        assert_eq!(markers[0]["category"], "bug");
        assert_eq!(markers[0]["claim"], "first issue");
        assert_eq!(markers[0]["head_sha"], "head-1");
        assert_eq!(markers[0]["path"], "src/a.rs");
        assert_eq!(markers[0]["line"], 10);
        assert_eq!(markers[1]["category"], "style");
        assert_eq!(markers[1]["claim"], "second issue");
        assert!(markers[1].get("path").is_none());
        assert!(markers[1].get("line").is_none());
        assert_eq!(markers[2]["category"], "unspecified");
        assert_eq!(markers[2]["claim"], "(no summary)");
        assert_eq!(markers[2]["path"], "src/c.rs");
        assert_eq!(markers[2]["line"], 3);
        for marker in &markers {
            assert_eq!(marker["head_sha"], "head-1");
            for old in [
                "head",
                "severity",
                "evidence",
                "run",
                "work",
                "round",
                "publication_id",
            ] {
                assert!(
                    marker.get(old).is_none(),
                    "old marker field {old}: {marker}"
                );
            }
            let key = marker["finding_key"].as_str().unwrap();
            assert_eq!(key.len(), 64);
            let digest = marker["content_sha256"].as_str().unwrap();
            assert_eq!(digest.len(), 64);
            assert!(digest.chars().all(|c| c.is_ascii_hexdigit()));
        }
    }

    #[test]
    fn a_long_summary_truncates_to_200_chars() {
        let long = "x".repeat(500);
        let findings = vec![occurrence(Some("bug"), Some("p"), Some(&long))];
        let p = recorded(publication(PublicationVerdict::Findings, 1), &findings);
        let body = rendered_text(&p, &findings);
        let visible = visible_body(&body);
        let line = visible
            .lines()
            .find(|l| l.starts_with("🔴 **bug** — "))
            .unwrap();
        let summary = line.split_once(" — ").unwrap().1;
        assert_eq!(summary.chars().count(), 200);
        assert!(summary.ends_with('…'));
        assert!(!body.contains(&"x".repeat(201)));
    }

    #[test]
    fn more_than_twenty_findings_lists_within_bounds_and_names_the_omitted_count() {
        let p = publication(PublicationVerdict::Findings, 25);
        let findings: Vec<_> = (0..25)
            .map(|i| {
                occurrence(
                    Some("docs"),
                    Some(&format!("file:{i}")),
                    Some(&format!("issue {i}")),
                )
            })
            .collect();
        let p = recorded(p, &findings);
        let (body, inline) = artifact_render(&p, &findings);
        let rendered = render_findings(&p, &findings);
        let markers = rendered_markers(&p, &findings);
        let listed = markers.len();
        assert!(listed > 0 && listed <= MAX_LISTED_FINDINGS);
        assert_eq!(inline.len() + finding_markers(&body).len(), listed);
        let expected_note = format!("… and {} more finding(s) (see taisan store)", 25 - listed);
        assert!(body.contains(&expected_note), "{body}");
        // The combined findings payload stays within the byte bound.
        assert!(combined_findings_len(&rendered) <= MAX_FINDINGS_BLOCK_BYTES);
        assert!(rendered_text(&p, &findings).contains("file:0"));
        assert!(!rendered_text(&p, &findings).contains(&format!("file:{listed}")));
    }

    #[test]
    fn findings_block_is_bounded_and_deterministic() {
        let p = publication(PublicationVerdict::Findings, 20);
        let multibyte = "あ".repeat(300);
        let huge_severity = "S".repeat(1000);
        let huge_position = "P".repeat(300);
        let findings: Vec<_> = (0..20)
            .map(|_| occurrence(Some(&huge_severity), Some(&huge_position), Some(&multibyte)))
            .collect();
        let p = recorded(p, &findings);
        let (body, _inline) = artifact_render(&p, &findings);
        let rendered = render_findings(&p, &findings);
        assert!(combined_findings_len(&rendered) <= MAX_FINDINGS_BLOCK_BYTES);
        let combined = rendered_text(&p, &findings);
        assert_eq!(body, artifact_render(&p, &findings).0);
        let visible = visible_body(&combined);
        // Every rendered field is truncated to 200 chars including the
        // ellipsis, and a multibyte summary is never split.
        assert!(visible.contains(&format!("**{}…**", "S".repeat(199))));
        assert!(visible.contains(&format!("evidence: {}…", "P".repeat(199))));
        assert!(visible.contains(&format!("— {}…", "あ".repeat(199))));
        assert!(!combined.contains(&"S".repeat(201)));
        assert!(!combined.contains(&"P".repeat(201)));
        assert!(!combined.contains(&"あ".repeat(201)));
        // The byte cap omitted findings: the note names the exact
        // number of findings not listed.
        let listed = rendered_markers(&p, &findings).len();
        assert!(listed < 20 && listed > 0, "the byte cap must omit findings");
        let expected_note = format!("… and {} more finding(s) (see taisan store)", 20 - listed);
        assert!(body.contains(&expected_note), "{body}");
    }

    #[test]
    fn findings_block_never_discards_listed_findings_across_omitted_digit_boundaries() {
        // Two max-size multibyte entries fit inside the 4000-byte cap
        // and a third does not, so the block lists two findings and
        // notes the rest. Totals 11 and 12 cross the omitted 9 -> 10
        // digit-length boundary.
        for (total, expected_omitted) in [(11usize, 9usize), (12, 10)] {
            let p = publication(PublicationVerdict::Findings, total as u32);
            let big = "あ".repeat(80);
            let findings: Vec<_> = (0..total)
                .map(|_| occurrence(Some(&big), Some(&big), Some(&big)))
                .collect();
            let p = recorded(p, &findings);
            let rendered = render_findings(&p, &findings);
            let block = rendered.summary_block.clone().expect("findings block");
            let listed = finding_markers(&block).len();
            assert_eq!(listed, 2, "listed findings must never be discarded");
            assert!(combined_findings_len(&rendered) <= MAX_FINDINGS_BLOCK_BYTES);
            let expected_note =
                format!("… and {expected_omitted} more finding(s) (see taisan store)");
            assert!(block.contains(&expected_note), "{block}");
        }
    }

    #[test]
    fn marker_payload_never_breaks_commonmark_comments_or_json() {
        let findings = vec![occurrence(
            Some("--sev"),
            Some("-path --foo"),
            Some("--claim with --dashes"),
        )];
        let p = recorded(publication(PublicationVerdict::Findings, 1), &findings);
        let body = artifact_body(&p, &findings);
        let marker_line = body
            .lines()
            .find(|line| line.starts_with("<!-- shadow-review "))
            .expect("finding marker");
        let payload = marker_line
            .strip_prefix("<!-- shadow-review ")
            .and_then(|rest| rest.strip_suffix(" -->"))
            .expect("marker envelope");
        // CommonMark does not accept an HTML comment whose content
        // contains `--`; the marker payload must never carry one.
        assert!(!payload.contains("--"), "payload: {payload}");
        assert!(
            !payload.contains(['<', '>', '@']),
            "unescaped marker syntax: {payload}"
        );
        let markers = finding_markers(&body);
        assert_eq!(markers.len(), 1);
        assert_eq!(markers[0]["category"], "--sev");
        assert_eq!(markers[0]["claim"], "--claim with --dashes");
        assert!(markers[0].get("path").is_none());
        assert!(markers[0].get("line").is_none());
    }

    #[test]
    fn expanding_marker_fields_never_suppress_the_first_finding() {
        let p = publication(PublicationVerdict::Findings, 1);
        for expanding in [
            "@".repeat(500),
            "\"".repeat(500),
            "\\".repeat(500),
            "-".repeat(500),
            "あ".repeat(500),
        ] {
            let anchored = format!("{expanding}:12");
            let findings = vec![occurrence(
                Some(&expanding),
                Some(&anchored),
                Some(&expanding),
            )];
            let rendered = render_findings(&p, &findings);
            assert!(combined_findings_len(&rendered) <= MAX_FINDINGS_BLOCK_BYTES);
            let text = rendered_text(&p, &findings);
            let markers = finding_markers(&text);
            assert_eq!(markers.len(), 1, "first finding suppressed: {text}");
            assert!(!text.contains("more finding(s)"), "{text}");
            assert_eq!(rendered.inline_comments.len(), 0);
            assert!(
                markers[0].get("path").is_none(),
                "overlong path must drop: {text}"
            );
            assert!(
                markers[0].get("line").is_none(),
                "overlong path must drop line: {text}"
            );
            for field in ["category", "claim"] {
                let value = markers[0][field].as_str().expect("string marker field");
                assert!(value.ends_with('…'), "{field} not truncated: {value}");
                assert!(
                    value.chars().count() < MAX_FINDING_FIELD_CHARS,
                    "{field} kept too much of the expanding value"
                );
            }
        }
    }

    #[test]
    fn expanding_marker_fields_with_multiple_findings_list_the_first_and_exact_note() {
        let total = MAX_LISTED_FINDINGS;
        let p = publication(PublicationVerdict::Findings, total as u32);
        for expanding in [
            "@".repeat(500),
            "\"".repeat(500),
            "\\".repeat(500),
            "-".repeat(500),
            "あ".repeat(500),
        ] {
            let mut findings = vec![occurrence(
                Some(&expanding),
                Some(&expanding),
                Some(&expanding),
            )];
            findings.extend((1..total).map(|i| {
                occurrence(
                    Some("low"),
                    Some(&format!("file:{i}")),
                    Some(&format!("issue {i}")),
                )
            }));
            let rendered = render_findings(&p, &findings);
            assert!(combined_findings_len(&rendered) <= MAX_FINDINGS_BLOCK_BYTES);
            let body = artifact_render(&p, &findings).0;
            let markers = rendered_markers(&p, &findings);
            let listed = markers.len();
            assert!(listed >= 1, "first finding suppressed");
            assert!(listed < total, "expected omission note");
            let expected_note = format!(
                "… and {} more finding(s) (see taisan store)",
                total - listed
            );
            assert!(body.contains(&expected_note), "{body}");
        }
    }

    #[test]
    fn marker_field_bounds_hold_on_the_emitted_json_bytes() {
        let p = publication(PublicationVerdict::Findings, 1);
        let long = "@\"\\-&<".repeat(200);
        let findings = vec![occurrence(Some(&long), Some("src/a.rs:12"), Some(&long))];
        let (body, inline) = artifact_render(&p, &findings);
        assert_eq!(inline.len(), 1, "anchored finding must be inline");
        let marker_line = inline[0]
            .body
            .lines()
            .find(|line| line.starts_with("<!-- shadow-review "))
            .expect("finding marker");
        assert!(finding_markers(&body).is_empty());
        for field in ["category", "claim", "path"] {
            let raw = raw_marker_field(marker_line, field);
            assert!(
                raw.len() <= MAX_MARKER_FIELD_BYTES,
                "{field} emitted {} bytes (> {MAX_MARKER_FIELD_BYTES}): {raw}",
                raw.len()
            );
        }
        for field in ["finding_key", "head_sha", "content_sha256"] {
            let raw = raw_marker_field(marker_line, field);
            assert!(
                raw.len() <= MAX_MARKER_FIELD_BYTES,
                "{field} emitted {} bytes (> {MAX_MARKER_FIELD_BYTES}): {raw}",
                raw.len()
            );
        }
    }

    #[test]
    fn finding_marker_path_keeps_exact_safe_anchors_and_rejects_unsafe_text() {
        let findings = vec![
            occurrence(
                Some("bug"),
                Some("src/issue_901_agent.rs:12"),
                Some("ordinary path"),
            ),
            occurrence(Some("bug"), Some("evil<b>@victim:12"), Some("markup path")),
            occurrence(
                Some("bug"),
                Some("https://evil.example:7"),
                Some("link path"),
            ),
            occurrence(Some("bug"), Some("docs/www.example.md:3"), Some("www path")),
            occurrence(Some("bug"), Some("notes/_draft_.md:4"), Some("em path")),
            occurrence(Some("bug"), Some("/abs/file.rs:1"), Some("absolute path")),
            occurrence(Some("bug"), Some("../../outside.rs:1"), Some("traversal")),
            occurrence(Some("bug"), Some("src//./a.rs:1"), Some("empty dot")),
            occurrence(Some("bug"), Some("src/../a.rs:1"), Some("dot dot")),
        ];
        let p = recorded(publication(PublicationVerdict::Findings, 9), &findings);
        let (body, inline) = artifact_render(&p, &findings);
        assert_eq!(inline.len(), 1);
        assert_eq!(
            (inline[0].path.as_str(), inline[0].line),
            ("src/issue_901_agent.rs", 12)
        );
        let mut markers = finding_markers(&inline[0].body);
        markers.extend(finding_markers(&body));
        assert_eq!(markers.len(), 9);
        assert_eq!(markers[0]["path"], "src/issue_901_agent.rs");
        assert_eq!(markers[0]["line"], 12);
        for marker in &markers[1..] {
            assert!(
                marker.get("path").is_none(),
                "unsafe path must drop: {marker}"
            );
            assert!(
                marker.get("line").is_none(),
                "line must drop with path: {marker}"
            );
        }
        for marker in &markers {
            if let Some(path) = marker["path"].as_str() {
                assert!(!path.contains('\\'), "path corrupted: {marker}");
                assert!(!path.contains('\u{200B}'), "path corrupted: {marker}");
                assert!(!path.contains("&lt;"), "path corrupted: {marker}");
            }
        }
    }

    #[test]
    fn an_overlong_anchor_path_is_omitted_instead_of_truncated() {
        let p = publication(PublicationVerdict::Findings, 3);
        let long_path = format!("{}.rs:42", "a".repeat(300));
        let escaping_path = format!("{}.rs:7", "-".repeat(40));
        let exact_path = format!("{}.rs:9", "b".repeat(150));
        let findings = vec![
            occurrence(Some("bug"), Some(&long_path), Some("long path")),
            occurrence(Some("bug"), Some(&escaping_path), Some("escaping path")),
            occurrence(Some("bug"), Some(&exact_path), Some("exact path")),
        ];
        let p = recorded(p, &findings);
        let (body, inline) = artifact_render(&p, &findings);
        assert_eq!(inline.len(), 1, "only the exact safe anchor is inline");
        let expected_path = format!("{}.rs", "b".repeat(150));
        assert_eq!(inline[0].path, expected_path);
        assert_eq!(inline[0].line, 9);
        let mut markers = finding_markers(&body);
        markers.extend(finding_markers(&inline[0].body));
        assert_eq!(markers.len(), 3);
        for marker in &markers[..2] {
            assert!(
                marker.get("path").is_none(),
                "overlong/escaping path must be omitted: {marker}"
            );
            assert!(
                marker.get("line").is_none(),
                "line must drop with path: {marker}"
            );
        }
        assert_eq!(markers[2]["path"], expected_path.as_str());
        assert_eq!(markers[2]["line"], 9);
        for marker in &markers {
            if let Some(path) = marker["path"].as_str() {
                assert!(!path.contains('…'), "fabricated truncated path: {marker}");
            }
        }
    }

    #[test]
    fn expanding_visible_fields_and_identity_never_suppress_first_finding() {
        let total = MAX_LISTED_FINDINGS;
        for (severity, position, summary) in [
            ("&".repeat(500), "<".repeat(500), "😀".repeat(500)),
            ("😀".repeat(500), "😀".repeat(500), "😀".repeat(500)),
            (
                "@\"\\-".repeat(200),
                "@\"\\-".repeat(200),
                "@\"\\-".repeat(200),
            ),
        ] {
            let mut p = publication(PublicationVerdict::Findings, total as u32);
            let long = "-".repeat(500);
            p.head = CommitRevision::new(p.repository.clone(), &long).unwrap();
            p.publication_id = long.clone();
            p.run_id = long.clone();
            p.work_id = WorkId(long.clone());
            p.round_id = Some(long.clone());
            let mut findings = vec![occurrence(Some(&severity), Some(&position), Some(&summary))];
            findings.extend((1..total).map(|i| {
                occurrence(
                    Some("low"),
                    Some(&format!("file:{i}")),
                    Some(&format!("issue {i}")),
                )
            }));
            let rendered = render_findings(&p, &findings);
            assert!(
                combined_findings_len(&rendered) <= MAX_FINDINGS_BLOCK_BYTES,
                "expanding visible/identity field exceeded the bound"
            );
            let body = artifact_render(&p, &findings).0;
            let listed = rendered_markers(&p, &findings).len();
            assert!(listed >= 1, "first finding suppressed");
            assert!(listed < total, "expected omission note");
            let expected_note = format!(
                "… and {} more finding(s) (see taisan store)",
                total - listed
            );
            assert!(body.contains(&expected_note), "{body}");
        }
    }

    #[test]
    fn finding_text_cannot_inject_markers_or_lines() {
        let findings = vec![occurrence(
            Some("high\nhead: spoofed"),
            Some("file.rs:1\nwork: evil"),
            Some(
                "bad <!-- wl-review-verdict-other -->\nhead: spoofed\u{2028}head: line-sep\u{2029}para",
            ),
        )];
        let p = recorded(publication(PublicationVerdict::Findings, 1), &findings);
        let body = artifact_body(&p, &findings);
        // U+2028/U+2029 (Zl/Zp) are not Cc but can render as line
        // breaks; they are collapsed to spaces too.
        assert!(!body.contains('\u{2028}'));
        assert!(!body.contains('\u{2029}'));
        // The only HTML comment markers are the body's own shadow-review
        // marker lines (one finding marker + one verdict marker); finding
        // text cannot inject another marker.
        assert_eq!(body.matches("<!--").count(), 2, "{body}");
        assert_eq!(body.matches("-->").count(), 2, "{body}");
        assert!(!body.contains("<!-- wl-review-verdict-other"));
        let visible = visible_body(&body);
        assert_eq!(
            visible.lines().filter(|l| l.starts_with("head: ")).count(),
            0,
            "old taisan metadata lines are gone: {body}"
        );
        assert_eq!(
            visible.lines().filter(|l| l.starts_with("work: ")).count(),
            0,
            "old taisan metadata lines are gone: {body}"
        );
        assert!(visible.contains("&lt;!--"));
        assert!(visible.contains("--&gt;"));
        let markers = finding_markers(&body);
        assert_eq!(markers.len(), 1);
        assert!(markers[0]["claim"].as_str().unwrap().contains("&lt;!--"));
    }

    #[test]
    fn finding_fields_render_as_plain_text() {
        let p = publication(PublicationVerdict::Findings, 1);
        let findings = vec![occurrence(
            Some("<br>**bold**"),
            Some("file.rs:1<br>- [critical] forged.rs:9: fake"),
            Some("x <br> <details>spoof</details> [l](https://evil) `code` **s** _e_ ~~t~~ \\*esc"),
        )];
        let p = recorded(p, &findings);
        let body = artifact_body(&p, &findings);
        let visible = visible_body(&body);
        // Inline HTML can fabricate rendered line breaks or elements —
        // every HTML metacharacter is entity-escaped outside the fixed
        // marker envelopes.
        assert!(!visible.contains('<'));
        assert!(!visible.contains('>'));
        assert!(visible.contains("&lt;br&gt;"));
        assert!(visible.contains("&lt;details&gt;spoof&lt;/details&gt;"));
        // GFM inline constructs are backslash-escaped so markup renders
        // as literal text instead of active formatting.
        assert!(visible.contains("\\[l\\](https:\u{200B}//evil)"));
        assert!(visible.contains("\\`code\\`"));
        assert!(visible.contains("\\*\\*s\\*\\*"));
        assert!(visible.contains("\\_e\\_"));
        assert!(visible.contains("\\~\\~t\\~\\~"));
        assert!(visible.contains("\\\\\\*esc"));
        // A field-authored entity decodes nothing: '&' escapes first.
        let findings = vec![occurrence(None, None, Some("&lt;br&gt; &amp; &#10;"))];
        let body = artifact_body(&p, &findings);
        let visible = visible_body(&body);
        assert!(visible.contains("&amp;lt;br&amp;gt; &amp;amp; &amp;#\u{200B}10;"));
        // Bidi overrides and invisible format characters can reorder or
        // hide rendered text; they collapse to spaces like Cc — the
        // Khmer inherent vowels U+17B4/U+17B5 are Cf too (Unicode 16).
        let findings = vec![occurrence(
            None,
            None,
            Some(
                "safe\u{202E}forged\u{202C}text\u{200B}hid\u{FEFF}den\u{00AD}kh\u{17B4}m\u{17B5}er",
            ),
        )];
        let body = artifact_body(&p, &findings);
        let visible = visible_body(&body);
        assert!(visible.contains(
            "🔍 **unspecified** — safe forged text hid den kh m er\n\nevidence: (no position)"
        ));
    }

    #[test]
    fn finding_text_cannot_autolink_or_mention() {
        let findings = vec![occurrence(
            Some("high"),
            Some("see https://evil.example/x and www.evil.example"),
            Some(
                "ping @victim and a@b.com; ref #123 GH-45 gh-89 Gh-12 x/y#67 WWW.evil.example; also 10.0.0.1 x:y",
            ),
        )];
        let p = recorded(publication(PublicationVerdict::Findings, 1), &findings);
        let body = artifact_body(&p, &findings);
        // GitHub resolves autolinks/mentions on the rendered text, so
        // escapes are useless against them; a zero-width space at the
        // trigger point keeps the visible text while breaking the match.
        assert!(!body.contains("://"));
        assert!(!body.contains("www."));
        assert!(!body.contains("@victim"));
        assert!(!body.contains("a@b"));
        assert!(!body.contains("#123"));
        assert!(!body.contains("GH-45"));
        assert!(!body.contains("gh-89"));
        assert!(!body.contains("Gh-12"));
        assert!(!body.contains("WWW."));
        assert!(!body.contains("#67"));
        let visible = visible_body(&body);
        assert!(visible.contains("https:\u{200B}//evil.example/x"));
        assert!(visible.contains("www\u{200B}.evil.example"));
        assert!(visible.contains("@\u{200B}victim"));
        assert!(visible.contains("a@\u{200B}b.com"));
        assert!(visible.contains("#\u{200B}123"));
        assert!(visible.contains("GH-\u{200B}45"));
        assert!(visible.contains("gh-\u{200B}89"));
        assert!(visible.contains("Gh-\u{200B}12"));
        assert!(visible.contains("WWW\u{200B}.evil.example"));
        assert!(visible.contains("x/y#\u{200B}67"));
        // Non-trigger uses stay literal: no ZWSP inserted where no
        // autolink/mention pattern can form.
        assert!(visible.contains("10.0.0.1 x:y"));
    }

    #[test]
    fn fields_that_sanitize_to_empty_fall_back_to_placeholders() {
        // Fields holding only control/format characters carry no
        // renderable content, so the documented placeholders apply.
        let findings = vec![occurrence(
            Some("\u{202E}\u{200B}"),
            Some("\u{0007}"),
            Some("\u{FEFF}\u{00AD}"),
        )];
        let p = recorded(publication(PublicationVerdict::Findings, 1), &findings);
        let body = artifact_body(&p, &findings);
        let visible = visible_body(&body);
        assert!(visible.contains("🔍 **unspecified** — (no summary)\n\nevidence: (no position)"));
        assert!(!visible.contains("- [] "));
        assert!(!visible.contains(": \n") && !visible.ends_with(": "));
        let markers = finding_markers(&body);
        assert_eq!(markers.len(), 1);
        assert_eq!(markers[0]["category"], "unspecified");
        assert_eq!(markers[0]["claim"], "(no summary)");
        assert!(markers[0].get("path").is_none());
        assert!(markers[0].get("line").is_none());
        assert_eq!(
            markers[0]["content_sha256"],
            "5fd0520d0fcb88b58276618710f187730a1a26e34a25bbd9fde339349066770f"
        );
    }

    #[test]
    fn severities_do_not_form_task_list_items() {
        let p = publication(PublicationVerdict::Findings, 2);
        let findings = vec![
            occurrence(Some("x"), Some("a.rs:1"), Some("lower severity")),
            occurrence(Some("X"), Some("b.rs:2"), Some("upper severity")),
        ];
        let p = recorded(p, &findings);
        let body = rendered_text(&p, &findings);
        let visible = visible_body(&body);
        // The shadow-review shape uses bold text, never a `- [ ]`
        // wrapper, so no severity shape can compose a GFM task-list
        // marker.
        assert!(!visible.contains("[x]"));
        assert!(!visible.contains("[X]"));
        assert!(!visible.contains("[ ]"));
        assert!(visible.contains("🔍 **x** — lower severity\n\nevidence: a.rs:1"));
        assert!(visible.contains("🔍 **X** — upper severity\n\nevidence: b.rs:2"));

        for severity in ["x] foo", "x]", "x] ", "X] foo"] {
            let p = publication(PublicationVerdict::Findings, 1);
            let findings = vec![occurrence(Some(severity), Some("a.rs:1"), Some("s"))];
            let body = rendered_text(&p, &findings);
            let visible = visible_body(&body);
            assert!(!visible.contains("[x]"), "{visible}");
            assert!(!visible.contains("[X]"), "{visible}");
            assert!(!visible.contains("[ ]"), "{visible}");
        }
        let p = publication(PublicationVerdict::Findings, 1);
        let findings = vec![occurrence(Some("x] foo"), Some("a.rs:1"), Some("s"))];
        let body = rendered_text(&p, &findings);
        assert!(visible_body(&body).contains("🔍 **x\\] foo** — s\n\nevidence: a.rs:1"));
    }

    #[test]
    fn a_colon_leading_position_cannot_form_a_link_reference_definition() {
        let unescaped = |body: &str, needle: &str| {
            body.match_indices(needle)
                .any(|(i, _)| !body[..i].ends_with('\\'))
        };
        let p = publication(PublicationVerdict::Findings, 2);
        let findings = vec![
            occurrence(Some("bug"), Some(": evil.example"), None),
            occurrence(Some("bug"), Some("a.rs:1"), Some("real finding")),
        ];
        let p = recorded(p, &findings);
        let body = rendered_text(&p, &findings);
        let visible = visible_body(&body);
        // No wrapper close bracket is adjacent to a colon, so no
        // finding line can parse as a GFM link reference definition
        // `[label]: destination "title"`.
        assert!(!unescaped(&visible, "]:"), "{visible}");
        assert!(!unescaped(&visible, "] :"), "{visible}");
        assert!(
            visible.contains("🔴 **bug** — (no summary)\n\nevidence: : evil.example"),
            "{visible}"
        );
        assert!(
            visible.contains("🔴 **bug** — real finding\n\nevidence: a.rs:1"),
            "{visible}"
        );

        let p = publication(PublicationVerdict::Findings, 1);
        let findings = vec![occurrence(Some("bug"), Some("end]"), Some("x]: y"))];
        let p = recorded(p, &findings);
        let body = rendered_text(&p, &findings);
        let visible = visible_body(&body);
        assert!(
            visible.contains("🔴 **bug** — x\\]: y\n\nevidence: end\\]"),
            "{visible}"
        );
        assert!(!unescaped(&visible, "]:"), "{visible}");
        assert!(!unescaped(&visible, "] :"), "{visible}");
    }

    #[test]
    fn pass_and_inconclusive_bodies_use_the_shadow_review_marker() {
        let pass = publication(PublicationVerdict::Pass, 0);
        let body = artifact_body(&pass, &[]);
        assert!(body.starts_with(SHADOW_REVIEW_HEADER));
        assert!(
            body.contains(
                "✅ clean — reviewed `head-1`, no findings, all threads resolved\n\
                 verdict `aaaaaaaaaaaa` on `head-1` — no findings.\n\
                 ✅ No new findings — every detected candidate was already reported or withheld as inconclusive.\n\
                 reconciled: 0 still-open · 0 regressed · 0 verified-fixed · 0 kept-open · 0 already-reported.\n\n\
                 snapshot `live-local-repo-pr-1` · snapshot_sha256 `bbbbbbbbbbbbbbbb`"
            ),
            "{body}"
        );
        assert!(
            !body.contains("inconclusive withheld")
                && !body.contains("withheld from inline output"),
            "zero withheld must not render a withheld line: {body}"
        );
        for old_line in [
            "review verdict:",
            "\nhead: ",
            "\nrun: ",
            "\nwork: ",
            "\nround: ",
        ] {
            assert!(
                !body.contains(old_line),
                "old metadata line {old_line:?}: {body}"
            );
        }
        let markers = shadow_markers(&body);
        assert_eq!(markers.len(), 1);
        assert_eq!(markers[0]["verdict_sha256"], "a".repeat(64));
        assert_eq!(markers[0]["snapshot_sha256"], "b".repeat(64));
        let pass_keys: Vec<&str> = markers[0]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(pass_keys, vec!["snapshot_sha256", "verdict_sha256"]);
        assert!(markers[0].get("finding_key").is_none());
        assert_eq!(body, artifact_body(&pass, &[]));
        // Even if findings were handed in, a pass verdict carries no block.
        assert_eq!(
            artifact_body(&pass, &[occurrence(Some("high"), Some("p"), Some("s"))]),
            body
        );
        let inconclusive = publication(PublicationVerdict::Inconclusive, 0);
        let body = artifact_body(&inconclusive, &[]);
        assert!(body.starts_with(SHADOW_REVIEW_HEADER));
        assert!(body.contains(
            "⚠️ inconclusive verdict — no completed review verdict covers this head\n\
             verdict `aaaaaaaaaaaa` on `head-1` — no findings.\n\
             reconciled: 0 still-open · 0 regressed · 0 verified-fixed · 0 kept-open · 0 already-reported."
        ));
        assert!(
            !body.contains("inconclusive withheld")
                && !body.contains("withheld from inline output"),
            "zero withheld must not render a withheld line: {body}"
        );
        assert!(
            !body.contains("No new findings"),
            "a non-completed verdict never prints the no-new-findings line: {body}"
        );
        let markers = shadow_markers(&body);
        assert_eq!(markers.len(), 1);
        assert_eq!(markers[0]["verdict_sha256"], "a".repeat(64));
        assert_eq!(markers[0]["snapshot_sha256"], "b".repeat(64));
        let inconclusive_keys: Vec<&str> = markers[0]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            inconclusive_keys,
            vec![
                "head_sha",
                "snapshot_sha256",
                "verdict_result",
                "verdict_sha256"
            ]
        );
        assert_eq!(markers[0]["head_sha"], "head-1");
        assert_eq!(markers[0]["verdict_result"], "inconclusive");
        assert!(markers[0].get("finding_key").is_none());
        // A findings verdict handed an empty occurrence list still
        // carries a comment-level marker with no finding_key and counts
        // its unspecified remainder.
        let mut empty_findings = publication(PublicationVerdict::Findings, 3);
        empty_findings.category_counts = category_counts_for(&[], 3);
        let body = artifact_body(&empty_findings, &[]);
        assert!(body.contains("verdict `aaaaaaaaaaaa` on `head-1` — 🔍 unspecified×3."));
        let markers = shadow_markers(&body);
        assert_eq!(markers.len(), 1);
        assert_eq!(markers[0]["verdict_sha256"], "a".repeat(64));
        assert_eq!(markers[0]["snapshot_sha256"], "b".repeat(64));
        assert_eq!(
            markers[0].as_object().unwrap().len(),
            2,
            "a non-degraded findings verdict carries only shas: {markers:?}"
        );
        assert!(markers[0].get("finding_key").is_none());
    }

    #[test]
    fn summary_body_uses_recorded_counts_dispositions_and_order() {
        let findings = vec![
            occurrence(Some("bug"), Some("a.rs:1"), Some("first bug")),
            occurrence(Some("docs"), Some("b.rs:2"), Some("docs gap")),
            with_disposition(
                occurrence(Some("bug"), Some("c.rs:3"), Some("third")),
                FindingDecidability::Inconclusive,
            ),
        ];
        let p = recorded(publication(PublicationVerdict::Findings, 3), &findings);
        assert_eq!(
            p.category_counts,
            vec![
                CategoryCount {
                    category: "bug".into(),
                    count: 2
                },
                CategoryCount {
                    category: "docs".into(),
                    count: 1
                },
            ]
        );
        assert_eq!(
            p.reconciled_counts,
            ReconciledCounts {
                inconclusive_withheld: 1,
                ..ReconciledCounts::default()
            }
        );
        let (body, inline) = artifact_render(&p, &findings);
        let visible = visible_body(&body);
        let state = visible
            .find("🔍 3 finding(s) posted — converge loop running")
            .expect("state line");
        let verdict = visible
            .find("verdict `aaaaaaaaaaaa` on `head-1` — 🔴 bug×2  🔵 docs×1.")
            .expect("verdict line");
        let reconciled = visible
            .find(
                "reconciled: 0 still-open · 0 regressed · 0 verified-fixed · 0 kept-open · 0 already-reported.",
            )
            .expect("reconciled line");
        let withheld = visible
            .find("1 inconclusive candidate(s) withheld from inline output.")
            .expect("withheld optional line");
        let snapshot = visible
            .find("snapshot `live-local-repo-pr-1` · snapshot_sha256 `bbbbbbbbbbbbbbbb`")
            .expect("snapshot line");
        assert!(state < verdict);
        assert!(verdict < reconciled);
        assert!(reconciled < withheld);
        assert!(withheld < snapshot);
        // All three findings are anchored inline comments and are not
        // duplicated in the summary body.
        assert_eq!(inline.len(), 3);
        assert!(inline[0].body.contains("🔴 **bug** — first bug"));
        assert!(inline[1].body.contains("🔵 **docs** — docs gap"));
        assert!(inline[2].body.contains("🔴 **bug** — third"));
        assert!(!visible.contains("first bug"));
        assert!(!visible.contains("docs gap"));
        assert!(!visible.contains("Findings without a resolvable inline anchor:"));
        let markers = shadow_markers(&body);
        assert_eq!(
            markers.len(),
            1,
            "summary body carries only the verdict marker"
        );
        assert_eq!(finding_markers(&body).len(), 0);
        let verdict_marker = markers.last().unwrap();
        assert_eq!(verdict_marker["verdict_sha256"], "a".repeat(64));
        assert_eq!(verdict_marker["snapshot_sha256"], "b".repeat(64));
        assert_eq!(rendered_markers(&p, &findings).len(), 3);
        // The withheld optional line follows the reconciled recap and
        // precedes the snapshot line; the reconciled line names the
        // five hermes counts in the documented order.
        assert_eq!((body, inline), artifact_render(&p, &findings));
    }

    #[test]
    fn snapshot_identity_uses_hermes_live_form_and_keeps_target_digest() {
        let repo = RepositoryRef::new(
            HostInstanceId::trusted("github.com"),
            RepositoryId::trusted("shimpeiws/hermes-setup"),
        );
        let change = ChangeRequestRef {
            repository: repo.clone(),
            change_request: ChangeRequestId::trusted("PR_kwDOignored"),
            display_number: Some(879),
        };
        let head = CommitRevision::new(repo.clone(), "bfc0830a2ff4").unwrap();
        let target = DiffTarget {
            change: change.clone(),
            head: head.clone(),
            base: Some(CommitRevision::new(repo.clone(), "base-1").unwrap()),
            target_revision: None,
        };
        let (id, digest) = review_snapshot(&target);
        assert_eq!(id, "live-shimpeiws-hermes-setup-pr-879");
        assert_eq!(digest.len(), 64);
        // A head move changes the content digest but not the live PR
        // snapshot identity, matching hermes' snapshot_id vs bundle hash.
        let moved = DiffTarget {
            head: CommitRevision::new(repo.clone(), "bfc0830a2ff5").unwrap(),
            ..target.clone()
        };
        let (moved_id, moved_digest) = review_snapshot(&moved);
        assert_eq!(moved_id, id);
        assert_ne!(moved_digest, digest);
        // With no display number the sanitized opaque change id stands in.
        let fallback_repo = RepositoryRef::new(
            HostInstanceId::trusted("github.com"),
            RepositoryId::trusted("owner/r_e/p_o"),
        );
        let fallback = DiffTarget {
            change: ChangeRequestRef {
                repository: fallback_repo.clone(),
                change_request: ChangeRequestId::trusted("cr:99/x"),
                display_number: None,
            },
            head: CommitRevision::new(fallback_repo, "head-1").unwrap(),
            base: None,
            target_revision: None,
        };
        assert_eq!(
            review_snapshot(&fallback).0,
            "live-owner-r-e-p-o-pr-cr-99-x"
        );
        // The hermes live form keeps dots and letter case in the
        // repository id, and the code-span renderer preserves both.
        let dotted_repo = RepositoryRef::new(
            HostInstanceId::trusted("github.com"),
            RepositoryId::trusted("Owner/My.Repo"),
        );
        let dotted = DiffTarget {
            change: ChangeRequestRef {
                repository: dotted_repo.clone(),
                change_request: ChangeRequestId::trusted("PR_1"),
                display_number: Some(12),
            },
            head: CommitRevision::new(dotted_repo, "head-1").unwrap(),
            base: None,
            target_revision: None,
        };
        let (dotted_id, _) = review_snapshot(&dotted);
        assert_eq!(dotted_id, "live-Owner-My.Repo-pr-12");
        let mut p = publication(PublicationVerdict::Pass, 0);
        p.snapshot_id = dotted_id;
        let body = artifact_body(&p, &[]);
        assert!(
            body.contains("snapshot `live-Owner-My.Repo-pr-12` · snapshot_sha256 `"),
            "the rendered snapshot line keeps dots and letter case: {body}"
        );
        // The digest binds identity (repository + change_request), not
        // the presentation-only display number: the same change/head
        // with the number omitted hashes identically while the visible
        // id falls back to the opaque spelling.
        let unnumbered = DiffTarget {
            change: ChangeRequestRef {
                display_number: None,
                ..target.change.clone()
            },
            ..target.clone()
        };
        let (unnumbered_id, unnumbered_digest) = review_snapshot(&unnumbered);
        assert_eq!(unnumbered_digest, digest);
        assert_eq!(
            unnumbered_id,
            "live-shimpeiws-hermes-setup-pr-PR-kwDOignored"
        );
    }

    #[test]
    fn snapshot_line_sanitizes_and_bounds_legacy_snapshot_id() {
        let mut p = publication(PublicationVerdict::Pass, 0);
        p.snapshot_id = format!("review-snapshot-`evil`\n{}", "a".repeat(200));
        let body = artifact_body(&p, &[]);
        let snapshot_line = body
            .lines()
            .find(|line| line.starts_with("snapshot `"))
            .expect("snapshot line");
        let rendered_id = snapshot_line.split('`').nth(1).expect("snapshot code span");
        assert!(
            rendered_id.starts_with("review-snapshot-?evil?"),
            "{snapshot_line}"
        );
        assert!(
            rendered_id.chars().count() <= MAX_SNAPSHOT_ID_CHARS,
            "{snapshot_line}"
        );
        assert!(!rendered_id.contains('\n'), "{snapshot_line}");
        assert!(!body.contains("`evil`"));
    }

    #[test]
    fn snapshot_line_keeps_full_hermes_live_id_for_long_repository() {
        let owner = "a".repeat(39);
        let name = "b".repeat(100);
        let repo = RepositoryRef::new(
            HostInstanceId::trusted("github.com"),
            RepositoryId::trusted(format!("{owner}/{name}")),
        );
        let change = ChangeRequestRef {
            repository: repo.clone(),
            change_request: ChangeRequestId::trusted("PR_kwDOLong"),
            display_number: Some(123456),
        };
        let target = DiffTarget {
            change,
            head: CommitRevision::new(repo, "head-1").unwrap(),
            base: None,
            target_revision: None,
        };
        let (id, _) = review_snapshot(&target);
        assert_eq!(id, format!("live-{owner}-{name}-pr-123456"));
        assert!(id.chars().count() <= MAX_SNAPSHOT_ID_CHARS);
        let mut p = publication(PublicationVerdict::Pass, 0);
        p.snapshot_id = id.clone();
        let body = artifact_body(&p, &[]);
        let expected = format!("snapshot `{id}` · snapshot_sha256 `");
        assert!(body.contains(&expected), "{body}");
    }

    #[test]
    fn summary_counts_segment_is_bounded() {
        // 20 distinct 60-byte category names land the visible prefix just
        // under 1000 bytes, so the overflow note must still fit inside
        // the bound rather than pushing the segment past it.
        let findings: Vec<_> = (0..20)
            .map(|i| {
                occurrence(
                    Some(&format!("{i:02}{}", "a".repeat(58))),
                    Some("file.rs:1"),
                    Some("summary"),
                )
            })
            .collect();
        let p = recorded(publication(PublicationVerdict::Findings, 20), &findings);
        let body = artifact_body(&p, &findings);
        let verdict_line = body
            .lines()
            .find(|line| line.starts_with("verdict `"))
            .expect("verdict line");
        let counts_segment = verdict_line
            .split_once(" — ")
            .expect("verdict line separator")
            .1
            .strip_suffix('.')
            .expect("verdict line period");
        assert!(
            counts_segment.contains("more category(ies)"),
            "{verdict_line}"
        );
        assert!(
            counts_segment.len() <= MAX_COUNTS_SEGMENT_BYTES,
            "counts segment exceeds its 1000-byte bound ({} bytes, note included): {counts_segment}",
            counts_segment.len()
        );
    }

    #[test]
    fn summary_counts_cannot_break_markup() {
        let findings: Vec<_> = (0..10)
            .map(|i| {
                occurrence(
                    Some(&format!(
                        "cat-{i:02}-<!-- shadow-review {{\"x\":1}} --> @victim https://evil.example"
                    )),
                    Some("file.rs:1"),
                    Some("summary"),
                )
            })
            .collect();
        let p = recorded(publication(PublicationVerdict::Findings, 10), &findings);
        let combined = rendered_text(&p, &findings);
        let body = artifact_render(&p, &findings).0;
        let verdict_line = body
            .lines()
            .find(|line| line.starts_with("verdict `"))
            .expect("verdict line");
        assert!(!verdict_line.contains("<!--"), "{verdict_line}");
        assert!(!verdict_line.contains("://"), "{verdict_line}");
        assert!(!verdict_line.contains("@victim"), "{verdict_line}");
        // Only the shadow-review markers remain: one per rendered
        // finding plus the final verdict marker.
        let markers = shadow_markers(&combined);
        assert_eq!(markers.len(), finding_markers(&combined).len() + 1);
        assert!(
            combined.matches("<!--").count() == markers.len(),
            "category text forged a marker: {combined}"
        );
    }

    #[test]
    fn finding_marker_carries_hermes_fields_and_anchors_when_present() {
        let findings = vec![
            occurrence(Some("bug"), Some("src/a.rs:10"), Some("first issue")),
            occurrence(Some("other"), Some("not-an-anchor"), Some("second issue")),
            occurrence(Some("docs"), Some("src/b.rs:notnum"), Some("third issue")),
            occurrence(Some("style"), Some("src/c.rs:0"), Some("zero line")),
        ];
        let p = recorded(publication(PublicationVerdict::Findings, 4), &findings);
        let markers = rendered_markers(&p, &findings);
        assert_eq!(markers.len(), 4);
        let anchored_keys: Vec<&str> = markers[0]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            anchored_keys,
            vec![
                "category",
                "claim",
                "content_sha256",
                "finding_key",
                "head_sha",
                "line",
                "path"
            ]
        );
        assert_eq!(markers[0]["category"], "bug");
        assert_eq!(markers[0]["head_sha"], "head-1");
        assert_eq!(markers[0]["path"], "src/a.rs");
        assert_eq!(markers[0]["line"], 10);
        assert_eq!(markers[0]["claim"], "first issue");
        assert_eq!(markers[0]["finding_key"].as_str().unwrap().len(), 64);
        assert_eq!(markers[0]["content_sha256"].as_str().unwrap().len(), 64);
        for unanchored in &markers[1..] {
            let keys: Vec<&str> = unanchored
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(
                keys,
                vec![
                    "category",
                    "claim",
                    "content_sha256",
                    "finding_key",
                    "head_sha"
                ],
                "unanchored marker: {unanchored}"
            );
        }
    }

    #[test]
    fn verdict_marker_carries_hermes_identity_and_degraded_fields() {
        let pass = publication(PublicationVerdict::Pass, 0);
        let findings = vec![occurrence(Some("bug"), Some("a.rs:1"), Some("issue"))];
        let findings_p = recorded(publication(PublicationVerdict::Findings, 1), &findings);
        for p in [&pass, &findings_p] {
            let markers = shadow_markers(&artifact_body(p, &[]));
            assert_eq!(markers.len(), 1);
            let keys: Vec<&str> = markers[0]
                .as_object()
                .unwrap()
                .keys()
                .map(String::as_str)
                .collect();
            assert_eq!(keys, vec!["snapshot_sha256", "verdict_sha256"]);
            assert_eq!(markers[0]["verdict_sha256"], "a".repeat(64));
            assert_eq!(markers[0]["snapshot_sha256"], "b".repeat(64));
        }
        let mut p = publication(PublicationVerdict::Inconclusive, 0);
        p.head = CommitRevision::new(p.repository.clone(), "degraded-head").unwrap();
        let body = artifact_body(&p, &[]);
        let markers = shadow_markers(&body);
        assert_eq!(markers.len(), 1);
        let keys: Vec<&str> = markers[0]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            keys,
            vec![
                "head_sha",
                "snapshot_sha256",
                "verdict_result",
                "verdict_sha256"
            ]
        );
        assert_eq!(markers[0]["head_sha"], "degraded-head");
        assert_eq!(markers[0]["verdict_result"], "inconclusive");
        assert!(markers[0].get("finding_key").is_none());
    }

    #[test]
    fn finding_entries_use_hermes_category_markers() {
        for (category, icon) in [
            ("bug", "🔴"),
            ("security", "🔴"),
            ("data", "🟡"),
            ("concurrency", "🟡"),
            ("style", "🔵"),
            ("docs", "🔵"),
            ("other", "🔍"),
            ("high", "🔍"),
            ("BUG", "🔍"),
        ] {
            let findings = vec![occurrence(Some(category), Some("a.rs:1"), Some("claim"))];
            let p = recorded(publication(PublicationVerdict::Findings, 1), &findings);
            let body = rendered_text(&p, &findings);
            let visible = visible_body(&body);
            assert!(
                visible.contains(&format!(
                    "{icon} **{category}** — claim\n\nevidence: a.rs:1"
                )),
                "{category}: {visible}"
            );
            assert!(
                visible.contains(&format!("{icon} {category}×1.")),
                "{category}: {visible}"
            );
        }
    }

    #[test]
    fn finding_content_digest_matches_hermes_over_displayed_content() {
        let findings = vec![occurrence(
            Some("bug"),
            Some("src/a.rs:10"),
            Some("first issue"),
        )];
        let p = recorded(publication(PublicationVerdict::Findings, 1), &findings);
        let (body, inline) = artifact_render(&p, &findings);
        assert_eq!(inline.len(), 1);
        let markers = finding_markers(&inline[0].body);
        assert_eq!(markers.len(), 1);
        // sha256('{"claim":"first issue","evidence":["src/a.rs:10"]}')
        // — the worker repo's review-post display-content digest over the
        // displayed claim/evidence.
        assert_eq!(
            markers[0]["content_sha256"],
            "197d025abbc31aa28775fb75250ae928f9e510eadea23f289745d50d9983eadf"
        );
        assert_eq!(body, artifact_render(&p, &findings).0);
        // The digest hashes the displayed values as plain canonical JSON,
        // never the marker's unicode-escaped JSON (where `-` becomes
        // `\u002d` and `<`/`>` become entities in the displayed text).
        let findings = vec![occurrence(
            Some("bug"),
            Some("src/a.rs:10"),
            Some("safe <tag> - claim"),
        )];
        let p = recorded(publication(PublicationVerdict::Findings, 1), &findings);
        let markers = rendered_markers(&p, &findings);
        assert_eq!(markers.len(), 1);
        assert_eq!(
            markers[0]["content_sha256"],
            "22152a8f97541ba3f882532a38ceeea950f08a0cd395c2737a93e5f56ef40255"
        );
    }

    fn displayed_digest(claim: &str, evidence: &str) -> String {
        use sha2::{Digest, Sha256};
        let material = canonical_json(&serde_json::json!({"claim": claim, "evidence": [evidence]}));
        let mut hasher = Sha256::new();
        hasher.update(&material);
        hasher
            .finalize()
            .iter()
            .fold(String::with_capacity(64), |mut s, b| {
                use std::fmt::Write;
                let _ = write!(s, "{b:02x}");
                s
            })
    }

    #[test]
    fn content_digest_covers_displayed_content_not_bounded_marker_claim() {
        // A 250-quote summary truncates to the 200-char visible field
        // (199 quotes + ellipsis); every quote expands to two bytes in
        // the marker JSON, so the 200-byte marker field bound truncates
        // the marker `claim` further. The digest still covers the
        // displayed visible claim/evidence per the worker repo's
        // review-post display-content digest, not the marker-bounded
        // claim.
        let quotes = "\"".repeat(250);
        let findings = vec![occurrence(Some("bug"), Some("src/a.rs:10"), Some(&quotes))];
        let p = recorded(publication(PublicationVerdict::Findings, 1), &findings);
        let body = rendered_text(&p, &findings);
        let markers = rendered_markers(&p, &findings);
        assert_eq!(markers.len(), 1);
        let visible = visible_body(&body);
        let displayed_claim = visible
            .lines()
            .find_map(|line| line.strip_prefix("🔴 **bug** — "))
            .expect("displayed finding claim");
        let evidence = visible
            .lines()
            .find_map(|line| line.strip_prefix("evidence: "))
            .expect("displayed evidence");
        assert_eq!(evidence, "src/a.rs:10");
        assert_eq!(displayed_claim, format!("{}…", "\"".repeat(199)));
        assert_eq!(displayed_claim.chars().count(), 200);
        let marker_claim = markers[0]["claim"].as_str().unwrap();
        assert_ne!(
            marker_claim, displayed_claim,
            "marker claim must be separately bounded while the digest stays over displayed content"
        );
        assert!(marker_claim.ends_with('…'));
        assert!(marker_claim.chars().count() < 200);
        let expected = displayed_digest(displayed_claim, evidence);
        assert_eq!(expected, markers[0]["content_sha256"]);
        assert_ne!(
            displayed_digest(marker_claim, evidence),
            markers[0]["content_sha256"],
            "the digest must not be computed from the bounded marker claim"
        );
        assert_eq!(
            expected,
            "32d0eab649d4c8372f4de09b588a723fa1e61b0eb0c34c4436f07a406d8e5c29"
        );
    }

    #[test]
    fn anchored_findings_render_as_inline_comments_and_unanchored_fold_into_summary() {
        let findings = vec![
            occurrence(Some("bug"), Some("src/a.rs:10"), Some("inline bug")),
            occurrence(Some("style"), None, Some("folded style")),
            occurrence(Some("docs"), Some("docs/b.md:3"), Some("inline docs")),
        ];
        let p = recorded(publication(PublicationVerdict::Findings, 3), &findings);
        let (body, inline) = artifact_render(&p, &findings);
        assert_eq!(inline.len(), 2);
        assert_eq!((inline[0].path.as_str(), inline[0].line), ("src/a.rs", 10));
        assert_eq!((inline[1].path.as_str(), inline[1].line), ("docs/b.md", 3));
        for comment in &inline {
            assert!(comment.body.starts_with(SHADOW_REVIEW_HEADER));
            let markers = finding_markers(&comment.body);
            assert_eq!(markers.len(), 1);
            assert_eq!(markers[0]["path"], comment.path.as_str());
            assert_eq!(markers[0]["line"], comment.line);
        }
        assert!(inline[0].body.contains("🔴 **bug** — inline bug"));
        assert!(inline[1].body.contains("🔵 **docs** — inline docs"));
        let visible = visible_body(&body);
        assert!(visible.contains(SHADOW_UNANCHORED_HEADING));
        assert!(visible.contains("🔵 **style** — folded style"));
        assert!(visible.contains("evidence: (no position)"));
        // The summary never duplicates an inline finding.
        assert!(!visible.contains("inline bug"));
        assert!(!visible.contains("inline docs"));
        assert!(!body.contains("inline bug"));
        assert!(!body.contains("inline docs"));
        let body_findings = finding_markers(&body);
        assert_eq!(body_findings.len(), 1);
        assert_eq!(body_findings[0]["claim"], "folded style");
        assert!(body_findings[0].get("path").is_none());
        // Only the verdict marker remains for the summary's own marker.
        let summary_markers = shadow_markers(&body);
        assert_eq!(summary_markers.len(), 2);
        assert!(summary_markers.last().unwrap().get("finding_key").is_none());
    }

    #[test]
    fn inline_and_folded_findings_preserve_bounds_and_sanitization() {
        // Anchored injection stays inside an inline comment and is
        // sanitized there; an unsafe/overlong anchor folds into the
        // summary instead of becoming a fabricated inline path.
        let adversarial = "@victim https://evil.example <br> **bold** #123 GH-45";
        let long_path = format!("{}.rs:42", "a".repeat(300));
        let findings = vec![
            occurrence(Some("bug"), Some("src/a.rs:12"), Some(adversarial)),
            occurrence(
                Some("security"),
                Some("evil<b>@victim:12"),
                Some("unsafe anchor"),
            ),
            occurrence(Some("docs"), Some(&long_path), Some("overlong anchor")),
        ];
        let p = recorded(publication(PublicationVerdict::Findings, 3), &findings);
        let (body, inline) = artifact_render(&p, &findings);
        assert_eq!(inline.len(), 1, "only the safe anchor is inline");
        assert_eq!(inline[0].path, "src/a.rs");
        assert_eq!(inline[0].line, 12);
        assert!(inline[0].body.contains("&lt;br&gt;"));
        assert!(!inline[0].body.contains("://"));
        assert!(!inline[0].body.contains("@victim"));
        assert!(!inline[0].body.contains("#123"));
        assert!(!inline[0].body.contains("GH-45"));
        assert!(inline[0].body.contains("@\u{200B}victim"));
        let visible = visible_body(&body);
        assert!(visible.contains("Findings without a resolvable inline anchor:"));
        assert!(visible.contains("🔴 **security** — unsafe anchor"));
        assert!(visible.contains("evidence: evil&lt;b&gt;@\u{200B}victim:12"));
        assert!(visible.contains("overlong anchor"));
        assert!(
            finding_markers(&body)
                .iter()
                .all(|m| m.get("path").is_none())
        );

        // Expanding fields across 25 findings keep the count, per-field
        // and combined 4000-byte bounds on both surfaces.
        let huge = "&".repeat(500);
        let mut many = vec![occurrence(Some(&huge), Some("src/a.rs:1"), Some(&huge))];
        many.extend((1..25).map(|i| {
            occurrence(
                Some(&huge),
                Some(&format!("src/file_{i}.rs:{}", i + 1)),
                Some(&huge),
            )
        }));
        let p = recorded(publication(PublicationVerdict::Findings, 25), &many);
        let rendered = render_findings(&p, &many);
        assert!(combined_findings_len(&rendered) <= MAX_FINDINGS_BLOCK_BYTES);
        let listed = rendered.inline_comments.len()
            + rendered
                .summary_block
                .as_ref()
                .map_or(0, |block| finding_markers(block).len());
        assert!(listed > 0 && listed <= MAX_LISTED_FINDINGS);
        assert!(listed < 25, "the byte cap must omit findings");
        let body = artifact_render(&p, &many).0;
        assert!(body.contains(&format!(
            "… and {} more finding(s) (see taisan store)",
            25 - listed
        )));
        for comment in &rendered.inline_comments {
            assert!(!comment.body.contains(&"&".repeat(201)));
            for field in ["category", "claim"] {
                let marker_line = comment
                    .body
                    .lines()
                    .find(|line| line.starts_with("<!-- shadow-review "))
                    .unwrap();
                let raw = raw_marker_field(marker_line, field);
                assert!(raw.len() <= MAX_MARKER_FIELD_BYTES);
            }
        }
    }

    #[test]
    fn inline_comment_digest_and_match_are_order_insensitive() {
        let a = InlineReviewComment {
            path: "src/a.rs".into(),
            line: 10,
            body: "first".into(),
        };
        let b = InlineReviewComment {
            path: "src/b.rs".into(),
            line: 20,
            body: "second".into(),
        };
        assert_eq!(
            review_comments_digest(&[a.clone(), b.clone()]),
            review_comments_digest(&[b.clone(), a.clone()])
        );
        assert!(inline_comments_match(
            &[a.clone(), b.clone()],
            &[b.clone(), a.clone()]
        ));
        let mutated = InlineReviewComment {
            body: "mutated".into(),
            ..a.clone()
        };
        assert!(!inline_comments_match(std::slice::from_ref(&a), &[mutated]));
        assert_ne!(review_comments_digest(&[a]), review_comments_digest(&[b]));
    }

    #[test]
    fn degraded_review_body_folds_inline_findings_before_snapshot_deterministically() {
        let findings = vec![
            occurrence(Some("bug"), Some("src/a.rs:10"), Some("inline bug")),
            occurrence(Some("docs"), Some("docs/b.md:3"), Some("inline docs")),
            occurrence(Some("style"), None, Some("folded style")),
        ];
        let p = recorded(publication(PublicationVerdict::Findings, 3), &findings);
        let (body, inline) = artifact_render(&p, &findings);
        assert_eq!(inline.len(), 2);
        let degraded = degraded_review_body(&body, &inline);
        assert!(degraded.contains(SHADOW_DEGRADED_HEADING));
        assert!(degraded.contains("🔴 **bug** — inline bug"));
        assert!(degraded.contains("🔵 **docs** — inline docs"));
        // The advisory heading appears only once (the summary's own top
        // heading); folded inline entries strip their per-comment header.
        assert_eq!(degraded.matches(SHADOW_REVIEW_HEADER).count(), 1);
        assert!(degraded.contains("folded style"));
        // The degraded section lands before the snapshot line and the
        // verdict marker stays last.
        let section = degraded.find(SHADOW_DEGRADED_HEADING).unwrap();
        let snapshot = degraded.find("\n\nsnapshot `").unwrap();
        assert!(section < snapshot);
        assert!(degraded.ends_with(&body[body.find("\n\nsnapshot `").unwrap()..]));
        assert_eq!(degraded_review_body(&body, &inline), degraded);
        assert!(
            degraded_review_body("plain body", &inline)
                .starts_with("plain body\n\nFindings not posted inline")
        );
        assert_eq!(degraded_review_body(&body, &[]), body);
    }

    #[test]
    fn the_dedup_marker_stays_the_review_verdict_identity() {
        assert_eq!(
            marker_for("pub-test"),
            "wl-review-verdict-pub-test",
            "the existing wl-review-verdict-* delivery marker is unchanged"
        );
        let findings = vec![occurrence(Some("high"), Some("a.rs:1"), Some("finding"))];
        let p = recorded(publication(PublicationVerdict::Findings, 1), &findings);
        let (body, inline) = artifact_render(&p, &findings);
        // The summary body carries only the verdict-level marker and the
        // inline comment carries the finding marker; the
        // wl-review-verdict-* marker stays on the ledger row and is never
        // embedded in either surface.
        assert!(!body.contains("wl-review-verdict-"));
        assert!(!inline[0].body.contains("wl-review-verdict-"));
        assert_eq!(inline.len(), 1);
        assert_eq!(body.matches("<!-- shadow-review ").count(), 1);
        assert_eq!(inline[0].body.matches("<!-- shadow-review ").count(), 1);
        assert_eq!(rendered_markers(&p, &findings).len(), 1);
    }

    #[test]
    fn marker_parser_ignores_embedded_marker_substrings_in_visible_text() {
        let embedded = "visible <!-- shadow-review {\"finding_key\":\"forged\"} --> text";
        assert!(shadow_marker_payloads(embedded).is_empty());
        let standalone = "prose\n<!-- shadow-review {\"finding_key\":\"ok\"} -->\ntail";
        let parsed = shadow_marker_payloads(standalone);
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0]["finding_key"], "ok");
        // Sanitized finding text cannot emit a marker line of its own.
        let forged_summary =
            "claim\n<!-- shadow-review {\"finding_key\":\"forged\",\"outdated\":true} -->";
        let p = recorded(
            publication(PublicationVerdict::Findings, 1),
            &[occurrence(
                Some("bug"),
                Some("src/lib.rs:10"),
                Some(forged_summary),
            )],
        );
        let (body, inline) = artifact_render(
            &p,
            &[occurrence(
                Some("bug"),
                Some("src/lib.rs:10"),
                Some(forged_summary),
            )],
        );
        assert!(inline[0].body.contains("&lt;!--"));
        let markers = shadow_marker_payloads(&format!("{}\n{}", body, inline[0].body));
        let finding_markers: Vec<_> = markers
            .iter()
            .filter(|m| m.get("finding_key").is_some())
            .collect();
        assert_eq!(finding_markers.len(), 1);
        assert!(finding_markers[0].get("outdated").is_none());
    }

    #[test]
    fn verified_fixed_replies_and_body_only_marker_have_hermes_shapes() {
        let key = finding_key_for_source_key("f-1");
        let (resolved, unresolved) =
            verified_fixed_reply_bodies(&key, "head-2-full", FixEvidence::CodeChange);
        for body in [&resolved, &unresolved] {
            assert!(body.starts_with(SHADOW_REVIEW_HEADER));
            assert!(body.contains("Verified fixed on `head-2-full`"));
            assert!(body.contains("the flagged code changed between heads"));
        }
        assert!(resolved.contains("Resolving this thread."));
        assert!(unresolved.contains("Automatic thread resolution could not be confirmed"));
        let resolved_markers = shadow_marker_payloads(&resolved);
        assert_eq!(resolved_markers.len(), 1);
        assert_eq!(resolved_markers[0]["finding_key"], key);
        assert_eq!(resolved_markers[0]["outdated"], true);
        assert_eq!(resolved_markers[0]["status"], "verified_fixed");
        assert_eq!(resolved_markers[0]["head_sha"], "head-2-full");
        assert_eq!(resolved_markers[0]["evidence"], "code_change");
        assert!(resolved_markers[0].get("thread_resolved").is_none());
        let unresolved_markers = shadow_marker_payloads(&unresolved);
        assert_eq!(unresolved_markers[0]["thread_resolved"], false);
        assert!(unresolved.contains("<!-- shadow-review "));
        assert!(!unresolved.contains("-->") || unresolved.matches("-->").count() == 1);

        let region = verified_fixed_reply_bodies(&key, "head-2-full", FixEvidence::RegionChange).0;
        assert!(region.contains("the code around the flagged line changed between heads"));

        let mut p = recorded(publication(PublicationVerdict::Pass, 0), &[]);
        p.reconciled_counts.verified_fixed = 1;
        p.lifecycle.verified_fixed.push(VerifiedFixedTarget {
            finding_key: key.clone(),
            prior_publication_id: "pub-prior".into(),
            prior_head: "head-1".into(),
            path: Some("src/lib.rs".into()),
            line: Some(10),
            inline: false,
            evidence: FixEvidence::RegionChange,
            reply_marker: "wl-review-verified-fixed-test".into(),
            resolved_body: String::new(),
            unresolved_body: String::new(),
        });
        let (body, inline) = artifact_render(&p, &[]);
        assert!(inline.is_empty());
        assert!(body.contains(SHADOW_BODY_ONLY_OUTDATED_HEADING));
        let markers = shadow_marker_payloads(&body);
        let closure = markers
            .iter()
            .find(|marker| {
                marker.get("status").and_then(|v| v.as_str()) == Some("verified_fixed_body_only")
            })
            .expect("body-only closure marker");
        assert_eq!(closure["finding_key"], key);
        assert_eq!(closure["outdated"], true);
        assert_eq!(closure["head_sha"], "head-1");
        assert_eq!(closure["evidence"], "region_change");
        let section = body.find(SHADOW_BODY_ONLY_OUTDATED_HEADING).unwrap();
        let snapshot = body.find("\n\nsnapshot `").unwrap();
        assert!(section < snapshot);
    }
}
