//! Bounded failure-identity extraction and retention for recorded
//! verification output (#913).
//!
//! A verification command's output is untrusted, often-megabyte text.
//! Its tail normally carries the verdict summary (`# fail 2`), while
//! the failing test or lint diagnostic lives earlier. Both consumers —
//! the endpoint verifier's retained evidence and a Worker prompt's
//! evidence excerpt — must keep a bounded failure identity even when
//! the byte budget can only retain the tail. This module owns the
//! single line-classification rule and the bounded excerpt composer so
//! the two sides cannot drift.

use std::collections::BTreeSet;

/// Maximum number of failure identity entries retained from one command
/// output. A rustc diagnostic with its `-->` location is one entry even
/// though the retained excerpt renders it as two adjacent lines.
pub const MAX_FAILURE_IDENTITIES: usize = 16;
/// Per-line character bound — a failing test name or compiler
/// diagnostic is useful as an identity, never as an unbounded echo.
pub const MAX_FAILURE_IDENTITY_CHARS: usize = 240;
/// Separator placed between retained failure identities and the
/// trailing output window so the excerpt is readable and clearly not
/// one contiguous slice of the command output.
pub const RETAINED_EXCERPT_SEPARATOR: &str = "\n...\n";

/// Explicit marker retained when more distinct failure identities exist
/// than the bounded retention can carry. Re-extracting a normalized
/// signature from an excerpt carrying this marker is identity-unknown
/// rather than a silently truncated known subset.
const FAILURE_IDENTITIES_TRUNCATED_MARKER: &str = "[verification failure identities truncated]";
/// Each identity bucket carries at least the normalized extraction cap:
/// a bucket that silently capped below `MAX_FAILURE_IDENTITIES` would
/// make a bounded excerpt look like a smaller known failure set.
const MAX_TAP_NOT_OK_IDENTITIES: usize = MAX_FAILURE_IDENTITIES;
const MAX_RUST_TEST_IDENTITIES: usize = MAX_FAILURE_IDENTITIES;
const MAX_RUSTC_DIAGNOSTIC_IDENTITIES: usize = MAX_FAILURE_IDENTITIES;
const MAX_FAIL_SUMMARY_IDENTITIES: usize = 4;
const MAX_DIAGNOSTIC_IDENTITIES: usize = MAX_FAILURE_IDENTITIES;
/// Hex characters of the name digest kept in a bounded rust test name.
const RUST_TEST_NAME_HASH_CHARS: usize = 16;
/// Maximum name characters that keep the retained
/// `test <name> ... FAILED` line within `MAX_FAILURE_IDENTITY_CHARS`.
const RUST_TEST_NAME_BOUND: usize =
    MAX_FAILURE_IDENTITY_CHARS - "test ".len() - " ... FAILED".len();

/// Bounded line classifier for failure identities. Streaming callers
/// feed bounded lines one at a time; in-memory callers use
/// [`failure_identities`].
/// One rustc diagnostic retained as a header/location pair: the path
/// belongs to its header, so the pair is deduplicated and capped as one
/// identity rather than letting a header survive without its location.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RetainedRustcDiagnostic {
    header: String,
    location: Option<String>,
}

impl RetainedRustcDiagnostic {
    fn identity(&self) -> String {
        match &self.location {
            Some(location) => format!("{}\n{location}", self.header),
            None => self.header.clone(),
        }
    }
}

#[derive(Debug, Default)]
pub struct FailureIdentityCollector {
    tap_not_ok: Vec<String>,
    rust_tests: Vec<String>,
    fail_summary: Vec<String>,
    diagnostics: Vec<String>,
    rustc_diagnostics: Vec<RetainedRustcDiagnostic>,
    /// The rustc header currently waiting for its immediately following
    /// `--> path:line:col` location line.
    pending_rustc_header: Option<String>,
    /// The cargo test section source (`tests/a.rs`, `src/lib.rs`, or a
    /// doctest crate) preceding the current `test ... FAILED` lines.
    rust_test_target: Option<String>,
    /// Libtest output state: captured stdout blocks are arbitrary and
    /// must not be mined for failure identities.
    libtest: LibtestState,
    /// The ESLint stylish formatter prints a filename line above its
    /// indented error rows; remember it so the identity keeps the path.
    eslint_file: Option<String>,
    /// A distinct failure identity exceeded a bucket or the total cap,
    /// or the input already carried the truncation marker.
    overflowed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum LibtestState {
    #[default]
    TopLevel,
    Stdout,
    StdoutFailuresList,
    AfterSummary {
        saw_trailer: bool,
    },
    Ambiguous,
}

impl FailureIdentityCollector {
    /// Feed one line of recorded output. The line may be arbitrarily
    /// long: matching happens on the whole trimmed line and the
    /// retained identity is bounded to [`MAX_FAILURE_IDENTITY_CHARS`].
    pub fn push_line(&mut self, raw: &str) {
        let trimmed = raw.trim();
        if consume_libtest_line(&mut self.libtest, raw) {
            if self.libtest == LibtestState::Ambiguous {
                self.overflowed = true;
            }
            return;
        }
        if trimmed.is_empty() {
            self.eslint_file = None;
            self.flush_pending_rustc(None);
            return;
        }
        if trimmed == FAILURE_IDENTITIES_TRUNCATED_MARKER {
            self.overflowed = true;
            self.eslint_file = None;
            return;
        }
        if let Some(header) = self.pending_rustc_header.take() {
            if rustc_location_path(trimmed).is_some() {
                self.push_rustc_diagnostic(header, Some(retained_rustc_location_line(trimmed)));
                return;
            }
            self.push_rustc_diagnostic(header, None);
        }
        // Classify the trimmed line before bounding it: a long
        // diagnostic's marker (`error TS`, `  error  `) can sit past
        // the character bound, and the bounded identity must still be
        // retained.
        if let Some(target) = cargo_test_target(trimmed) {
            self.rust_test_target = Some(target);
            return;
        }
        if let Some(diff) = canonical_rustfmt_diff_line(trimmed) {
            self.eslint_file = None;
            if push_unique(&mut self.diagnostics, diff, MAX_DIAGNOSTIC_IDENTITIES) {
                self.overflowed = true;
            }
            return;
        }
        if let Some(path) = eslint_filename_line(trimmed) {
            self.eslint_file = Some(path);
            return;
        }
        if eslint_unix_location(trimmed).is_some() {
            self.eslint_file = None;
        }
        if !is_eslint_message_line(trimmed) {
            self.eslint_file = None;
        }
        if is_tap_not_ok(trimmed) {
            if push_unique(
                &mut self.tap_not_ok,
                retained_tap_line(trimmed),
                MAX_TAP_NOT_OK_IDENTITIES,
            ) {
                self.overflowed = true;
            }
        } else if is_rust_test_failure_line(raw, trimmed) {
            if let Some(retained) =
                retained_rust_test_line(trimmed, self.rust_test_target.as_deref())
                && push_unique(&mut self.rust_tests, retained, MAX_RUST_TEST_IDENTITIES)
            {
                self.overflowed = true;
            }
        } else if is_fail_summary(trimmed) {
            // Summary lines are not failure identities; dropping an extra
            // summary never changes the normalized failure identity set.
            let _ = push_unique(
                &mut self.fail_summary,
                bound_identity(trimmed),
                MAX_FAIL_SUMMARY_IDENTITIES,
            );
        } else if is_rustc_error_header(raw, trimmed) {
            self.pending_rustc_header = Some(trimmed.to_string());
        } else if is_eslint_error_line(trimmed) && !is_indented_rustc_bracket(raw, trimmed) {
            let entry = if eslint_unix_location(trimmed).is_some() {
                bound_eslint_error_line(trimmed)
            } else {
                match self.eslint_file.as_deref() {
                    Some(path) => format!("{path}\n{}", bound_eslint_error_line(trimmed)),
                    None => bound_eslint_error_line(trimmed),
                }
            };
            if push_unique(&mut self.diagnostics, entry, MAX_DIAGNOSTIC_IDENTITIES) {
                self.overflowed = true;
            }
        } else if is_eslint_warning_line(trimmed) && !is_indented_rustc_bracket(raw, trimmed) {
            // Warnings belong to the same file context but are not
            // failure identities.
        } else if is_diagnostic(trimmed)
            && !is_indented_rustc_bracket(raw, trimmed)
            && push_unique(
                &mut self.diagnostics,
                retained_diagnostic_line(trimmed),
                MAX_DIAGNOSTIC_IDENTITIES,
            )
        {
            self.overflowed = true;
        }
    }

    fn flush_pending_rustc(&mut self, location: Option<String>) {
        if let Some(header) = self.pending_rustc_header.take() {
            self.push_rustc_diagnostic(header, location);
        }
    }

    fn push_rustc_diagnostic(&mut self, header: String, location: Option<String>) {
        let diagnostic = RetainedRustcDiagnostic {
            header: retained_rustc_header_line(&header),
            location,
        };
        if self.rustc_diagnostics.contains(&diagnostic) {
            return;
        }
        if self.rustc_diagnostics.len() >= MAX_RUSTC_DIAGNOSTIC_IDENTITIES {
            self.overflowed = true;
            return;
        }
        self.rustc_diagnostics.push(diagnostic);
    }

    /// Finish the scan, ordering identities by diagnostic priority:
    /// failing test lines first, then the `# fail` summary, then
    /// lint/compiler diagnostics, then rustc header/location pairs.
    /// When any distinct failure identity had to be dropped, the
    /// truncation marker occupies one slot so re-extraction stays
    /// identity-unknown instead of claiming a smaller known set.
    pub fn finish(mut self) -> Vec<String> {
        self.flush_pending_rustc(None);
        let mut identity_entries: Vec<String> = Vec::new();
        for line in self
            .tap_not_ok
            .iter()
            .chain(self.rust_tests.iter())
            .chain(self.diagnostics.iter())
        {
            if !identity_entries.contains(line) {
                identity_entries.push(line.clone());
            }
        }
        for diagnostic in &self.rustc_diagnostics {
            let identity = diagnostic.identity();
            if !identity_entries.contains(&identity) {
                identity_entries.push(identity);
            }
        }
        let mut overflow = self.overflowed || identity_entries.len() > MAX_FAILURE_IDENTITIES;
        let identity_limit = if overflow {
            MAX_FAILURE_IDENTITIES - 1
        } else {
            MAX_FAILURE_IDENTITIES
        };
        if identity_entries.len() > identity_limit {
            overflow = true;
        }
        identity_entries.truncate(identity_limit);
        let mut rust_prefix: Vec<&String> = Vec::new();
        for line in self.tap_not_ok.iter().chain(self.rust_tests.iter()) {
            if !rust_prefix.contains(&line) {
                rust_prefix.push(line);
            }
        }
        let split_after_rust = rust_prefix.len().min(identity_entries.len());
        let mut out: Vec<String> = Vec::with_capacity(MAX_FAILURE_IDENTITIES);
        for line in &identity_entries[..split_after_rust] {
            if !out.contains(line) {
                out.push(line.clone());
            }
        }
        let summary_room = identity_limit.saturating_sub(identity_entries.len());
        for line in self.fail_summary.into_iter().take(summary_room) {
            if !out.contains(&line) {
                out.push(line);
            }
        }
        for line in &identity_entries[split_after_rust..] {
            if !out.contains(line) {
                out.push(line.clone());
            }
        }
        if overflow {
            out.truncate(MAX_FAILURE_IDENTITIES - 1);
            out.push(FAILURE_IDENTITIES_TRUNCATED_MARKER.to_string());
        }
        out
    }
}

/// Extract the bounded failure identities from one recorded output.
pub fn failure_identities(output: &str) -> Vec<String> {
    let mut collector = FailureIdentityCollector::default();
    for line in output.lines() {
        collector.push_line(line);
    }
    collector.finish()
}

/// Merge identity lists from multiple bounded sources (for example a
/// bounded prefix scan and the already-captured output tail) into one
/// priority-ordered, deduplicated list that still respects every
/// collector bucket and total cap.
pub fn merge_failure_identities(first: &[String], second: &[String]) -> Vec<String> {
    let mut collector = FailureIdentityCollector::default();
    for identity in first.iter().chain(second.iter()) {
        // A retained rustc identity carries its header and location as
        // adjacent lines; feed them back as lines so the collector
        // rebuilds the same paired entry.
        for line in identity.lines() {
            collector.push_line(line);
        }
    }
    collector.finish()
}

/// Stable kind marker for a TAP `not ok` failure line.
pub const FAILURE_KIND_TAP_NOT_OK: &str = "tap_not_ok";
/// Stable kind marker for a Rust test harness `test ... FAILED` line.
pub const FAILURE_KIND_RUST_TEST: &str = "rust_test";
/// Stable kind marker for a lint/compiler diagnostic failure line.
pub const FAILURE_KIND_DIAGNOSTIC: &str = "diagnostic";
/// Stable kind marker for a `cargo fmt --check` / `rustfmt --check`
/// source-file diff header (`Diff in <path>:<line>:`).
pub const FAILURE_KIND_RUSTFMT_DIFF: &str = "rustfmt_diff";

/// Extract the normalized, sorted, deduplicated failure identity set
/// from one failed verification output (#914).
///
/// This is the equivalence-signature extraction path, distinct from the
/// bounded retention list [`failure_identities`] returns: a `# fail N`
/// summary is a count, never an identity, and volatile execution
/// details (TAP test numbers, temporary path roots, timestamps,
/// durations, line/column positions) are normalized away. Recognized
/// failure kinds are kept distinct by prefix, so a description and a
/// diagnostic with the same text can never collide. Returns `None`
/// (identity-unknown) when the output is empty, summary-only, or a
/// recognized failure line carries no stable identity; callers must
/// never turn `None` into an equivalence claim.
pub fn normalized_failure_identities(output: &str) -> Option<Vec<String>> {
    let mut identities = BTreeSet::new();
    let mut saw_failure_line = false;
    // A rustc error header is only complete once its following
    // `--> path:line:col` location line is seen (or another line proves
    // none follows). Keep the header pending across that one-line gap so
    // the path becomes part of the diagnostic identity.
    let mut pending_rustc: Option<String> = None;
    let mut rust_test_target: Option<String> = None;
    let mut libtest = LibtestState::TopLevel;
    let mut eslint_file: Option<String> = None;
    for raw in output.lines() {
        let line = raw.trim();
        if consume_libtest_line(&mut libtest, raw) {
            if libtest == LibtestState::Ambiguous {
                return None;
            }
            continue;
        }
        if line == FAILURE_IDENTITIES_TRUNCATED_MARKER {
            return None;
        }
        if line.is_empty() || is_fail_summary(line) {
            // A pending rustc header is only completed by the
            // immediately following `-->` line; blank or summary
            // lines flush it without a location exactly as the
            // retention collector does.
            eslint_file = None;
            if let Some(header) = pending_rustc.take() {
                saw_failure_line = true;
                record_normalized_identity(
                    &mut identities,
                    normalized_rustc_diagnostic_identity(&header, None)?,
                )?;
            }
            continue;
        }
        if let Some(header) = pending_rustc.take() {
            if let Some(path) = rustc_location_path(line) {
                saw_failure_line = true;
                record_normalized_identity(
                    &mut identities,
                    normalized_rustc_diagnostic_identity(&header, Some(path.as_str()))?,
                )?;
                continue;
            }
            saw_failure_line = true;
            record_normalized_identity(
                &mut identities,
                normalized_rustc_diagnostic_identity(&header, None)?,
            )?;
        }
        if let Some(target) = cargo_test_target(line) {
            rust_test_target = Some(target);
            continue;
        }
        if let Some(diff) = canonical_rustfmt_diff_line(line) {
            eslint_file = None;
            saw_failure_line = true;
            let path = rustfmt_diff_path(&diff)?;
            record_normalized_identity(
                &mut identities,
                format!("{FAILURE_KIND_RUSTFMT_DIFF}:{path}"),
            )?;
            continue;
        }
        if let Some(path) = eslint_filename_line(line) {
            eslint_file = Some(path);
            continue;
        }
        if eslint_unix_location(line).is_some() {
            eslint_file = None;
        }
        if !is_eslint_message_line(line) {
            eslint_file = None;
        }
        if is_tap_not_ok(line) {
            saw_failure_line = true;
            record_normalized_identity(&mut identities, normalized_tap_identity(line)?)?;
        } else if is_rust_test_failure_line(raw, line) {
            let identity = normalized_rust_test_identity(line, rust_test_target.as_deref())?;
            if rust_test_target.is_none() && rust_test_already_qualified(&identities, line) {
                // A retained excerpt block carries the target-qualified
                // `test <target> :: <name> ... FAILED` identity ahead of
                // the trailing window, whose raw line no longer sees the
                // trimmed `Running` header. Skip that duplicate view
                // instead of adding an extra unqualified identity.
            } else {
                saw_failure_line = true;
                record_normalized_identity(&mut identities, identity)?;
            }
        } else if is_rustc_error_header(raw, line) {
            pending_rustc = Some(line.to_string());
        } else if is_diagnostic(line) && !is_indented_rustc_bracket(raw, line) {
            saw_failure_line = true;
            let eslint_path = if is_eslint_error_line(line) && eslint_unix_location(line).is_none()
            {
                eslint_file.as_deref()
            } else {
                None
            };
            let bounded_line = if is_eslint_error_line(line) {
                bound_eslint_error_line(line)
            } else {
                line.to_string()
            };
            record_normalized_identity(
                &mut identities,
                normalized_diagnostic_identity(&bounded_line, eslint_path)?,
            )?;
        } else if is_eslint_warning_line(line) && !is_indented_rustc_bracket(raw, line) {
            // Warnings keep the file context but are not failure identities.
        }
    }
    if let Some(header) = pending_rustc.take() {
        saw_failure_line = true;
        record_normalized_identity(
            &mut identities,
            normalized_rustc_diagnostic_identity(&header, None)?,
        )?;
    }
    if saw_failure_line && !identities.is_empty() {
        Some(identities.into_iter().collect())
    } else {
        None
    }
}

fn record_normalized_identity(identities: &mut BTreeSet<String>, identity: String) -> Option<()> {
    let bounded = bound_normalized_identity(&identity);
    if identities.contains(&bounded) {
        return Some(());
    }
    if identities.len() >= MAX_FAILURE_IDENTITIES {
        return None;
    }
    identities.insert(bounded);
    Some(())
}

/// Bound one normalized identity string while keeping a digest tail so
/// distinct long failures cannot collapse under the character bound.
pub(crate) fn bound_normalized_identity(identity: &str) -> String {
    if identity.chars().count() <= MAX_FAILURE_IDENTITY_CHARS {
        return identity.to_string();
    }
    let digest = crate::domain::sha256_hex(
        "verification-failure-normalized-identity-v1",
        identity.as_bytes(),
    );
    let hash = &digest[..RUST_TEST_NAME_HASH_CHARS];
    let prefix_chars = MAX_FAILURE_IDENTITY_CHARS - 1 - RUST_TEST_NAME_HASH_CHARS;
    let prefix: String = identity.chars().take(prefix_chars).collect();
    format!("{prefix}…{hash}")
}

fn is_eslint_error_line(line: &str) -> bool {
    line.contains("  error  ") || line.contains(" [Error/")
}

fn is_eslint_warning_line(line: &str) -> bool {
    line.contains("  warning  ") || line.contains(" [Warning/")
}

fn is_eslint_message_line(line: &str) -> bool {
    is_eslint_error_line(line) || is_eslint_warning_line(line)
}

/// The ESLint unix formatter shape `path:line:col: message [Error/rule]`
/// (or `[Warning/rule]`). Returns the raw path and message when the line
/// carries a line:col location after a path.
fn eslint_unix_location(line: &str) -> Option<(&str, &str)> {
    if !is_eslint_message_line(line) {
        return None;
    }
    let bytes = line.as_bytes();
    for index in 0..bytes.len() {
        if bytes[index] != b':' {
            continue;
        }
        let mut pos = index + 1;
        let line_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == line_start || pos >= bytes.len() || bytes[pos] != b':' {
            continue;
        }
        pos += 1;
        let col_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == col_start || pos >= bytes.len() || bytes[pos] != b':' {
            continue;
        }
        pos += 1;
        if pos < bytes.len() && bytes[pos] == b' ' {
            pos += 1;
        }
        let path = line[..index].trim();
        if path.is_empty() || is_eslint_message_line(path) {
            continue;
        }
        let message = line[pos..].trim();
        if message.is_empty() {
            return None;
        }
        return Some((path, message));
    }
    None
}

/// Bound one ESLint diagnostic source line with a digest tail before
/// normalization/retention share it, so long messages round-trip and
/// remain distinct. Keeps the diagnostic marker and ends with `…` to
/// stay compatible with the bounded-retention identity display contract.
fn bound_eslint_error_line(line: &str) -> String {
    if line.chars().count() <= MAX_FAILURE_IDENTITY_CHARS {
        return line.to_string();
    }
    if let Some((path, message)) = eslint_unix_location(line) {
        return bound_eslint_unix_line(path, message);
    }
    // A stylish row's leading `line:col` is volatile; canonicalize it
    // to `1:1` and digest only the normalized message so a long failure
    // moving to another line keeps the same identity.
    if strip_leading_line_col(line) != line
        && let Some(marker) = line.find("  error  ")
    {
        const STYLISH_PREFIX: &str = "1:1  error  ";
        let normalized_message = normalize_volatile(line[marker..].trim_start());
        let rest = normalized_message
            .strip_prefix("error")
            .unwrap_or(&normalized_message)
            .trim_start();
        let budget = MAX_FAILURE_IDENTITY_CHARS.saturating_sub(STYLISH_PREFIX.chars().count());
        let bounded_rest = bound_component(
            rest,
            budget,
            "verification-failure-eslint-stylish-message-v1",
        );
        return format!("{STYLISH_PREFIX}{bounded_rest}");
    }
    let digest =
        crate::domain::sha256_hex("verification-failure-eslint-error-line-v1", line.as_bytes());
    let hash = &digest[..RUST_TEST_NAME_HASH_CHARS];
    let marker = line.find("  error  ").or_else(|| line.find(" [Error/"));
    if marker.is_none_or(|m| line[..m].chars().count() <= 80) {
        let prefix_chars = MAX_FAILURE_IDENTITY_CHARS - 1 - RUST_TEST_NAME_HASH_CHARS - 1;
        let prefix: String = line.chars().take(prefix_chars).collect();
        return format!("{prefix}…{hash}…");
    }
    let marker = marker.expect("marker exists");
    let head: String = line.chars().take(80).collect();
    let budget = MAX_FAILURE_IDENTITY_CHARS
        .saturating_sub(head.chars().count() + 1 + 1 + RUST_TEST_NAME_HASH_CHARS + 1);
    let window: String = line[marker..].chars().take(budget).collect();
    format!("{head}…{window}…{hash}…")
}

/// Canonical bounded form of a long ESLint unix-formatter diagnostic:
/// line and column are volatile and replaced by `1:1`, while path and
/// message stay distinct through per-component digests. The retained
/// line remains parseable by [`eslint_unix_location`] and recognizable
/// as an ESLint error on a later trim.
fn bound_eslint_unix_line(path: &str, message: &str) -> String {
    const LOCATION: &str = ":1:1: ";
    const MAX_PATH_CHARS: usize = 100;
    const ERROR_MARKER: &str = " [Error/]";
    let norm_path = normalize_diagnostic_path(path);
    let norm_message = normalize_volatile(message);
    let location_chars = LOCATION.chars().count();
    if norm_path.chars().count() + location_chars + norm_message.chars().count()
        <= MAX_FAILURE_IDENTITY_CHARS
    {
        return format!("{norm_path}{LOCATION}{norm_message}");
    }
    let bounded_path = bound_component(
        &norm_path,
        MAX_PATH_CHARS.min(MAX_FAILURE_IDENTITY_CHARS - location_chars - 1),
        "verification-failure-eslint-unix-path-v1",
    );
    let path_chars = bounded_path.chars().count();
    let message_budget = MAX_FAILURE_IDENTITY_CHARS
        .saturating_sub(location_chars)
        .saturating_sub(path_chars);
    let bounded_message = bound_eslint_message(&norm_message, message_budget, ERROR_MARKER);
    format!("{bounded_path}{LOCATION}{bounded_message}")
}

fn bound_component(value: &str, max_chars: usize, domain: &str) -> String {
    if value.chars().count() <= max_chars {
        return value.to_string();
    }
    let digest = crate::domain::sha256_hex(domain, value.as_bytes());
    let hash = &digest[..RUST_TEST_NAME_HASH_CHARS];
    let trailer = 1 + RUST_TEST_NAME_HASH_CHARS + 1;
    if max_chars <= trailer {
        return value.chars().take(max_chars).collect();
    }
    let prefix_chars = max_chars - trailer;
    let prefix: String = value.chars().take(prefix_chars).collect();
    format!("{prefix}…{hash}…")
}

fn bound_eslint_message(message: &str, max_chars: usize, marker: &str) -> String {
    if message.chars().count() <= max_chars {
        return message.to_string();
    }
    let marker_chars = marker.chars().count();
    let digest = crate::domain::sha256_hex(
        "verification-failure-eslint-unix-message-v1",
        message.as_bytes(),
    );
    let hash = &digest[..RUST_TEST_NAME_HASH_CHARS];
    if max_chars <= marker_chars + 1 + RUST_TEST_NAME_HASH_CHARS + 1 {
        return marker.chars().take(max_chars).collect();
    }
    let prefix_chars = max_chars - marker_chars - 1 - RUST_TEST_NAME_HASH_CHARS - 1;
    let prefix: String = message.chars().take(prefix_chars).collect();
    format!("{prefix}…{hash}{marker}")
}

/// A standalone ESLint stylish filename line (path-like, may contain
/// spaces). It supplies the source path for the indented `error` rows below.
fn eslint_filename_line(line: &str) -> Option<String> {
    let trimmed = line.trim();
    if trimmed.is_empty()
        || is_diagnostic(trimmed)
        || is_eslint_message_line(trimmed)
        || is_tap_not_ok(trimmed)
        || trimmed.starts_with("Running ")
        || trimmed.starts_with("Doc-tests ")
        || trimmed.starts_with("test ")
        || trimmed.starts_with("Diff in ")
        || is_rustc_error_header("", trimmed)
    {
        return None;
    }
    let starts_absolute_or_dot =
        trimmed.starts_with('/') || trimmed.starts_with("./") || trimmed.starts_with("../");
    let rsplit = trimmed.rsplit('/').next();
    let bounded_tail = rsplit.is_some_and(|name| {
        name.rsplit_once('…').is_some_and(|(_, hash)| {
            hash.len() == RUST_TEST_NAME_HASH_CHARS && hash.bytes().all(|b| b.is_ascii_hexdigit())
        })
    });
    let looks_like_path = starts_absolute_or_dot
        || bounded_tail
        || (trimmed.contains('/') && rsplit.is_some_and(|name| name.contains('.')))
        || (!trimmed.chars().any(char::is_whitespace)
            && trimmed.contains('.')
            && !trimmed.contains('/')
            && trimmed.chars().any(|c| c.is_ascii_alphanumeric()))
        || trimmed
            .split_whitespace()
            .last()
            .and_then(|token| token.rsplit_once('.'))
            .is_some_and(|(_, ext)| {
                !ext.is_empty()
                    && ext.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
                    && ext.chars().all(|c| c.is_ascii_alphanumeric())
            });
    if !looks_like_path {
        return None;
    }
    let path = normalize_diagnostic_path(trimmed);
    if path.is_empty() {
        return None;
    }
    Some(bound_normalized_identity(&path))
}

fn tap_description(line: &str) -> Option<String> {
    let rest = line.trim().strip_prefix("not ok")?.trim_start();
    let rest = strip_leading_digits(rest).trim_start();
    let rest = rest
        .strip_prefix('-')
        .map_or(rest, |after| after.trim_start());
    let description = normalize_name_volatile(strip_tap_directive(rest.trim()));
    (!description.is_empty()).then_some(description)
}

/// TAP description bound chosen so the retained
/// `not ok 1 - <description>` line stays within
/// `MAX_FAILURE_IDENTITY_CHARS`.
const TAP_RETAINED_PREFIX: &str = "not ok 1 - ";
const TAP_DESCRIPTION_BOUND: usize = MAX_FAILURE_IDENTITY_CHARS - TAP_RETAINED_PREFIX.len();

fn bound_tap_description(description: &str) -> String {
    if description.chars().count() <= TAP_DESCRIPTION_BOUND {
        return description.to_string();
    }
    let digest = crate::domain::sha256_hex(
        "verification-failure-tap-description-v1",
        description.as_bytes(),
    );
    let hash = &digest[..RUST_TEST_NAME_HASH_CHARS];
    let prefix_chars = TAP_DESCRIPTION_BOUND - 1 - RUST_TEST_NAME_HASH_CHARS - 1;
    let prefix: String = description.chars().take(prefix_chars).collect();
    format!("{prefix}…{hash}…")
}

/// The retained TAP line: short lines keep their original bytes, while
/// long lines carry a bounded normalized description (excluding the
/// volatile test number) with a digest tail so shifted numbers and
/// distinct long descriptions both survive retention.
fn retained_tap_line(line: &str) -> String {
    let trimmed = line.trim();
    if trimmed.chars().count() <= MAX_FAILURE_IDENTITY_CHARS {
        return trimmed.to_string();
    }
    match tap_description(trimmed) {
        Some(description) => format!(
            "{TAP_RETAINED_PREFIX}{}",
            bound_tap_description(&description)
        ),
        None => bound_identity(trimmed),
    }
}

/// Canonical retained line for a long TypeScript diagnostic: volatile
/// line/column positions are replaced by `(1,1)` and path/message are
/// bounded with digests over their normalized values, so the line
/// round-trips and shifting positions do not change the identity.
fn retained_ts_diagnostic_line(line: &str) -> String {
    let trimmed = line.trim();
    if trimmed.chars().count() <= MAX_FAILURE_IDENTITY_CHARS {
        return trimmed.to_string();
    }
    let Some(pos) = error_ts_marker_start(trimmed) else {
        return bound_identity(trimmed);
    };
    const LOCATION: &str = "(1,1): ";
    let path = normalize_diagnostic_path(trimmed[..pos].trim());
    let message = normalize_volatile(trimmed[pos..].trim());
    let location_chars = LOCATION.chars().count();
    let available = MAX_FAILURE_IDENTITY_CHARS
        .saturating_sub(location_chars)
        .saturating_sub(1);
    let path_budget = 100.min(available.saturating_sub(1));
    let bounded_path = bound_component(&path, path_budget, "verification-failure-ts-path-v1");
    let message_budget = available.saturating_sub(bounded_path.chars().count());
    let bounded_message = bound_component(
        &message,
        message_budget,
        "verification-failure-ts-message-v1",
    );
    let mut out = format!("{bounded_path}{LOCATION}{bounded_message}");
    if !out.ends_with('…') {
        out.push('…');
    }
    out
}

fn retained_diagnostic_line(line: &str) -> String {
    if error_ts_marker_start(line).is_some() {
        retained_ts_diagnostic_line(line)
    } else {
        bound_identity(line)
    }
}

fn retained_rustc_header_line(header: &str) -> String {
    let trimmed = header.trim();
    if trimmed.chars().count() <= MAX_FAILURE_IDENTITY_CHARS {
        return trimmed.to_string();
    }
    let normalized = normalize_volatile(trimmed);
    bound_component(
        &normalized,
        MAX_FAILURE_IDENTITY_CHARS,
        "verification-failure-rustc-header-v1",
    )
}

fn retained_rustc_location_line(line: &str) -> String {
    let trimmed = line.trim();
    if trimmed.chars().count() <= MAX_FAILURE_IDENTITY_CHARS {
        return trimmed.to_string();
    }
    let Some(rest) = trimmed.strip_prefix("-->") else {
        return bound_identity(trimmed);
    };
    let path = normalize_diagnostic_path(rest.trim());
    if path.is_empty() {
        return bound_identity(trimmed);
    }
    const PREFIX: &str = "--> ";
    let budget = MAX_FAILURE_IDENTITY_CHARS - PREFIX.chars().count();
    format!(
        "{PREFIX}{}",
        bound_component(&path, budget, "verification-failure-rustc-location-path-v1")
    )
}

fn normalized_rust_test_identity(line: &str, target: Option<&str>) -> Option<String> {
    let name = normalized_rust_test_name(line, target)?;
    Some(format!("{FAILURE_KIND_RUST_TEST}:{name}"))
}

/// Whether an unqualified raw `test <name> ... FAILED` line in a
/// retained excerpt's trailing window duplicates an already-seen
/// target-qualified retained identity for the same test name.
fn rust_test_already_qualified(identities: &BTreeSet<String>, line: &str) -> bool {
    let Some(name) = rust_test_name(line) else {
        return false;
    };
    let normalized = normalize_name_volatile(name.trim());
    if normalized.is_empty() {
        return false;
    }
    identities.iter().any(|identity| {
        let Some(rest) = identity.strip_prefix("rust_test:") else {
            return false;
        };
        let Some((target, _)) = rest.split_once(" :: ") else {
            return false;
        };
        if target.is_empty() {
            return false;
        }
        let candidate = bound_rust_test_name(&format!("{target} :: {normalized}"));
        candidate == rest
    })
}

fn normalized_rust_test_name(line: &str, target: Option<&str>) -> Option<String> {
    let name = rust_test_name(line)?;
    let name = normalize_name_volatile(name.trim());
    if name.is_empty() {
        return None;
    }
    let qualified = match target.filter(|target| !target.is_empty()) {
        Some(target) => format!("{target} :: {name}"),
        None => name,
    };
    Some(bound_rust_test_name(&qualified))
}

/// Bound a normalized rust test name so both the durable identity and
/// the retained `test <name> ... FAILED` line stay within
/// `MAX_FAILURE_IDENTITY_CHARS`. Long names keep a prefix plus a digest
/// of the full name, so two names sharing a long prefix but differing
/// in the tail stay distinct and round-trip through retention.
fn bound_rust_test_name(name: &str) -> String {
    if name.chars().count() <= RUST_TEST_NAME_BOUND {
        return name.to_string();
    }
    let digest =
        crate::domain::sha256_hex("verification-failure-rust-test-name-v1", name.as_bytes());
    let hash = &digest[..RUST_TEST_NAME_HASH_CHARS];
    let prefix_chars = RUST_TEST_NAME_BOUND - 1 - RUST_TEST_NAME_HASH_CHARS;
    let prefix: String = name.chars().take(prefix_chars).collect();
    format!("{prefix}…{hash}")
}

/// The bounded, re-classifiable retained line for a Rust test failure:
/// the `test ` prefix and ` ... FAILED` suffix stay intact and only the
/// name is bounded.
fn retained_rust_test_line(line: &str, target: Option<&str>) -> Option<String> {
    let name = normalized_rust_test_name(line, target)?;
    Some(format!("test {name} ... FAILED"))
}

/// The stable cargo test section source from `Running <source> (binary)`
/// or `Doc-tests <crate>`. Target-directory and binary hash details are
/// excluded; only the source path/crate stays in the identity.
fn cargo_test_target(line: &str) -> Option<String> {
    if let Some(rest) = line.strip_prefix("Doc-tests ") {
        let target = rest.trim();
        if target.is_empty() || target.contains(char::is_whitespace) {
            return None;
        }
        return Some(strip_dot_slash(&normalize_volatile(target)));
    }
    let rest = line.strip_prefix("Running ")?;
    let (label, tail) = rest.rsplit_once(" (")?;
    if !tail.ends_with(')') {
        return None;
    }
    let label = label.strip_prefix("unittests ").unwrap_or(label).trim();
    if label.is_empty() {
        return None;
    }
    Some(strip_dot_slash(&normalize_volatile(label)))
}

fn strip_dot_slash(value: &str) -> String {
    value.strip_prefix("./").unwrap_or(value).to_string()
}

/// Feed one raw line through the libtest output grammar. Returns true
/// when the line is part of libtest framing or captured stdout and must
/// not be classified as a failure identity. Captured stdout is
/// arbitrary: summary-looking lines inside it either stay suppressed or
/// mark the whole output ambiguous (identity-unknown) rather than
/// allowing later captured lines to be mined.
fn consume_libtest_line(state: &mut LibtestState, raw: &str) -> bool {
    let line = raw.trim();
    match *state {
        LibtestState::TopLevel => {
            if is_libtest_stdout_header(line) {
                *state = LibtestState::Stdout;
                true
            } else {
                false
            }
        }
        LibtestState::Stdout => {
            if is_libtest_stdout_header(line) {
                return true;
            }
            if line == "failures:" {
                *state = LibtestState::StdoutFailuresList;
                return true;
            }
            if is_libtest_result_summary(line) {
                *state = LibtestState::AfterSummary { saw_trailer: false };
                return true;
            }
            true
        }
        LibtestState::StdoutFailuresList => {
            if is_libtest_failures_list_line(raw) || line.is_empty() {
                return true;
            }
            if is_libtest_result_summary(line) {
                *state = LibtestState::AfterSummary { saw_trailer: false };
                return true;
            }
            *state = LibtestState::Ambiguous;
            true
        }
        LibtestState::AfterSummary { saw_trailer } => {
            if line.is_empty() {
                return true;
            }
            if is_libtest_summary_trailer(line) {
                *state = LibtestState::AfterSummary { saw_trailer: true };
                return true;
            }
            if saw_trailer && (line.starts_with("Running ") || line.starts_with("Doc-tests ")) {
                *state = LibtestState::TopLevel;
                return false;
            }
            *state = LibtestState::Ambiguous;
            true
        }
        LibtestState::Ambiguous => true,
    }
}

fn is_libtest_summary_trailer(line: &str) -> bool {
    line.starts_with("error: test failed, to rerun pass ")
        || line.starts_with("error: doctest failed, to rerun pass ")
}

fn is_libtest_stdout_header(line: &str) -> bool {
    line.starts_with("---- ") && line.ends_with(" stdout ----")
}

fn is_libtest_failures_list_line(line: &str) -> bool {
    !line.trim().is_empty() && line.starts_with("    ")
}

fn is_libtest_result_summary(line: &str) -> bool {
    (line.starts_with("test result: ok.") || line.starts_with("test result: FAILED."))
        && line.contains(" passed; ")
        && line.contains(" failed; ")
}

/// The test name of a Rust test harness failure line
/// (`test module::name ... FAILED`). Cargo's `test result:` aggregate
/// and passing/ignored lines are not failures.
fn rust_test_name(line: &str) -> Option<&str> {
    let rest = line.strip_prefix("test ")?;
    if rest.starts_with("result:") {
        return None;
    }
    let (name, suffix) = rest.rsplit_once(" ... FAILED")?;
    if name.is_empty() {
        return None;
    }
    if suffix.is_empty() || suffix.starts_with(char::is_whitespace) || suffix.starts_with('(') {
        Some(name)
    } else {
        None
    }
}

fn is_rust_test_failure_line(raw: &str, line: &str) -> bool {
    !raw.starts_with(char::is_whitespace) && rust_test_name(line).is_some()
}

fn is_indented_rustc_bracket(raw: &str, line: &str) -> bool {
    raw.starts_with(char::is_whitespace) && line.starts_with("error[")
}

/// A cargo/rustc summary line that reports the run aggregate rather
/// than a failure location. Counts and command names are not failure
/// identities; concrete failing tests or diagnostics carry the identity.
fn is_rustc_summary_error(raw: &str, line: &str) -> bool {
    if raw.starts_with(char::is_whitespace) {
        return false;
    }
    const SUMMARIES: [&str; 7] = [
        "error: test failed, to rerun pass ",
        "error: doctest failed, to rerun pass ",
        "error: could not compile ",
        "error: aborting due to ",
        "error: process didn't exit successfully",
        "error: build failed, waiting for other jobs to finish",
        "error: build failed",
    ];
    if SUMMARIES.iter().any(|prefix| line.starts_with(prefix)) {
        return true;
    }
    let Some(rest) = line.strip_prefix("error: ") else {
        return false;
    };
    let count = rest
        .strip_suffix(" targets failed:")
        .or_else(|| rest.strip_suffix(" target failed:"));
    count.is_some_and(|count| !count.is_empty() && count.bytes().all(|b| b.is_ascii_digit()))
}

/// A rustc diagnostic header whose following `-->` line carries the
/// source location: `error[E0425]: ...` or a top-level `error: ...`.
/// Both forms require column-0 output like rustc itself emits; indented
/// captured stdout noise never becomes a diagnostic header.
fn is_rustc_error_header(raw: &str, line: &str) -> bool {
    if raw.starts_with(char::is_whitespace) || is_rustc_summary_error(raw, line) {
        return false;
    }
    line.starts_with("error[") || (line.starts_with("error:") && !line.ends_with('|'))
}

/// The normalized source path from a rustc `--> path:line:col` line.
/// The line is bounded exactly like the retained identity line so the
/// bounded excerpt re-extracts to the same path identity as raw output.
fn rustc_location_path(line: &str) -> Option<String> {
    let canonical = retained_rustc_location_line(line);
    let rest = canonical.strip_prefix("-->")?.trim();
    if rest.is_empty() {
        return None;
    }
    let path = normalize_diagnostic_path(rest);
    (!path.is_empty()).then_some(path)
}

/// Injective diagnostic identity encoding: a path variant is length-
/// prefixed (`p:<chars>:<path>:<message>`), the path-less variant uses
/// a distinct `m:` marker so path/message colon boundaries cannot collide.
fn diagnostic_identity(path: Option<&str>, message: &str) -> String {
    match path.filter(|path| !path.is_empty()) {
        Some(path) => format!(
            "{FAILURE_KIND_DIAGNOSTIC}:p:{}:{path}:{message}",
            path.chars().count()
        ),
        None => format!("{FAILURE_KIND_DIAGNOSTIC}:m:{message}"),
    }
}

fn normalized_rustc_diagnostic_identity(header: &str, path: Option<&str>) -> Option<String> {
    // Apply the same character bound the retention collector applies,
    // so a long rustc header surviving a bounded excerpt re-normalizes
    // to the same message identity as the raw header.
    let bounded = retained_rustc_header_line(header);
    let message = normalize_volatile(&bounded);
    if message.is_empty() {
        return None;
    }
    Some(diagnostic_identity(path, &message))
}

fn normalized_tap_identity(line: &str) -> Option<String> {
    let description = tap_description(line)?;
    let bounded = bound_tap_description(&description);
    Some(format!("{FAILURE_KIND_TAP_NOT_OK}:{bounded}"))
}

fn strip_leading_digits(line: &str) -> &str {
    let end = line
        .char_indices()
        .take_while(|(_, c)| c.is_ascii_digit())
        .map(|(i, c)| i + c.len_utf8())
        .last()
        .unwrap_or(0);
    &line[end..]
}

fn strip_tap_directive(description: &str) -> &str {
    let lower = description.to_ascii_lowercase();
    for marker in [" # todo", " # skip"] {
        if let Some(pos) = lower.rfind(marker) {
            let tail = &lower[pos + marker.len()..];
            if tail.is_empty() || tail.starts_with(char::is_whitespace) || tail.starts_with(':') {
                return description[..pos].trim_end();
            }
        }
    }
    description
}

/// Parse a `cargo fmt --check` / `rustfmt --check` diff header:
/// `Diff in <path>:<line>:` (current rustfmt) or
/// `Diff in <path> at line <line>:` (older form). Returns the normalized
/// source path with temp roots and line/column positions removed; the
/// colorized diff body lines are not part of the identity.
fn rustfmt_diff_path(line: &str) -> Option<String> {
    let trimmed = line.trim();
    let rest = trimmed.strip_prefix("Diff in ")?;
    let rest = rest.strip_suffix(':')?;
    let (raw_path, line_number) = if let Some((path, number)) = rest.rsplit_once(':') {
        (path, number)
    } else {
        rest.rsplit_once(" at line ")?
    };
    if !digits(line_number) {
        return None;
    }
    let path = normalize_rustfmt_source_path(raw_path);
    (!path.is_empty()).then_some(path)
}

/// Normalize a rustfmt source path for the failure identity. Rustfmt
/// run inside the endpoint's verification worktree reports an absolute
/// scratch path
/// (`<...>/.handoff/out/<execution>/<invocation>/verify-<tag>/<in-tree path>`).
/// The execution/invocation/scratch components change across Fix
/// revisions; keep only the in-tree path so an unchanged format failure
/// keeps one normalized identity across revisions.
fn normalize_rustfmt_source_path(raw: &str) -> String {
    let normalized = normalize_diagnostic_path(raw);
    if let Some(relative) = verification_scratch_relative_path(&normalized) {
        return relative;
    }
    normalized
}

fn verification_scratch_relative_path(path: &str) -> Option<String> {
    const MARKER: &str = "/.handoff/out/";
    let after = &path[path.find(MARKER)? + MARKER.len()..];
    let mut parts = after.splitn(3, '/');
    parts.next()?; // execution id
    parts.next()?; // invocation id
    let rest = parts.next()?;
    let (verify_dir, relative) = rest.split_once('/')?;
    if !verify_dir.starts_with("verify-") || relative.is_empty() {
        return None;
    }
    Some(relative.to_string())
}

/// Canonical bounded rustfmt diff header. Long paths are bounded with a
/// digest tail into a parseable `Diff in <path>:1:` header so the raw
/// output and its retained excerpt normalize to the same identity.
fn canonical_rustfmt_diff_line(line: &str) -> Option<String> {
    let trimmed = line.trim();
    let path = rustfmt_diff_path(trimmed)?;
    if trimmed.chars().count() <= MAX_FAILURE_IDENTITY_CHARS {
        return Some(trimmed.to_string());
    }
    const PREFIX_AND_LOCATION: &str = "Diff in :1:";
    let budget = MAX_FAILURE_IDENTITY_CHARS - PREFIX_AND_LOCATION.chars().count();
    let bounded_path = bound_component(&path, budget, "verification-failure-rustfmt-diff-path-v1");
    Some(format!("Diff in {bounded_path}:1:"))
}

fn normalized_diagnostic_identity(line: &str, eslint_path: Option<&str>) -> Option<String> {
    let trimmed = line.trim();
    let ts_canonical;
    let line = if error_ts_marker_start(trimmed).is_some() {
        ts_canonical = retained_ts_diagnostic_line(trimmed);
        ts_canonical.as_str()
    } else {
        trimmed
    };
    if let Some((path, message)) = eslint_unix_location(line) {
        let path = normalize_diagnostic_path(path);
        let message = normalize_volatile(message);
        if message.is_empty() {
            return None;
        }
        let path = (!path.is_empty()).then_some(path.as_str());
        return Some(diagnostic_identity(path, &message));
    }
    if let Some(pos) = error_ts_marker_start(line) {
        let path = normalize_diagnostic_path(line[..pos].trim());
        let message = normalize_volatile(line[pos..].trim());
        if message.is_empty() {
            return None;
        }
        let path = (!path.is_empty()).then_some(path.as_str());
        return Some(diagnostic_identity(path, &message));
    }
    let rest = strip_leading_line_col(line);
    let message = normalize_volatile(rest);
    if message.is_empty() {
        return None;
    }
    Some(diagnostic_identity(eslint_path, &message))
}

fn normalize_diagnostic_path(raw: &str) -> String {
    let mut path = raw
        .trim()
        .trim_end_matches(|c: char| c == ':' || c == '-' || c.is_whitespace());
    if path.ends_with(')')
        && let Some(open) = path.rfind('(')
    {
        let inner = &path[open + 1..path.len() - 1];
        if let Some((line, col)) = inner.split_once(',')
            && digits(line)
            && digits(col)
        {
            path = path[..open].trim_end();
        }
    }
    if let Some((rest, col)) = path.rsplit_once(':')
        && digits(col)
        && let Some((rest, line)) = rest.rsplit_once(':')
        && digits(line)
    {
        path = rest.trim_end();
    }
    let path = path.strip_prefix("./").unwrap_or(path);
    normalize_volatile(path)
}

fn digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

fn strip_leading_line_col(line: &str) -> &str {
    let bytes = line.as_bytes();
    let mut i = 0;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == 0 || i >= bytes.len() || bytes[i] != b':' {
        return line;
    }
    i += 1;
    let col_start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        i += 1;
    }
    if i == col_start || i >= bytes.len() || !bytes[i].is_ascii_whitespace() {
        return line;
    }
    line[i..].trim_start()
}

/// Normalize non-essential execution details out of a failure identity:
/// whitespace, temporary path roots, timestamps, and durations. Only
/// details proven volatile are dropped; test names, diagnostics, error
/// codes, and file names stay verbatim so distinct failures cannot
/// collide.
fn normalize_volatile(input: &str) -> String {
    let collapsed = input.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return collapsed;
    }
    let with_tmp = replace_temp_paths(&collapsed);
    let with_time = replace_timestamps(&with_tmp);
    replace_durations(&with_time)
}

/// Test names and TAP descriptions stay verbatim apart from whitespace
/// collapse and temp-root normalization; timestamp/duration-shaped
/// words are semantic parts of the test identity.
fn normalize_name_volatile(input: &str) -> String {
    let collapsed = input.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return collapsed;
    }
    replace_temp_paths(&collapsed)
}

fn replace_temp_paths(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    let mut prev: Option<char> = None;
    while i < input.len() {
        let rest = &input[i..];
        let prev_is_boundary =
            prev.is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_' && c != '.');
        if prev_is_boundary && let Some(consumed) = temp_path_prefix_len(rest) {
            out.push_str("<tmp>");
            i += consumed;
            prev = Some('>');
            continue;
        }
        let ch = rest.chars().next().expect("non-empty remainder");
        out.push(ch);
        i += ch.len_utf8();
        prev = Some(ch);
    }
    out
}

fn temp_path_prefix_len(rest: &str) -> Option<usize> {
    for root in ["/private/var/folders/", "/var/folders/"] {
        if rest.starts_with(root) {
            let mut pos = root.len();
            for _ in 0..2 {
                pos += consume_segment_slash(&rest[pos..])?;
            }
            if !rest[pos..].starts_with("T/") {
                return None;
            }
            pos += 1;
            return Some(pos + extra_temp_segment_len(&rest[pos..]));
        }
    }
    for root in ["/private/var/tmp", "/private/tmp", "/var/tmp", "/tmp"] {
        if let Some(after) = rest.strip_prefix(root)
            && after.starts_with('/')
        {
            return Some(root.len() + extra_temp_segment_len(after));
        }
    }
    None
}

fn consume_segment_slash(rest: &str) -> Option<usize> {
    let end = rest.find(|c: char| {
        c == '/' || c.is_whitespace() || matches!(c, ':' | ')' | ']' | '}' | ',' | ';' | '"' | '\'')
    })?;
    if end == 0 || rest.as_bytes().get(end) != Some(&b'/') {
        return None;
    }
    Some(end + 1)
}

/// For a path remainder starting at a temp root's `/segment`, consume
/// the first segment only when another `/` follows it — the segment is
/// then a per-run temp directory, never the stable file name itself.
fn extra_temp_segment_len(after: &str) -> usize {
    if !after.starts_with('/') {
        return 0;
    }
    for (index, ch) in after[1..].char_indices() {
        let pos = index + 1;
        if ch == '/' {
            return pos;
        }
        if ch.is_whitespace() || matches!(ch, ':' | ')' | ']' | '}' | ',' | ';' | '"' | '\'') {
            break;
        }
    }
    0
}

fn replace_timestamps(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    let mut prev: Option<char> = None;
    let mut last_word: Option<(usize, usize)> = None;
    let mut continuing_word = false;
    while i < input.len() {
        let boundary_before = prev.is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_');
        let word = last_word.map(|(start, end)| &input[start..end]);
        if boundary_before
            && timestamp_context(word)
            && let Some(end) = timestamp_end(bytes, i)
            && boundary_after(bytes, end)
        {
            out.push_str("<timestamp>");
            last_word = Some((i, end));
            continuing_word = true;
            i = end;
            prev = Some('>');
            continue;
        }
        if boundary_before
            && timestamp_context(word)
            && let Some(end) = time_end(bytes, i)
            && boundary_after(bytes, end)
        {
            out.push_str("<time>");
            last_word = Some((i, end));
            continuing_word = true;
            i = end;
            prev = Some('>');
            continue;
        }
        let ch = input[i..].chars().next().expect("non-empty remainder");
        if ch.is_whitespace() {
            continuing_word = false;
        } else if !continuing_word {
            last_word = Some((i, i + ch.len_utf8()));
            continuing_word = true;
        } else if let Some((start, _)) = last_word {
            last_word = Some((start, i + ch.len_utf8()));
        }
        out.push(ch);
        i += ch.len_utf8();
        prev = Some(ch);
    }
    out
}

fn timestamp_context(word: Option<&str>) -> bool {
    let Some(word) = word else {
        return true;
    };
    [
        "at",
        "on",
        "timestamp",
        "time",
        "since",
        "until",
        "by",
        "after",
        "before",
        "started",
        "finished",
    ]
    .iter()
    .any(|keyword| word.eq_ignore_ascii_case(keyword))
}

fn duration_context(word: Option<&str>) -> bool {
    let Some(word) = word else {
        return false;
    };
    [
        "after", "in", "took", "takes", "elapsed", "duration", "finished", "within",
    ]
    .iter()
    .any(|keyword| word.eq_ignore_ascii_case(keyword))
}

fn boundary_after(bytes: &[u8], end: usize) -> bool {
    match bytes.get(end) {
        None => true,
        Some(b) => !b.is_ascii_alphanumeric() && *b != b'_',
    }
}

fn timestamp_end(bytes: &[u8], start: usize) -> Option<usize> {
    if !digits_at(bytes, start, 4)
        || bytes.get(start + 4) != Some(&b'-')
        || !digits_at(bytes, start + 5, 2)
        || bytes.get(start + 7) != Some(&b'-')
        || !digits_at(bytes, start + 8, 2)
    {
        return None;
    }
    let mut pos = start + 10;
    if matches!(bytes.get(pos), Some(b'T') | Some(b' '))
        && let Some(end) = clock_end(bytes, pos + 1)
    {
        pos = end;
        if bytes.get(pos) == Some(&b'Z') {
            pos += 1;
        } else if matches!(bytes.get(pos), Some(b'+') | Some(b'-'))
            && digits_at(bytes, pos + 1, 2)
            && bytes.get(pos + 3) == Some(&b':')
            && digits_at(bytes, pos + 4, 2)
        {
            pos += 6;
        }
    }
    Some(pos)
}

fn time_end(bytes: &[u8], start: usize) -> Option<usize> {
    clock_end(bytes, start)
}

fn clock_end(bytes: &[u8], start: usize) -> Option<usize> {
    if !digits_at(bytes, start, 2)
        || bytes.get(start + 2) != Some(&b':')
        || !digits_at(bytes, start + 3, 2)
        || bytes.get(start + 5) != Some(&b':')
        || !digits_at(bytes, start + 6, 2)
    {
        return None;
    }
    let mut pos = start + 8;
    if bytes.get(pos) == Some(&b'.') && digits_at(bytes, pos + 1, 1) {
        pos += 1;
        while bytes.get(pos).is_some_and(u8::is_ascii_digit) {
            pos += 1;
        }
    }
    Some(pos)
}

fn digits_at(bytes: &[u8], start: usize, count: usize) -> bool {
    bytes
        .get(start..start + count)
        .is_some_and(|slice| slice.iter().all(u8::is_ascii_digit))
}

fn replace_durations(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    let mut prev: Option<char> = None;
    let mut last_word: Option<(usize, usize)> = None;
    let mut continuing_word = false;
    while i < input.len() {
        let boundary_before = prev.is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_');
        let word = last_word.map(|(start, end)| &input[start..end]);
        if boundary_before
            && duration_context(word)
            && input.as_bytes()[i].is_ascii_digit()
            && let Some(end) = duration_end(input, i)
        {
            out.push_str("<duration>");
            last_word = Some((i, end));
            continuing_word = true;
            i = end;
            prev = Some('>');
            continue;
        }
        let ch = input[i..].chars().next().expect("non-empty remainder");
        if ch.is_whitespace() {
            continuing_word = false;
        } else if !continuing_word {
            last_word = Some((i, i + ch.len_utf8()));
            continuing_word = true;
        } else if let Some((start, _)) = last_word {
            last_word = Some((start, i + ch.len_utf8()));
        }
        out.push(ch);
        i += ch.len_utf8();
        prev = Some(ch);
    }
    out
}

fn duration_end(input: &str, start: usize) -> Option<usize> {
    let bytes = input.as_bytes();
    let mut pos = start;
    while bytes.get(pos).is_some_and(u8::is_ascii_digit) {
        pos += 1;
    }
    if bytes.get(pos) == Some(&b'.') && bytes.get(pos + 1).is_some_and(u8::is_ascii_digit) {
        pos += 1;
        while bytes.get(pos).is_some_and(u8::is_ascii_digit) {
            pos += 1;
        }
    }
    for unit in ["ms", "µs", "us", "ns", "s", "m", "h"] {
        if input[pos..].starts_with(unit) {
            let end = pos + unit.len();
            if boundary_after(bytes, end) {
                return Some(end);
            }
        }
    }
    None
}

/// Returns true when a distinct entry had to be dropped because the
/// bucket was already at its cap.
fn push_unique(bucket: &mut Vec<String>, line: String, cap: usize) -> bool {
    if bucket.contains(&line) {
        return false;
    }
    if bucket.len() < cap {
        bucket.push(line);
        return false;
    }
    true
}

fn bound_identity(line: &str) -> String {
    if line.chars().count() <= MAX_FAILURE_IDENTITY_CHARS {
        return line.to_string();
    }
    let digest =
        crate::domain::sha256_hex("verification-failure-retained-identity-v1", line.as_bytes());
    let hash = &digest[..RUST_TEST_NAME_HASH_CHARS];
    let prefix_chars = MAX_FAILURE_IDENTITY_CHARS - 1 - RUST_TEST_NAME_HASH_CHARS - 1;
    let prefix_cut = line
        .char_indices()
        .nth(prefix_chars)
        .map(|(i, _)| i)
        .unwrap_or(line.len());
    // A TAP/summary identity carries its marker at the start; a
    // long diagnostic's marker (`error TS`, `  error  `) can sit past
    // or straddle the prefix window. Keep a bounded path head plus a
    // bounded window starting at the marker so the retained identity
    // still identifies the file and re-classifies on a later trim
    // (evidence body -> prompt) instead of silently disappearing. The
    // digest tail keeps distinct long lines distinct after the bound.
    const DIAGNOSTIC_HEAD_CHARS: usize = 80;
    if !is_tap_not_ok(line) && !is_fail_summary(line) {
        let prefix_identity = format!("{}…", &line[..prefix_cut]);
        if !is_diagnostic(&prefix_identity)
            && let Some(marker) = diagnostic_marker_start(line)
        {
            let head_cut = line
                .char_indices()
                .nth(DIAGNOSTIC_HEAD_CHARS)
                .map(|(i, _)| i)
                .unwrap_or(line.len());
            let head = &line[..head_cut];
            let head_chars = head.chars().count();
            let window_chars = MAX_FAILURE_IDENTITY_CHARS
                .saturating_sub(head_chars)
                .saturating_sub(3 + RUST_TEST_NAME_HASH_CHARS);
            let window = line[marker..]
                .char_indices()
                .nth(window_chars)
                .map(|(i, _)| &line[marker..marker + i])
                .unwrap_or(&line[marker..]);
            return format!("{head}…{window}…{hash}…");
        }
    }
    format!("{}…{hash}…", &line[..prefix_cut])
}

/// Byte offset of the earliest diagnostic marker `is_diagnostic`
/// recognises, if any.
fn diagnostic_marker_start(line: &str) -> Option<usize> {
    let mut earliest: Option<usize> = None;
    let mut record = |pos: usize| {
        earliest = Some(match earliest {
            Some(current) => current.min(pos),
            None => pos,
        });
    };
    if let Some(pos) = error_ts_marker_start(line) {
        record(pos);
    }
    if let Some(pos) = line.find("  error  ") {
        record(pos);
    }
    if let Some(pos) = line.find(" [Error/") {
        record(pos);
    }
    if line.starts_with("error[") {
        record(0);
    }
    earliest
}

/// Split the short synthetic diagnostic `settle_outcome` (local:
/// `runner exceeded <seconds>s`) or the endpoint verifier report
/// (`runner exceeded <milliseconds>ms`), or an out-of-contract exit
/// code line, ahead of captured output from the captured body. Only
/// the exact short forms are recognised so artifact output that merely
/// looks like a diagnostic can never escape excerpt bounds. The
/// returned prefix includes its trailing newline and is empty when
/// `output` carries only captured bytes.
pub fn split_synthetic_diagnostic(output: &str) -> (&str, &str) {
    const MAX_SYNTHETIC_DIAGNOSTIC_BYTES: usize = 128;
    let Some((first, rest)) = output.split_once('\n') else {
        return ("", output);
    };
    if first.len() > MAX_SYNTHETIC_DIAGNOSTIC_BYTES || !is_synthetic_diagnostic_line(first) {
        return ("", output);
    }
    (output.split_at(first.len() + 1).0, rest)
}

fn is_synthetic_diagnostic_line(line: &str) -> bool {
    if let Some(rest) = line.strip_prefix("runner exceeded ") {
        let Some(duration) = rest.strip_suffix("ms").or_else(|| rest.strip_suffix('s')) else {
            return false;
        };
        return !duration.is_empty() && duration.bytes().all(|b| b.is_ascii_digit());
    }
    if let Some(rest) = line.strip_prefix("exit code ") {
        let Some(code) = rest.strip_suffix(" is outside the typed verification exit contract")
        else {
            return false;
        };
        return !code.is_empty() && code.bytes().all(|b| b.is_ascii_digit());
    }
    false
}

fn is_tap_not_ok(line: &str) -> bool {
    line.starts_with("not ok ") || line.starts_with("not ok\t")
}

fn is_fail_summary(line: &str) -> bool {
    let Some(rest) = line.strip_prefix("# fail") else {
        return false;
    };
    if !rest.is_empty() && !rest.starts_with(char::is_whitespace) {
        return false;
    }
    rest.split_whitespace()
        .next()
        .and_then(|token| token.parse::<u64>().ok())
        .is_some_and(|count| count > 0)
}

fn is_diagnostic(line: &str) -> bool {
    // TypeScript: `path/to/file.ts(12,3): error TS6133: ...`
    if error_ts_marker_start(line).is_some() {
        return true;
    }
    // ESLint stylish/unix formatters and compiler diagnostics.
    line.contains("  error  ") || line.contains(" [Error/") || line.starts_with("error[")
}

/// Byte offset of the earliest `error TS<digits>` marker on a line.
/// An earlier non-numeric `error TS` substring is not a marker and must
/// not hide a later real diagnostic.
fn error_ts_marker_start(line: &str) -> Option<usize> {
    line.match_indices("error TS").find_map(|(pos, marker)| {
        line[pos + marker.len()..]
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_digit())
            .then_some(pos)
    })
}

/// Build a bounded excerpt of `output` that keeps `identities` and as
/// much of the trailing window as both bounds allow.
///
/// `cost_budget` is measured with `cost` (allowing callers to account
/// for canonical JSON escapes); `raw_budget` bounds the returned
/// string's byte length. When the whole output already fits and all
/// identities are present in it, the output is returned verbatim.
pub fn retained_excerpt(
    output: &str,
    identities: &[String],
    cost_budget: u64,
    raw_budget: usize,
    cost: impl Fn(&str) -> u64,
) -> String {
    // A bounded identity may end with the truncation ellipsis; the
    // full line in `output` does not. Match the retained prefix so a
    // fitting output carrying a long failure line takes the verbatim
    // fast path instead of being needlessly rewritten. A rustc entry
    // carries its header and location on adjacent lines; every line
    // must be present for the fast path.
    let is_identity_hash = |part: &str| {
        part.len() == RUST_TEST_NAME_HASH_CHARS && part.bytes().all(|b| b.is_ascii_hexdigit())
    };
    let identity_line_present = |id: &str| {
        let id = id.trim();
        if id == FAILURE_IDENTITIES_TRUNCATED_MARKER {
            return false;
        }
        let id = id.strip_prefix('…').unwrap_or(id);
        let probe = id.strip_suffix('…').unwrap_or(id);
        probe.is_empty()
            || output.contains(probe)
            || (probe.contains('…')
                && probe
                    .split('…')
                    .filter(|part| !part.is_empty() && !is_identity_hash(part))
                    .all(|part| output.contains(part)))
    };
    let all_identities_present = identities
        .iter()
        .all(|id| id.lines().all(&identity_line_present));
    if all_identities_present && output.len() <= raw_budget && cost(output) <= cost_budget {
        return output.to_string();
    }

    let sep = RETAINED_EXCERPT_SEPARATOR;
    let sep_cost = cost(sep);
    let sep_len = sep.len();

    let mut block = String::new();
    let mut included: Vec<String> = Vec::new();
    let mut truncated = identities
        .iter()
        .any(|id| id.trim() == FAILURE_IDENTITIES_TRUNCATED_MARKER);
    for identity in identities {
        let identity = identity.trim();
        if identity.is_empty()
            || identity == FAILURE_IDENTITIES_TRUNCATED_MARKER
            || included.iter().any(|seen| seen == identity)
        {
            continue;
        }
        let candidate = if block.is_empty() {
            identity.to_string()
        } else {
            format!("{block}\n{identity}")
        };
        if candidate.len() <= raw_budget && cost(&candidate) <= cost_budget {
            block = candidate;
            included.push(identity.to_string());
        } else if block.is_empty() {
            // Never split an entry: truncating a rustc header/location
            // pair would drop the location and change its identity. A
            // truncated single-line identity marks the excerpt unknown.
            truncated = true;
            if !identity.contains('\n') {
                let fitted = truncate_prefix_to_budget(identity, cost_budget, raw_budget, &cost);
                if !fitted.is_empty() {
                    block = fitted.clone();
                    included.push(fitted);
                }
            }
            break;
        } else {
            truncated = true;
            break;
        }
    }

    if truncated
        && !block
            .lines()
            .any(|line| line == FAILURE_IDENTITIES_TRUNCATED_MARKER)
    {
        let marker_candidate = if block.is_empty() {
            FAILURE_IDENTITIES_TRUNCATED_MARKER.to_string()
        } else {
            format!("{block}\n{FAILURE_IDENTITIES_TRUNCATED_MARKER}")
        };
        if marker_candidate.len() <= raw_budget && cost(&marker_candidate) <= cost_budget {
            block = marker_candidate;
        } else if FAILURE_IDENTITIES_TRUNCATED_MARKER.len() <= raw_budget
            && cost(FAILURE_IDENTITIES_TRUNCATED_MARKER) <= cost_budget
        {
            block = FAILURE_IDENTITIES_TRUNCATED_MARKER.to_string();
        } else {
            return String::new();
        }
    }

    if block.is_empty() {
        return retained_suffix(output, cost_budget, raw_budget, &cost);
    }

    let block_cost = cost(&block);
    let block_len = block.len();
    if block_cost.saturating_add(sep_cost) <= cost_budget
        && block_len.saturating_add(sep_len) <= raw_budget
    {
        let tail_cost = cost_budget - block_cost - sep_cost;
        let tail_raw = raw_budget - block_len - sep_len;
        let tail = retained_suffix(output, tail_cost, tail_raw, &cost);
        if !tail.is_empty() {
            return format!("{block}{sep}{tail}");
        }
    }
    block
}

fn truncate_prefix_to_budget(
    text: &str,
    max_cost: u64,
    max_raw: usize,
    cost: &impl Fn(&str) -> u64,
) -> String {
    let raw_cap = text.len().min(max_raw);
    let mut end = raw_cap;
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    let mut result_end = 0usize;
    for (i, ch) in text.char_indices() {
        let next = i + ch.len_utf8();
        if next > end {
            break;
        }
        if cost(&text[..next]) > max_cost {
            break;
        }
        result_end = next;
    }
    text[..result_end].to_string()
}

/// Longest trailing suffix of `tail` whose rendered cost and raw byte
/// length fit the two bounds. Only char-boundary starts are probed.
pub fn retained_suffix(
    tail: &str,
    cost_budget: u64,
    raw_budget: usize,
    cost: impl Fn(&str) -> u64,
) -> String {
    if tail.is_empty() {
        return String::new();
    }
    if tail.len() <= raw_budget && cost(tail) <= cost_budget {
        return tail.to_string();
    }
    // Q(j) = "the suffix starting at the first char boundary >= j
    // fits" is monotone in j, so binary search the smallest feasible
    // byte offset and then round it up to its boundary. Probing
    // `mid` directly and skipping to `hi` when `mid` lands inside a
    // multi-byte char would discard feasible boundaries between `mid`
    // and `hi` (e.g. "a€" with a 3-byte budget).
    let first_boundary_at_or_after = |mut i: usize| {
        while i < tail.len() && !tail.is_char_boundary(i) {
            i += 1;
        }
        i
    };
    let fits = |start: usize| {
        let candidate = &tail[start..];
        candidate.len() <= raw_budget && cost(candidate) <= cost_budget
    };
    let mut lo = 0usize; // infeasible: the whole tail does not fit
    let mut hi = tail.len(); // feasible: the empty suffix always fits
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if fits(first_boundary_at_or_after(mid)) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    let start = first_boundary_at_or_after(hi);
    tail[start..].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_node_test_failure_identities_from_noisy_output() {
        let output = format!(
            "TAP version 13\nnot ok 2208 - the readiness deadline starts after the version probe, not at function entry (issue #249 review)\n{}\n# tests 3523\n# pass 3521\n# fail 2\n",
            "noise line\n".repeat(500)
        );
        let identities = failure_identities(&output);
        assert!(
            identities
                .iter()
                .any(|line| line.starts_with("not ok 2208 - the readiness deadline")),
            "{identities:?}"
        );
        assert!(
            identities.iter().any(|line| line == "# fail 2"),
            "{identities:?}"
        );
        assert!(
            !identities.iter().any(|line| line.contains("# pass")),
            "passing counts are not failure identities: {identities:?}"
        );
        assert!(identities.len() <= MAX_FAILURE_IDENTITIES);
    }

    #[test]
    fn extracts_typescript_and_eslint_lint_diagnostics() {
        let output = "src/worker.ts(42,7): error TS6133: 'outDir' is declared but its value is never read.\n\n 14:5  error  'x' is assigned a value but never used  no-unused-vars\n";
        let identities = failure_identities(output);
        assert_eq!(identities.len(), 2, "{identities:?}");
        assert!(identities[0].contains("error TS6133"), "{identities:?}");
        assert!(identities[1].contains("no-unused-vars"), "{identities:?}");
    }

    #[test]
    fn recognizes_a_long_diagnostics_marker_beyond_the_character_bound() {
        let long_path = format!("src/{}/{}", "deep/".repeat(60), "worker.ts");
        let ts = format!(
            "{long_path}(42,7): error TS6133: 'outDir' is declared but its value is never read."
        );
        assert!(
            ts.find("error TS").unwrap() > MAX_FAILURE_IDENTITY_CHARS,
            "the marker sits past the bounded prefix"
        );
        let eslint = format!(
            "{}  error  'x' is assigned a value but never used  no-unused-vars",
            "context ".repeat(40)
        );
        assert!(
            eslint.find("  error  ").unwrap() > MAX_FAILURE_IDENTITY_CHARS,
            "the lint marker sits past the bounded prefix"
        );
        let identities = failure_identities(&format!("{ts}\n{eslint}\n"));
        assert_eq!(identities.len(), 2, "{identities:?}");
        assert!(
            identities
                .iter()
                .all(|line| line.chars().count() <= MAX_FAILURE_IDENTITY_CHARS),
            "retained identities stay bounded: {identities:?}"
        );
        assert!(
            identities.iter().all(|line| line.ends_with('…')),
            "the bounded identities are truncated, not dropped: {identities:?}"
        );
        assert!(
            identities.iter().any(|line| line.contains("error TS6133")),
            "the TS marker survives the bound: {identities:?}"
        );
        assert!(
            identities.iter().any(|line| line.contains("  error  ")),
            "the lint marker survives the bound: {identities:?}"
        );
        assert!(
            identities.iter().any(|line| line.starts_with("src/")),
            "the long diagnostic keeps a bounded path hint: {identities:?}"
        );
        // The bounded identity is idempotent and re-classifies when a
        // downstream consumer scans the excerpt again.
        let again = failure_identities(&identities.join("\n"));
        assert_eq!(again, identities);
    }

    #[test]
    fn long_diag_marker_straddling_the_prefix_cut_survives_bounding_and_reclassification() {
        for k in 1..=8usize {
            let before = MAX_FAILURE_IDENTITY_CHARS - 1 - k;
            let rest = before - "src/".len();
            let line = format!(
                "src/{}{}error TS6133: 'x' is declared but never read",
                "d/".repeat(rest / 2),
                "p".repeat(rest - (rest / 2) * 2)
            );
            assert_eq!(line[..before].chars().count(), before);
            assert!(
                line.chars().count() > MAX_FAILURE_IDENTITY_CHARS,
                "the line exceeds the bound: {}",
                line.chars().count()
            );
            let identities = failure_identities(&line);
            assert_eq!(identities.len(), 1, "{identities:?}");
            assert!(
                identities[0].contains("error TS6133"),
                "marker straddling the cut is retained: {:?}",
                identities[0]
            );
            assert!(
                identities[0].starts_with("src/"),
                "path hint is retained: {:?}",
                identities[0]
            );
            let again = failure_identities(&identities[0]);
            assert_eq!(again, identities, "bounded identity re-classifies");
            let output = format!("{line}\n{}\n# fail 1\n", "noise line\n".repeat(200));
            let cost = |s: &str| s.len() as u64;
            let kept = retained_excerpt(&output, &identities, 1024, 1024, cost);
            let reextracted = failure_identities(&kept);
            assert!(
                reextracted.iter().any(|id| id.contains("error TS6133")),
                "the straddling identity survives excerpt re-extraction: {reextracted:?}"
            );
        }
    }

    #[test]
    fn long_diagnostic_identity_keeps_a_bounded_path_hint() {
        let long_path = format!("src/{}/{}", "deep/".repeat(60), "worker.ts");
        let line = format!(
            "{long_path}(42,7): error TS6133: 'outDir' is declared but its value is never read."
        );
        let identities = failure_identities(&line);
        assert_eq!(identities.len(), 1, "{identities:?}");
        let identity = &identities[0];
        assert!(
            identity.starts_with("src/"),
            "path prefix kept: {identity:?}"
        );
        assert!(identity.contains("…"), "bounded: {identity:?}");
        assert!(
            identity.chars().count() <= MAX_FAILURE_IDENTITY_CHARS,
            "{} chars",
            identity.chars().count()
        );
        assert!(
            identity.contains("error TS6133"),
            "marker kept: {identity:?}"
        );
    }

    #[test]
    fn long_diagnostic_identity_survives_a_second_excerpt_trim() {
        let long_path = format!("src/{}/{}", "deep/".repeat(60), "worker.ts");
        let ts = format!(
            "{long_path}(42,7): error TS6133: 'outDir' is declared but its value is never read."
        );
        let output = format!(
            "{ts}\n{}\n# tests 1\n# pass 0\n# fail 1\n",
            "noise line\n".repeat(20_000)
        );
        let cost = |s: &str| s.len() as u64;
        let first = retained_excerpt(
            &output,
            &failure_identities(&output),
            64 * 1024,
            64 * 1024,
            cost,
        );
        assert!(first.len() <= 64 * 1024);
        let second = retained_excerpt(
            &first,
            &failure_identities(&first),
            64 * 1024,
            64 * 1024,
            cost,
        );
        assert!(second.len() <= 64 * 1024);
        assert!(
            second.contains("error TS6133"),
            "the long diagnostic identity survives a second trim: {:?}",
            &second[..second.len().min(400)]
        );
        assert!(second.contains("# fail 1"), "the summary survives");
    }

    #[test]
    fn synthetic_diagnostic_split_accepts_only_short_exact_forms() {
        let output = "runner exceeded 5s\nnot ok 1 - x\n";
        let (prefix, body) = split_synthetic_diagnostic(output);
        assert_eq!(prefix, "runner exceeded 5s\n");
        assert_eq!(body, "not ok 1 - x\n");
        let output = "runner exceeded 30000ms\nnot ok 1 - x\n";
        let (prefix, body) = split_synthetic_diagnostic(output);
        assert_eq!(prefix, "runner exceeded 30000ms\n");
        assert_eq!(body, "not ok 1 - x\n");
        let wrong_unit = "runner exceeded 5mss\nbody\n";
        let (prefix, body) = split_synthetic_diagnostic(wrong_unit);
        assert_eq!(prefix, "");
        assert_eq!(body, wrong_unit);
        let output = "exit code 7 is outside the typed verification exit contract\nbody\n";
        let (prefix, body) = split_synthetic_diagnostic(output);
        assert!(prefix.starts_with("exit code 7 is outside"));
        assert_eq!(body, "body\n");
        let output = "not ok 1 - x\nrunner exceeded 5s\n";
        let (prefix, body) = split_synthetic_diagnostic(output);
        assert_eq!(prefix, "");
        assert_eq!(body, output);
        let lookalike = format!("runner exceeded {}s\nbody\n", "9".repeat(200));
        let (prefix, body) = split_synthetic_diagnostic(&lookalike);
        assert_eq!(prefix, "");
        assert_eq!(body, lookalike);
        let not_digits = "runner exceeded 5x\nbody\n";
        let (prefix, body) = split_synthetic_diagnostic(not_digits);
        assert_eq!(prefix, "");
        assert_eq!(body, not_digits);
    }

    #[test]
    fn merged_identities_keep_an_identity_found_only_in_the_tail() {
        let prefix = failure_identities("not ok 1 - early failure\n");
        let tail =
            failure_identities("not ok 2 - tail-only failure\n# tests 2\n# pass 1\n# fail 1\n");
        let merged = merge_failure_identities(&prefix, &tail);
        assert!(
            merged.iter().any(|id| id.contains("early failure")),
            "{merged:?}"
        );
        assert!(
            merged.iter().any(|id| id.contains("tail-only failure")),
            "{merged:?}"
        );
        assert!(merged.iter().any(|id| id == "# fail 1"), "{merged:?}");
        assert!(merged.len() <= MAX_FAILURE_IDENTITIES, "{merged:?}");
    }

    #[test]
    fn zero_fail_summary_is_not_a_failure_identity() {
        assert!(failure_identities("# tests 3\n# pass 3\n# fail 0\n").is_empty());
    }

    #[test]
    fn identities_are_bounded_and_deduplicated() {
        let mut output = String::new();
        for i in 0..40 {
            output.push_str(&format!("not ok {i} - {}-{i}\n", "x".repeat(500)));
        }
        let identities = failure_identities(&output);
        assert_eq!(identities.len(), MAX_TAP_NOT_OK_IDENTITIES);
        assert!(identities.len() <= MAX_FAILURE_IDENTITIES);
        assert!(
            identities
                .iter()
                .all(|line| line.chars().count() <= MAX_FAILURE_IDENTITY_CHARS + 1),
            "every retained identity is bounded"
        );
    }

    #[test]
    fn retained_excerpt_keeps_identity_and_tail_within_both_bounds() {
        let output = format!(
            "not ok 1 - failing test\n{}\n# fail 1\n",
            "noise line\n".repeat(2000)
        );
        let identities = failure_identities(&output);
        let cost = |s: &str| s.len() as u64;
        let kept = retained_excerpt(&output, &identities, 500, 500, cost);
        assert!(kept.len() <= 500, "{} bytes", kept.len());
        assert!(kept.contains("not ok 1 - failing test"), "{kept:?}");
        assert!(kept.contains("# fail 1"), "{kept:?}");
        assert!(kept.contains(RETAINED_EXCERPT_SEPARATOR), "{kept:?}");
    }

    #[test]
    fn retained_suffix_does_not_skip_feasible_multi_byte_boundaries() {
        // #917 shadow verdict: "a€" has boundaries 0, 1, 4; a 3-byte
        // budget fits "€" (bytes 1..4). The old probe rounded mid=2 up
        // to 4 and discarded the feasible start at 1.
        let cost = |s: &str| s.len() as u64;
        assert_eq!(retained_suffix("a€", 3, usize::MAX, cost), "€");
        assert_eq!(retained_suffix("a€", 2, usize::MAX, cost), "");
        assert_eq!(retained_suffix("a€", 4, usize::MAX, cost), "a€");
        assert_eq!(retained_suffix("a€b", 3, usize::MAX, cost), "b");
        assert_eq!(retained_suffix("a€b", 4, usize::MAX, cost), "€b");
        assert_eq!(retained_suffix("ああ", 3, usize::MAX, cost), "あ");
        assert_eq!(retained_suffix("ああ", 2, usize::MAX, cost), "");
        // Raw byte budget participates in the same monotone predicate.
        assert_eq!(retained_suffix("a€", 10, 3, cost), "€");
    }

    #[test]
    fn retained_excerpt_keeps_a_fitting_output_verbatim_with_a_long_failure_line() {
        let long_name = "x".repeat(MAX_FAILURE_IDENTITY_CHARS + 80);
        let output = format!("not ok 1 - {long_name}\n# fail 1\n");
        let identities = failure_identities(&output);
        assert!(
            identities[0].ends_with('…'),
            "the extracted identity is bounded: {:?}",
            identities[0]
        );
        // Canonical JSON escapes newlines to 6 bytes; the output fits
        // both bounds exactly and must not be rewritten with a
        // prepended duplicate identity and separator.
        let cost = |s: &str| {
            s.chars()
                .map(|c| if c == '\n' { 6 } else { c.len_utf8() as u64 })
                .sum::<u64>()
        };
        let output_cost = cost(&output);
        let kept = retained_excerpt(&output, &identities, output_cost, output.len(), cost);
        assert_eq!(kept, output);
    }

    #[test]
    fn retained_excerpt_prepends_an_identity_outside_the_retained_window() {
        let tail = format!("{}# fail 1\n", "noise line\n".repeat(100));
        let identities = vec!["not ok 1 - failing test".to_string()];
        let cost = |s: &str| s.len() as u64;
        let kept = retained_excerpt(&tail, &identities, 5000, 5000, cost);
        assert!(kept.len() <= 5000);
        assert!(kept.starts_with("not ok 1 - failing test\n...\n"));
        assert!(kept.ends_with("# fail 1\n"));
    }

    #[test]
    fn a_leading_non_numeric_error_ts_does_not_hide_a_real_diagnostic() {
        let line = "note: error TSX is not a marker; src/file.ts(1,1): error TS6133: unused";
        let identities = failure_identities(line);
        assert_eq!(identities.len(), 1, "{identities:?}");
        assert!(
            identities[0].contains("error TS6133"),
            "the real TS marker is classified: {identities:?}"
        );
        // Marker position discovery must skip the same non-marker even
        // when the real diagnostic sits past the prefix bound.
        let long = format!(
            "{} error TSX src/file.ts(1,1): error TS6133: unused",
            "a".repeat(250)
        );
        let identities = failure_identities(&long);
        assert_eq!(identities.len(), 1, "{identities:?}");
        assert!(
            identities[0].contains("error TS6133"),
            "the real marker past the bound is retained: {identities:?}"
        );
        assert!(
            identities[0].chars().count() <= MAX_FAILURE_IDENTITY_CHARS,
            "the retained identity stays bounded: {identities:?}"
        );
    }
    #[test]
    fn normalized_failure_identities_are_order_and_duplicate_independent() {
        let first =
            "TAP version 13\nnot ok 3400 - first failure\nnot ok 3401 - second failure\n# fail 2\n";
        let second = "not ok 900 - second failure\nnot ok 12 - first failure\nnot ok 5 - first failure\n# fail 3\n";
        let first_ids = normalized_failure_identities(first).expect("known identities");
        let second_ids = normalized_failure_identities(second).expect("known identities");
        assert_eq!(first_ids, second_ids);
        assert_eq!(
            first_ids,
            vec![
                "tap_not_ok:first failure".to_string(),
                "tap_not_ok:second failure".to_string()
            ]
        );
    }

    #[test]
    fn normalized_failure_identities_ignore_volatile_execution_details() {
        let first =
            "not ok 1 - starts in /tmp/run-aaa/work/a.test.js (issue #249 review)\n# fail 1\n";
        let second =
            "not ok 77 - starts in /tmp/run-bbb/work/a.test.js (issue #249 review)\n# fail 1\n";
        let first_ids = normalized_failure_identities(first).expect("known identities");
        let second_ids = normalized_failure_identities(second).expect("known identities");
        assert_eq!(first_ids, second_ids);
        assert!(
            first_ids[0].contains("issue #249 review"),
            "meaningful numbers survive normalization: {first_ids:?}"
        );
        assert!(
            first_ids[0].contains("<tmp>/work/a.test.js"),
            "{first_ids:?}"
        );
    }

    #[test]
    fn normalized_failure_identities_never_collapse_distinct_sets() {
        let a = normalized_failure_identities("not ok 1 - alpha\n# fail 1\n").unwrap();
        let b = normalized_failure_identities("not ok 1 - beta\n# fail 1\n").unwrap();
        let ab =
            normalized_failure_identities("not ok 1 - alpha\nnot ok 2 - beta\n# fail 2\n").unwrap();
        assert_ne!(a, b);
        assert_ne!(a, ab, "subset is not equivalent");
        assert_ne!(ab, a, "superset is not equivalent");
        assert_ne!(b, ab);
        assert_eq!(ab.len(), 2);
    }

    #[test]
    fn normalized_failure_identities_strip_diagnostic_positions_but_keep_identity() {
        let ts_a = "src/worker.ts(42,7): error TS6133: 'outDir' is declared but its value is never read.\n";
        let ts_b = "src/worker.ts(99,2): error TS6133: 'outDir' is declared but its value is never read.\n";
        assert_eq!(
            normalized_failure_identities(ts_a),
            normalized_failure_identities(ts_b)
        );
        let ts_other_code = "src/worker.ts(42,7): error TS2322: Type 'string' is not assignable to type 'number'.\n";
        let ts_other_path =
            "src/other.ts(42,7): error TS6133: 'outDir' is declared but its value is never read.\n";
        assert_ne!(
            normalized_failure_identities(ts_a),
            normalized_failure_identities(ts_other_code)
        );
        assert_ne!(
            normalized_failure_identities(ts_a),
            normalized_failure_identities(ts_other_path)
        );

        let eslint_a = " 14:5  error  'x' is assigned a value but never used  no-unused-vars\n";
        let eslint_b = " 80:1  error  'x' is assigned a value but never used  no-unused-vars\n";
        assert_eq!(
            normalized_failure_identities(eslint_a),
            normalized_failure_identities(eslint_b)
        );
        let eslint_other = " 14:5  error  'y' is assigned a value but never used  no-unused-vars\n";
        assert_ne!(
            normalized_failure_identities(eslint_a),
            normalized_failure_identities(eslint_other)
        );

        let tap =
            normalized_failure_identities("not ok 1 - error TS6133: 'outDir' unused\n").unwrap();
        let diagnostic = normalized_failure_identities(ts_a).unwrap();
        assert_ne!(tap, diagnostic, "distinct failure kinds never collide");
    }

    #[test]
    fn normalized_failure_identities_are_unknown_without_stable_identities() {
        assert!(normalized_failure_identities("").is_none());
        assert!(normalized_failure_identities("# tests 3\n# pass 2\n# fail 1\n").is_none());
        assert!(normalized_failure_identities("checks failed").is_none());
        assert!(normalized_failure_identities("not ok 1\n").is_none());
        assert!(normalized_failure_identities("not ok\n").is_none());
    }

    #[test]
    fn normalized_failure_identities_distinguish_rust_tests_and_rustc_locations() {
        let rust_output = |failing: &str, other: &str| {
            format!(
                "running 2 tests\n\
test {failing} ... FAILED\n\
test {other} ... ok\n\
\n\
failures:\n\
\n\
---- {failing} stdout ----\n\
thread '{failing}' panicked at src/lib.rs:10:5:\n\
assertion failed\n\
\n\
failures:\n    {failing}\n\
\n\
test result: FAILED. 1 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.01s\n\
error: test failed, to rerun pass `--lib`\n"
            )
        };
        let alpha = normalized_failure_identities(&rust_output("tests::alpha", "tests::beta"))
            .expect("Rust test identity is known");
        let beta = normalized_failure_identities(&rust_output("tests::beta", "tests::alpha"))
            .expect("Rust test identity is known");
        assert_eq!(alpha, vec!["rust_test:tests::alpha".to_string()]);
        assert_eq!(beta, vec!["rust_test:tests::beta".to_string()]);
        assert_ne!(
            alpha, beta,
            "different failing Rust tests never collapse via the cargo summary error"
        );

        let both_order_a = normalized_failure_identities(
            "test tests::beta ... FAILED\ntest tests::alpha ... FAILED\n# fail 2\n",
        )
        .unwrap();
        let both_order_b = normalized_failure_identities(
            "test tests::alpha ... FAILED\ntest tests::beta ... FAILED\n# fail 2\n",
        )
        .unwrap();
        assert_eq!(both_order_a, both_order_b);
        assert_eq!(
            both_order_a,
            vec![
                "rust_test:tests::alpha".to_string(),
                "rust_test:tests::beta".to_string()
            ]
        );

        let rustc = |path: &str, line: u32, col: u32| {
            format!(
                "error[E0425]: cannot find value `x` in this scope\n  --> {path}:{line}:{col}\n   |\n{line} |     x\n   |     ^ not found in this scope\n"
            )
        };
        let error_alpha = normalized_failure_identities(&rustc("src/alpha.rs", 10, 5)).unwrap();
        let error_alpha_shifted =
            normalized_failure_identities(&rustc("src/alpha.rs", 99, 1)).unwrap();
        let error_beta = normalized_failure_identities(&rustc("src/beta.rs", 10, 5)).unwrap();
        assert_eq!(
            error_alpha, error_alpha_shifted,
            "line/column positions are volatile, the path is identity"
        );
        assert_ne!(
            error_alpha, error_beta,
            "same rustc message in a different file is a distinct failure"
        );
        assert_eq!(
            error_alpha,
            vec![diagnostic_identity(
                Some("src/alpha.rs"),
                "error[E0425]: cannot find value `x` in this scope"
            )]
        );

        let bare_a = normalized_failure_identities(
            "error: expected expression, found `let` statement\n --> src/one.rs:4:9\n",
        )
        .unwrap();
        let bare_b = normalized_failure_identities(
            "error: expected expression, found `let` statement\n --> src/two.rs:4:9\n",
        )
        .unwrap();
        assert_ne!(bare_a, bare_b);
        assert_eq!(
            bare_a,
            vec![diagnostic_identity(
                Some("src/one.rs"),
                "error: expected expression, found `let` statement"
            )]
        );

        // Doctest line references distinguish multiple blocks of the
        // same item and must stay in the identity.
        let doctest_a =
            normalized_failure_identities("test src/lib.rs - add (line 12) ... FAILED\n").unwrap();
        let doctest_b =
            normalized_failure_identities("test src/lib.rs - add (line 40) ... FAILED\n").unwrap();
        assert_eq!(
            doctest_a,
            vec!["rust_test:src/lib.rs - add (line 12)".to_string()]
        );
        assert_ne!(doctest_a, doctest_b);

        // Cargo summary errors carry no failure identity.
        for summary in [
            "error: test failed, to rerun pass `--lib`\n",
            "error: could not compile `demo` (lib) due to 1 previous error\n",
            "error: aborting due to 1 previous error\n",
            "error: process didn't exit successfully: `cargo test` (exit status: 101)\n",
            "error: doctest failed, to rerun pass `--doc`\n",
            "error: build failed, waiting for other jobs to finish...\n",
            "error: 2 targets failed:\n",
            "error: 1 target failed:\n",
        ] {
            assert!(
                normalized_failure_identities(summary).is_none(),
                "summary-only output stays identity-unknown: {summary:?}"
            );
            assert!(
                failure_identities(summary).is_empty(),
                "aggregate summary lines are not retained as identities: {summary:?}"
            );
        }
    }

    #[test]
    fn normalized_failure_identities_classify_rustfmt_diff_headers() {
        let diff = |path: &str, line: u32| {
            format!(
                "Diff in {path}:{line}:\n fn main() {{\n\u{1b}[31m-    let x=1;\n\u{1b}[0m\u{1b}[32m+    let x = 1;\n\u{1b}[0m }}\n\n"
            )
        };
        let a = normalized_failure_identities(&diff("/tmp/run-aaa/src/a.rs", 12))
            .expect("a rustfmt diff is a known failure identity");
        let shifted = normalized_failure_identities(&diff("/tmp/run-bbb/src/a.rs", 99))
            .expect("a shifted rustfmt diff is known");
        assert_eq!(a, shifted, "temp roots and line positions stay volatile");
        assert_eq!(
            a,
            vec![format!("{FAILURE_KIND_RUSTFMT_DIFF}:<tmp>/src/a.rs")]
        );

        let other = normalized_failure_identities(&diff("/tmp/run-aaa/src/b.rs", 12))
            .expect("other file diff is known");
        assert_ne!(a, other, "different files are distinct failure identities");

        let both = format!(
            "{}{}",
            diff("/tmp/run-aaa/src/a.rs", 12),
            diff("/tmp/run-aaa/src/b.rs", 30)
        );
        let both_reordered = format!(
            "{}{}",
            diff("/tmp/run-ccc/src/b.rs", 3),
            diff("/tmp/run-ddd/src/a.rs", 77)
        );
        assert_eq!(
            normalized_failure_identities(&both),
            normalized_failure_identities(&both_reordered),
            "the normalized set is order and position independent"
        );

        let legacy = "Diff in /tmp/run-aaa/src/a.rs at line 8:\n-fn x(){}\n+fn x() {}\n";
        assert_eq!(
            normalized_failure_identities(legacy),
            Some(a.clone()),
            "the older rustfmt header form carries the same identity"
        );

        let retained = failure_identities(&both);
        assert!(
            retained
                .iter()
                .any(|line| line.starts_with("Diff in ") && line.contains("a.rs")),
            "the format diff identity is retained for excerpt trimming: {retained:?}"
        );
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(
            reextracted,
            normalized_failure_identities(&both).unwrap(),
            "retention round-trips the format diff identity"
        );

        let scratch_a = "Diff in /home/taisan/workspaces/.handoff/out/e-2306/inv-1162/verify-inv-1162-artifact.json-verification_argv-0-/crates/workloop-github/src/gh_cli.rs:387:\n";
        let scratch_b = "Diff in /home/taisan/workspaces/.handoff/out/e-2306/inv-1163/verify-inv-1163-artifact.json-verification_argv-0-/crates/workloop-github/src/gh_cli.rs:99:\n";
        let scratch_identity =
            normalized_failure_identities(scratch_a).expect("known scratch diff");
        assert_eq!(
            scratch_identity,
            vec![format!(
                "{FAILURE_KIND_RUSTFMT_DIFF}:crates/workloop-github/src/gh_cli.rs"
            )]
        );
        assert_eq!(
            normalized_failure_identities(scratch_b),
            Some(scratch_identity),
            "verification scratch execution/invocation roots stay volatile"
        );

        let long_path = format!("/tmp/run-aaa/src/{}/file.rs", "deep/".repeat(80));
        let long_output = diff(&long_path, 12);
        let long_raw = normalized_failure_identities(&long_output).expect("known long diff");
        assert!(
            long_raw
                .iter()
                .all(|id| id.chars().count() <= MAX_FAILURE_IDENTITY_CHARS),
            "long rustfmt path identity is bounded: {long_raw:?}"
        );
        let long_retained = failure_identities(&long_output);
        let long_reextracted = normalized_failure_identities(&long_retained.join("\n"))
            .expect("known retained long rustfmt diff");
        assert_eq!(long_reextracted, long_raw);
        assert_eq!(
            failure_identities("Diff in /tmp/run-aaa/src/a.rs:12:\n").len(),
            1
        );
    }

    #[test]
    fn retained_rust_identities_round_trip_through_normalized_extraction() {
        let output = "test tests::alpha ... FAILED\n\nerror[E0425]: cannot find value `x` in this scope\n  --> src/alpha.rs:10:5\n   |\n10 |     x\n";
        let retained = failure_identities(output);
        assert!(
            retained
                .iter()
                .any(|line| line == "test tests::alpha ... FAILED"),
            "{retained:?}"
        );
        assert!(
            retained.iter().any(|entry| entry
                == "error[E0425]: cannot find value `x` in this scope\n--> src/alpha.rs:10:5"),
            "the rustc location is retained as one paired entry with its header: {retained:?}"
        );
        let normalized = normalized_failure_identities(&retained.join("\n")).expect("known");
        assert_eq!(
            normalized,
            vec![
                diagnostic_identity(
                    Some("src/alpha.rs"),
                    "error[E0425]: cannot find value `x` in this scope"
                ),
                "rust_test:tests::alpha".to_string(),
            ]
        );
    }

    #[test]
    fn normalized_failure_identities_keeps_distinct_doctests_on_the_same_item_distinct() {
        let one =
            normalized_failure_identities("test src/lib.rs - add (line 12) ... FAILED\n").unwrap();
        let two = normalized_failure_identities(
            "test src/lib.rs - add (line 12) ... FAILED\ntest src/lib.rs - add (line 40) ... FAILED\n",
        )
        .unwrap();
        assert_eq!(
            one,
            vec!["rust_test:src/lib.rs - add (line 12)".to_string()]
        );
        assert_eq!(
            two,
            vec![
                "rust_test:src/lib.rs - add (line 12)".to_string(),
                "rust_test:src/lib.rs - add (line 40)".to_string(),
            ]
        );
        assert_ne!(one, two, "2 failing doctests are not 1 failing doctest");
    }

    #[test]
    fn retained_rust_identities_round_trip_preserves_distinct_locations_for_identical_headers() {
        // Same rustc header message at two different paths: the
        // collector must keep both paired entries, not dedupe by header.
        let output = "error[E0308]: mismatched types\n  --> src/a.rs:1:1\n   |\n\nerror[E0308]: mismatched types\n  --> src/b.rs:2:2\n";
        let raw = normalized_failure_identities(output).expect("known");
        assert_eq!(raw.len(), 2, "{raw:?}");
        let retained = failure_identities(output);
        assert_eq!(retained.len(), 2, "{retained:?}");
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(
            reextracted, raw,
            "pair-aware retention preserves both rustc locations: {retained:?}"
        );

        // Cap boundary: non-rustc diagnostics plus six rustc pairs must
        // not leave a header without its location or drop a pair when
        // the identity budget is not exceeded.
        let mut boundary = String::new();
        for index in 0..5 {
            boundary.push_str(&format!(
                "src/file{index}.ts(1,1): error TS6133: 'unused{index}' is declared but never read.\n"
            ));
        }
        for index in 0..6 {
            boundary.push_str(&format!(
                "error[E0308]: mismatched types\n  --> src/f{index}.rs:1:1\n   |\n"
            ));
        }
        let raw_boundary = normalized_failure_identities(&boundary).expect("known boundary");
        assert_eq!(raw_boundary.len(), 11, "{raw_boundary:?}");
        let retained_boundary = failure_identities(&boundary);
        assert_eq!(retained_boundary.len(), 11, "{retained_boundary:?}");
        assert!(
            retained_boundary
                .iter()
                .all(|entry| !entry.starts_with("error[") || entry.contains('\n')),
            "no rustc header is retained without its location: {retained_boundary:?}"
        );
        let reextracted_boundary =
            normalized_failure_identities(&retained_boundary.join("\n")).expect("known retained");
        assert_eq!(reextracted_boundary, raw_boundary);

        // A long rustc header is bounded in retention; re-extracting the
        // bounded excerpt must still produce the same identity as the raw
        // header (both apply the shared character bound).
        let long_header = format!(
            "error[E0425]: cannot find value `{}` in this scope",
            "x".repeat(400)
        );
        let long_output = format!("{long_header}\n  --> src/long.rs:1:1\n");
        let raw_long = normalized_failure_identities(&long_output).expect("known long header");
        let retained_long = failure_identities(&long_output);
        let reextracted_long =
            normalized_failure_identities(&retained_long.join("\n")).expect("known retained long");
        assert_eq!(reextracted_long, raw_long);

        // Blank or fail-summary lines between a rustc header and its
        // `-->` line flush the pending header without a location in both
        // raw normalization and retained re-normalization.
        for gap in [
            "error[E0425]: cannot find value `x` in this scope\n\n  --> src/gap.rs:1:1\n",
            "error[E0425]: cannot find value `x` in this scope\n# fail 1\n  --> src/gap.rs:1:1\n",
        ] {
            let raw_gap = normalized_failure_identities(gap).expect("known gap header");
            let retained_gap = failure_identities(gap);
            let reextracted_gap = normalized_failure_identities(&retained_gap.join("\n"))
                .expect("known retained gap header");
            assert_eq!(
                reextracted_gap, raw_gap,
                "pending-header flush rule matches retention: gap={gap:?} retained={retained_gap:?}"
            );
        }
    }

    #[test]
    fn long_rust_test_name_is_bounded_and_round_trips_through_retention() {
        let prefix = format!("tests::long_{}", "x".repeat(300));
        let long_a = format!("{prefix}_tail_a");
        let long_b = format!("{prefix}_tail_b");
        let output = format!("test {long_a} ... FAILED\n# fail 1\n");
        let raw = normalized_failure_identities(&output).expect("known long test");
        assert_eq!(raw.len(), 1);
        assert!(
            raw[0].chars().count() <= MAX_FAILURE_IDENTITY_CHARS,
            "normalized rust_test identity is bounded: {} chars",
            raw[0].chars().count()
        );
        let retained = failure_identities(&output);
        assert!(
            retained
                .iter()
                .any(|entry| entry.starts_with("test ") && entry.ends_with(" ... FAILED")),
            "the retained line keeps its parser marker: {retained:?}"
        );
        assert!(
            retained
                .iter()
                .all(|entry| entry.chars().count() <= MAX_FAILURE_IDENTITY_CHARS),
            "retained rust test identity is bounded: {retained:?}"
        );
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(reextracted, raw);

        let other = format!("test {long_b} ... FAILED\n# fail 1\n");
        let other_raw = normalized_failure_identities(&other).expect("known other long test");
        assert_ne!(
            raw, other_raw,
            "long names differing only after the prefix bound stay distinct"
        );
        let other_retained = failure_identities(&other);
        let other_reextracted =
            normalized_failure_identities(&other_retained.join("\n")).expect("known retained");
        assert_ne!(reextracted, other_reextracted);
    }

    #[test]
    fn rust_test_identities_include_cargo_target_source_path() {
        let output_for = |target: &str, binary: &str| {
            format!(
                "     Running {target} (target/debug/deps/{binary}-abc123)\n\nrunning 1 test\ntest it_works ... FAILED\n\ntest result: FAILED. 0 passed; 1 failed\nerror: test failed, to rerun pass `--test {binary}`\n"
            )
        };
        let a = normalized_failure_identities(&output_for("tests/a.rs", "a")).unwrap();
        let b = normalized_failure_identities(&output_for("tests/b.rs", "b")).unwrap();
        assert_eq!(a, vec!["rust_test:tests/a.rs :: it_works".to_string()]);
        assert_eq!(b, vec!["rust_test:tests/b.rs :: it_works".to_string()]);
        assert_ne!(
            a, b,
            "same test name in different cargo test targets is not equivalent"
        );

        let retained_a = failure_identities(&output_for("tests/a.rs", "a"));
        let reextracted_a =
            normalized_failure_identities(&retained_a.join("\n")).expect("known retained a");
        assert_eq!(reextracted_a, a);
        let retained_b = failure_identities(&output_for("tests/b.rs", "b"));
        let reextracted_b =
            normalized_failure_identities(&retained_b.join("\n")).expect("known retained b");
        assert_eq!(reextracted_b, b);

        // A failing doctest carries the Doc-tests crate target; the
        // cargo aggregate `doctest failed` summary is not an identity.
        let doc = "   Doc-tests demo\n\ntest src/lib.rs - add (line 1) ... FAILED\n\nerror: doctest failed, to rerun pass `--doc`\n";
        assert_eq!(
            normalized_failure_identities(doc).unwrap(),
            vec!["rust_test:demo :: src/lib.rs - add (line 1)".to_string()]
        );
        let retained_doc = failure_identities(doc);
        assert!(
            retained_doc
                .iter()
                .all(|entry| !entry.starts_with("error:")),
            "the doctest aggregate summary is never retained as an identity: {retained_doc:?}"
        );
    }

    #[test]
    fn libtest_stdout_sections_are_not_mined_for_failure_identities() {
        let output = "running 2 tests\n\
test tests::alpha ... FAILED\n\
test tests::beta ... ok\n\
\n\
failures:\n\
\n\
---- tests::alpha stdout ----\n\
thread 'tests::alpha' panicked at src/lib.rs:1:1:\n\
error[E0001]: fake diagnostic printed by captured stdout\n\
  --> src/fake.rs:1:1\n\
test fake ... FAILED\n\
thread fake panic\n\
\n\
failures:\n    tests::alpha\n\
\n\
test result: FAILED. 1 passed; 1 failed; 0 ignored\n\
error: test failed, to rerun pass `--lib`\n";
        let raw = normalized_failure_identities(output).expect("known");
        assert_eq!(raw, vec!["rust_test:tests::alpha".to_string()]);
        let retained = failure_identities(output);
        assert!(
            retained
                .iter()
                .any(|entry| entry == "test tests::alpha ... FAILED"),
            "{retained:?}"
        );
        assert!(
            retained
                .iter()
                .all(|entry| !entry.contains("fake") && !entry.contains("E0001")),
            "captured stdout content is not retained as failure identities: {retained:?}"
        );
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(reextracted, raw);
    }

    #[test]
    fn long_eslint_message_round_trips_through_retention() {
        let long_message = "x".repeat(600);
        let line = format!("  14:5  error  {long_message}  no-unused-vars\n");
        let output = format!("/repo/src/a.js\n{line}");
        let raw = normalized_failure_identities(&output).expect("known long ESLint message");
        assert_eq!(raw.len(), 1);
        assert!(raw[0].chars().count() <= MAX_FAILURE_IDENTITY_CHARS);
        let retained = failure_identities(&output);
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(
            reextracted, raw,
            "long ESLint message round-trips: {retained:?}"
        );

        let other_line = format!("  14:5  error  {}y  no-unused-vars\n", "x".repeat(600));
        let other = normalized_failure_identities(&format!("/repo/src/a.js\n{other_line}"))
            .expect("known other long ESLint message");
        assert_ne!(
            raw, other,
            "long ESLint messages differing at the tail stay distinct"
        );
    }

    #[test]
    fn long_relative_eslint_path_round_trips_through_retention() {
        let long_path = format!("src/{}/file.js", "deep/".repeat(80));
        let output = format!(
            "{long_path}\n  14:5  error  'x' is assigned a value but never used  no-unused-vars\n"
        );
        let raw = normalized_failure_identities(&output).expect("known long relative path");
        assert_eq!(raw.len(), 1);
        let retained = failure_identities(&output);
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(
            reextracted, raw,
            "long relative ESLint path round-trips: {retained:?}"
        );
    }

    #[test]
    fn long_no_slash_eslint_filename_round_trips_through_retention() {
        let long_path = format!("{}.js", "a".repeat(600));
        let output = format!(
            "{long_path}\n  14:5  error  'x' is assigned a value but never used  no-unused-vars\n"
        );
        let raw = normalized_failure_identities(&output).expect("known long filename");
        assert_eq!(raw.len(), 1);
        assert!(
            raw[0].contains("diagnostic:"),
            "path component remains in the identity: {raw:?}"
        );
        let retained = failure_identities(&output);
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(
            reextracted, raw,
            "long no-slash filename round-trips: {retained:?}"
        );
    }

    #[test]
    fn eslint_filename_with_spaces_keeps_file_context() {
        let a = normalized_failure_identities(
            "/repo/src/my file.js\n  14:5  error  'x' is unused  no-unused-vars\n",
        )
        .unwrap();
        let b = normalized_failure_identities(
            "/repo/src/other file.js\n  14:5  error  'x' is unused  no-unused-vars\n",
        )
        .unwrap();
        assert_ne!(a, b, "paths with spaces keep file context");
        assert!(a[0].contains("my file.js"), "{a:?}");
        let retained = failure_identities(
            "/repo/src/my file.js\n  14:5  error  'x' is unused  no-unused-vars\n",
        );
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(reextracted, a);

        // File paths whose leading component starts with `error` are
        // still filenames, not rustc error headers.
        let errors_a = normalized_failure_identities(
            "errors/a.js\n  14:5  error  'x' is unused  no-unused-vars\n",
        )
        .unwrap();
        let errors_b = normalized_failure_identities(
            "errors/b.js\n  14:5  error  'x' is unused  no-unused-vars\n",
        )
        .unwrap();
        assert_ne!(errors_a, errors_b);
        assert_ne!(errors_a, a);
        let root_error = normalized_failure_identities(
            "error.ts\n  14:5  error  'x' is unused  no-unused-vars\n",
        )
        .unwrap();
        assert!(root_error[0].contains("error.ts"), "{root_error:?}");
    }

    #[test]
    fn relative_no_slash_eslint_filename_with_spaces_keeps_context() {
        let a = normalized_failure_identities(
            "a file.js\n  14:5  error  'x' is unused  no-unused-vars\n",
        )
        .unwrap();
        let b = normalized_failure_identities(
            "b file.js\n  14:5  error  'x' is unused  no-unused-vars\n",
        )
        .unwrap();
        assert_ne!(a, b);
        assert_eq!(
            a,
            vec![diagnostic_identity(
                Some("a file.js"),
                "error 'x' is unused no-unused-vars"
            )]
        );
        let retained =
            failure_identities("a file.js\n  14:5  error  'x' is unused  no-unused-vars\n");
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(reextracted, a);
    }

    #[test]
    fn eslint_diagnostic_identity_is_injective_over_path_and_message() {
        let p1 = diagnostic_identity(Some("/a"), "b:c");
        let p2 = diagnostic_identity(Some("/a:b"), "c");
        assert_ne!(p1, p2, "colon in path/message must not shift the boundary");
        let with_path = diagnostic_identity(Some("p"), "m");
        let without_path = diagnostic_identity(None, "p:m");
        assert_ne!(
            with_path, without_path,
            "path variant and path-less variant cannot collide"
        );
        // Through the public ESLint extractor, paths containing colons
        // remain distinct as well.
        let a = normalized_failure_identities("/repo/a:b.js\n  14:5  error  x  rule\n").unwrap();
        let b = normalized_failure_identities("/repo/a\n  14:5  error  b.js:  error  x  rule\n")
            .unwrap();
        assert_ne!(a, b);
    }

    #[test]
    fn eslint_warning_row_before_error_keeps_file_context() {
        let output_for = |path: &str| {
            format!(
                "{path}\n  1:1  warning  'w' is unused  no-unused-vars\n  2:2  error  'x' is unused  no-unused-vars\n"
            )
        };
        let a = normalized_failure_identities(&output_for("/repo/a.js")).unwrap();
        let b = normalized_failure_identities(&output_for("/repo/b.js")).unwrap();
        assert_eq!(
            a,
            vec![diagnostic_identity(
                Some("/repo/a.js"),
                "error 'x' is unused no-unused-vars"
            )]
        );
        assert_ne!(a, b, "a warning row must not clear the file context");
        let retained = failure_identities(&output_for("/repo/a.js"));
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(reextracted, a);
    }

    #[test]
    fn normalized_failure_identities_bound_size_and_count() {
        let long_prefix = "x".repeat(600);
        let long_a = format!("not ok 1 - {long_prefix}aaaa\n# fail 1\n");
        let long_b = format!("not ok 1 - {long_prefix}bbbb\n# fail 1\n");
        let ids_a = normalized_failure_identities(&long_a).expect("long identity is known");
        let ids_b = normalized_failure_identities(&long_b).expect("long identity is known");
        assert_eq!(ids_a.len(), 1);
        assert!(
            ids_a[0].chars().count() <= MAX_FAILURE_IDENTITY_CHARS,
            "normalized identity is bounded: {} chars",
            ids_a[0].chars().count()
        );
        assert_ne!(
            ids_a, ids_b,
            "long identities differing only after the character bound keep a digest tail"
        );

        let max_ok: String = (0..MAX_FAILURE_IDENTITIES)
            .map(|i| format!("not ok {i} - failure-{i:02}\n"))
            .chain(std::iter::once("# fail 16\n".to_string()))
            .collect();
        let bounded = normalized_failure_identities(&max_ok).expect("up to cap is known");
        assert!(bounded.len() <= MAX_FAILURE_IDENTITIES);
        assert!(
            bounded
                .iter()
                .all(|id| id.chars().count() <= MAX_FAILURE_IDENTITY_CHARS)
        );
        // Duplicates over the cap do not overflow the set.
        let with_duplicates = format!("{max_ok}not ok 999 - failure-00\n");
        assert_eq!(
            normalized_failure_identities(&with_duplicates).unwrap(),
            bounded
        );

        let over_cap: String = (0..=MAX_FAILURE_IDENTITIES)
            .map(|i| format!("not ok {i} - failure-{i:02}\n"))
            .collect();
        assert!(
            normalized_failure_identities(&over_cap).is_none(),
            "an unbounded number of distinct identities is treated as unknown, not serialized"
        );
    }

    #[test]
    fn normalized_failure_identities_keep_eslint_file_context() {
        let eslint = |path: &str, line: u32| {
            format!(
                "{path}\n  {line}:5  error  'x' is assigned a value but never used  no-unused-vars\n"
            )
        };
        let a = normalized_failure_identities(&eslint("/repo/src/a.js", 14)).unwrap();
        let a_shifted = normalized_failure_identities(&eslint("/repo/src/a.js", 99)).unwrap();
        let b = normalized_failure_identities(&eslint("/repo/src/b.js", 14)).unwrap();
        assert_eq!(a, a_shifted, "line positions stay volatile");
        assert_ne!(
            a, b,
            "same ESLint message in different files is a distinct identity"
        );
        assert_eq!(
            a,
            vec![diagnostic_identity(
                Some("/repo/src/a.js"),
                "error 'x' is assigned a value but never used no-unused-vars"
            )]
        );

        let combined = format!(
            "{}{}",
            eslint("/repo/src/a.js", 14),
            eslint("/repo/src/b.js", 14)
        );
        let raw = normalized_failure_identities(&combined).unwrap();
        assert_eq!(raw.len(), 2, "{raw:?}");
        let retained = failure_identities(&combined);
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(reextracted, raw);

        let long_path = format!("/repo/{}/file.js", "deep/".repeat(80));
        let long_output = eslint(&long_path, 14);
        let long_raw = normalized_failure_identities(&long_output).expect("known long path");
        assert!(
            long_raw
                .iter()
                .all(|id| id.chars().count() <= MAX_FAILURE_IDENTITY_CHARS),
            "long ESLint file identity is bounded: {long_raw:?}"
        );
        let long_retained = failure_identities(&long_output);
        assert!(
            long_retained.iter().all(|entry| entry
                .lines()
                .all(|line| line.chars().count() <= MAX_FAILURE_IDENTITY_CHARS)),
            "long ESLint retained lines are bounded: {long_retained:?}"
        );
        let long_reextracted = normalized_failure_identities(&long_retained.join("\n"))
            .expect("known retained long ESLint");
        assert_eq!(long_reextracted, long_raw);
    }

    #[test]
    fn normalized_failure_identities_normalize_eslint_unix_formatter_failures() {
        let unix = |path: &str, line: u32, message: &str| {
            format!("{path}:{line}:5: {message} [Error/no-unused-vars]\n")
        };
        let a = normalized_failure_identities(&unix("/repo/src/a.js", 14, "'x' is unused"))
            .expect("unix ESLint failure is known");
        let shifted = normalized_failure_identities(&unix("/repo/src/a.js", 99, "'x' is unused"))
            .expect("shifted unix ESLint failure is known");
        let other_path =
            normalized_failure_identities(&unix("/repo/src/b.js", 14, "'x' is unused"))
                .expect("other path is known");
        let other_message =
            normalized_failure_identities(&unix("/repo/src/a.js", 14, "'y' is unused"))
                .expect("other message is known");
        assert_eq!(
            a, shifted,
            "line/column positions in the unix formatter are volatile"
        );
        assert_ne!(a, other_path);
        assert_ne!(a, other_message);
        assert_eq!(
            a,
            vec![diagnostic_identity(
                Some("/repo/src/a.js"),
                "'x' is unused [Error/no-unused-vars]"
            )]
        );
        let retained = failure_identities(&unix("/repo/src/a.js", 14, "'x' is unused"));
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained unix");
        assert_eq!(reextracted, a, "{retained:?}");

        let long_path = format!("/repo/{}/file.js", "deep/".repeat(80));
        let long_message = format!("'{}' is unused", "x".repeat(400));
        let long_a = unix(&long_path, 14, &long_message);
        let long_shifted = unix(&long_path, 99, &long_message);
        let long_raw =
            normalized_failure_identities(&long_a).expect("long unix ESLint failure is known");
        assert_eq!(
            normalized_failure_identities(&long_shifted).expect("long shifted is known"),
            long_raw,
            "long unix failures keep line/column volatile"
        );
        let long_retained = failure_identities(&long_a);
        assert!(
            long_retained.iter().all(|entry| entry
                .lines()
                .all(|line| line.chars().count() <= MAX_FAILURE_IDENTITY_CHARS)),
            "long unix retained lines are bounded: {long_retained:?}"
        );
        assert_eq!(
            normalized_failure_identities(&long_retained.join("\n"))
                .expect("known retained long unix"),
            long_raw
        );
    }

    #[test]
    fn eslint_unix_warning_row_is_not_a_filename_or_failure_identity() {
        assert!(
            normalized_failure_identities(
                "/repo/src/a.js:1:1: 'w' is unused [Warning/no-unused-vars]\n"
            )
            .is_none(),
            "a unix warning row alone is not a failure identity"
        );
        let warning_then_stylish = "/repo/src/a.js:1:1: 'w' is unused [Warning/no-unused-vars]\n  2:2  error  'x' is unused  no-unused-vars\n";
        let ids = normalized_failure_identities(warning_then_stylish).unwrap();
        assert_eq!(
            ids,
            vec![diagnostic_identity(
                None,
                "error 'x' is unused no-unused-vars"
            )],
            "the unix warning row must not become the following row's path: {ids:?}"
        );
        assert!(ids.iter().all(|id| !id.contains("'w' is unused")));
        let retained = failure_identities(warning_then_stylish);
        assert!(
            retained
                .iter()
                .all(|entry| !entry.contains("'w' is unused")),
            "{retained:?}"
        );
        assert_eq!(
            normalized_failure_identities(&retained.join("\n")).unwrap(),
            ids
        );

        let warning_then_unix_error = "/repo/src/a.js:1:1: 'w' is unused [Warning/no-unused-vars]\n/repo/src/b.js:2:2: 'x' is unused [Error/no-unused-vars]\n";
        assert_eq!(
            normalized_failure_identities(warning_then_unix_error).unwrap(),
            vec![diagnostic_identity(
                Some("/repo/src/b.js"),
                "'x' is unused [Error/no-unused-vars]"
            )]
        );
    }

    #[test]
    fn stored_excerpt_preserves_normalized_failure_identity_sets_up_to_cap() {
        let tap_output = |count: usize| {
            let mut out = String::new();
            for i in 0..count {
                out.push_str(&format!("not ok {i} - failure-{i:02}\n"));
            }
            out.push_str(&format!("# fail {count}\n"));
            out
        };
        let noisy = |count: usize| format!("{}{}", "noise line\n".repeat(2000), tap_output(count));
        let cost = |s: &str| s.len() as u64;
        for count in [13usize, 14, 16] {
            let output = noisy(count);
            let raw = normalized_failure_identities(&output).expect("known within cap");
            assert_eq!(raw.len(), count);
            let retained =
                retained_excerpt(&output, &failure_identities(&output), 4096, 4096, cost);
            let reextracted =
                normalized_failure_identities(&retained).expect("known retained within cap");
            assert_eq!(reextracted, raw, "count {count}: {retained:?}");
        }
        let stored_13 = {
            let output = noisy(13);
            let retained =
                retained_excerpt(&output, &failure_identities(&output), 4096, 4096, cost);
            normalized_failure_identities(&retained).unwrap()
        };
        let stored_14 = {
            let output = noisy(14);
            let retained =
                retained_excerpt(&output, &failure_identities(&output), 4096, 4096, cost);
            normalized_failure_identities(&retained).unwrap()
        };
        assert_ne!(
            stored_13, stored_14,
            "13 and 14 TAP failures stay distinct after retention"
        );

        for count in [17usize, 20] {
            let output = noisy(count);
            assert!(
                normalized_failure_identities(&output).is_none(),
                "raw over-cap output is unknown"
            );
            let identities = failure_identities(&output);
            assert!(identities.len() <= MAX_FAILURE_IDENTITIES);
            assert!(
                identities
                    .iter()
                    .any(|id| id == FAILURE_IDENTITIES_TRUNCATED_MARKER),
                "overflow carries the truncation marker: {identities:?}"
            );
            let retained = retained_excerpt(&output, &identities, 4096, 4096, cost);
            assert!(
                normalized_failure_identities(&retained).is_none(),
                "stored over-cap excerpt stays unknown (count {count}): {retained:?}"
            );
        }

        // A tight excerpt that cannot carry every identity must not
        // masquerade as a smaller known set.
        let output = tap_output(5);
        let identities = failure_identities(&output);
        let kept = retained_excerpt(&output, &identities, 60, 60, cost);
        assert!(kept.len() <= 60);
        assert!(
            normalized_failure_identities(&kept).is_none(),
            "partial identity excerpt is marked unknown: {kept:?}"
        );
    }

    #[test]
    fn stored_excerpt_keeps_long_failure_identities_distinct() {
        let cost = |s: &str| s.len() as u64;
        let long_prefix = "x".repeat(300);
        let output_for = |tail: &str| {
            format!(
                "not ok 1 - {long_prefix}{tail}\n{}# fail 1\n",
                "noise line\n".repeat(2000)
            )
        };
        let a_output = output_for("aaa");
        let b_output = output_for("bbb");
        let raw_a = normalized_failure_identities(&a_output).expect("known a");
        let raw_b = normalized_failure_identities(&b_output).expect("known b");
        assert_ne!(
            raw_a, raw_b,
            "long TAP failures differing after the bound stay distinct"
        );
        let retained_a =
            retained_excerpt(&a_output, &failure_identities(&a_output), 4096, 4096, cost);
        let retained_b =
            retained_excerpt(&b_output, &failure_identities(&b_output), 4096, 4096, cost);
        let stored_a = normalized_failure_identities(&retained_a).expect("known stored a");
        let stored_b = normalized_failure_identities(&retained_b).expect("known stored b");
        assert_eq!(stored_a, raw_a, "{retained_a:?}");
        assert_eq!(stored_b, raw_b, "{retained_b:?}");
        assert_ne!(
            stored_a, stored_b,
            "long TAP failures must not collapse to the same stored signature"
        );

        let long_ts = |tail: &str| {
            format!(
                "src/file.ts(1,1): error TS6133: {}aaa{tail}\n{}",
                "y".repeat(300),
                "noise line\n".repeat(2000)
            )
        };
        let ts_a = long_ts("1");
        let ts_b = long_ts("2");
        let ts_raw_a = normalized_failure_identities(&ts_a).expect("known TS a");
        let ts_raw_b = normalized_failure_identities(&ts_b).expect("known TS b");
        assert_ne!(ts_raw_a, ts_raw_b);
        let ts_retained_a = retained_excerpt(&ts_a, &failure_identities(&ts_a), 4096, 4096, cost);
        let ts_retained_b = retained_excerpt(&ts_b, &failure_identities(&ts_b), 4096, 4096, cost);
        let ts_stored_a = normalized_failure_identities(&ts_retained_a).expect("known stored TS a");
        let ts_stored_b = normalized_failure_identities(&ts_retained_b).expect("known stored TS b");
        assert_eq!(ts_stored_a, ts_raw_a, "{ts_retained_a:?}");
        assert_eq!(ts_stored_b, ts_raw_b, "{ts_retained_b:?}");
        assert_ne!(ts_stored_a, ts_stored_b);
    }

    #[test]
    fn retained_excerpt_keeps_target_qualified_rust_test_identity_stable() {
        let output = format!(
            "     Running tests/a.rs (target/debug/deps/a-abc123)\n{}test it_works ... FAILED\n# fail 1\n",
            "noise line\n".repeat(3000)
        );
        let raw = normalized_failure_identities(&output).expect("known rust failure");
        assert_eq!(raw, vec!["rust_test:tests/a.rs :: it_works".to_string()]);
        let cost = |s: &str| s.len() as u64;
        let kept = retained_excerpt(&output, &failure_identities(&output), 2048, 2048, cost);
        assert!(
            kept.contains("test it_works ... FAILED"),
            "the trailing window carries the raw test line: {}",
            &kept[kept.len().saturating_sub(300)..]
        );
        assert_eq!(
            normalized_failure_identities(&kept).expect("known retained rust failure"),
            raw,
            "the target-qualified block line must not gain an extra unqualified identity"
        );
    }

    #[test]
    fn retained_excerpt_separator_is_not_an_eslint_filename_context() {
        let output = format!(
            "{}  14:5  error  'x' is unused  no-unused-vars\n",
            "noise line\n".repeat(2000)
        );
        let raw = normalized_failure_identities(&output).expect("known ESLint failure");
        assert_eq!(
            raw,
            vec![diagnostic_identity(
                None,
                "error 'x' is unused no-unused-vars"
            )]
        );
        let cost = |s: &str| s.len() as u64;
        let kept = retained_excerpt(&output, &failure_identities(&output), 1024, 1024, cost);
        assert!(
            kept.contains(RETAINED_EXCERPT_SEPARATOR),
            "the excerpt uses the separator: {kept:?}"
        );
        assert_eq!(
            normalized_failure_identities(&kept).expect("known retained ESLint failure"),
            raw,
            "the separator must not become a path for following suffix rows"
        );
        assert_eq!(
            normalized_failure_identities("...\n  1:1  error  x  rule\n").unwrap(),
            vec![diagnostic_identity(None, "error x rule")]
        );
    }

    #[test]
    fn long_failure_identities_ignore_volatile_numbers_and_positions() {
        let long_tail = "x".repeat(400);
        let tap_a = format!("not ok 1 - {long_tail}tail\n# fail 1\n");
        let tap_b = format!("not ok 98765 - {long_tail}tail\n# fail 1\n");
        let tap_raw = normalized_failure_identities(&tap_a).expect("known long TAP");
        assert_eq!(
            normalized_failure_identities(&tap_b).expect("known shifted long TAP"),
            tap_raw,
            "long TAP identities ignore the volatile test number"
        );
        assert_eq!(
            normalized_failure_identities(&failure_identities(&tap_a).join("\n"))
                .expect("known retained long TAP"),
            tap_raw
        );
        let tap_other = format!("not ok 1 - {long_tail}other\n# fail 1\n");
        assert_ne!(
            normalized_failure_identities(&tap_other).expect("known other long TAP"),
            tap_raw
        );

        let long_path = format!("src/{}/file.ts", "deep/".repeat(40));
        let long_message = "y".repeat(400);
        let ts_a = format!("{long_path}(12,3): error TS6133: {long_message}tail\n");
        let ts_b = format!("{long_path}(999,42): error TS6133: {long_message}tail\n");
        let ts_raw = normalized_failure_identities(&ts_a).expect("known long TS");
        assert_eq!(
            normalized_failure_identities(&ts_b).expect("known shifted long TS"),
            ts_raw,
            "long TS identities ignore volatile line/column positions"
        );
        assert_eq!(
            normalized_failure_identities(&failure_identities(&ts_a).join("\n"))
                .expect("known retained long TS"),
            ts_raw
        );
        let ts_other = format!("{long_path}(12,3): error TS6133: {long_message}other\n");
        assert_ne!(
            normalized_failure_identities(&ts_other).expect("known other long TS"),
            ts_raw
        );

        let stylish_a = format!("  12:3  error  {long_tail}  rule\n");
        let stylish_b = format!("  999:42  error  {long_tail}  rule\n");
        let stylish_raw = normalized_failure_identities(&stylish_a).expect("known long ESLint");
        assert_eq!(
            normalized_failure_identities(&stylish_b).expect("known shifted long ESLint"),
            stylish_raw,
            "long stylish ESLint identities ignore volatile line/column positions"
        );
        assert_eq!(
            normalized_failure_identities(&failure_identities(&stylish_a).join("\n"))
                .expect("known retained long ESLint"),
            stylish_raw
        );

        let long_source = format!("src/{}/lib.rs", "deep/".repeat(40));
        let rustc_a = format!(
            "error[E0425]: cannot find value `x` in this scope\n  --> {long_source}:12:3\n"
        );
        let rustc_b = format!(
            "error[E0425]: cannot find value `x` in this scope\n  --> {long_source}:999:42\n"
        );
        let rustc_raw = normalized_failure_identities(&rustc_a).expect("known long rustc");
        assert_eq!(
            normalized_failure_identities(&rustc_b).expect("known shifted long rustc"),
            rustc_raw,
            "long rustc locations ignore volatile line/column positions"
        );
        assert_eq!(
            normalized_failure_identities(&failure_identities(&rustc_a).join("\n"))
                .expect("known retained long rustc"),
            rustc_raw
        );
    }

    #[test]
    fn context_word_durations_in_test_names_stay_distinct() {
        let five = normalized_failure_identities("not ok 1 - retries after 5s\n# fail 1\n")
            .expect("known");
        let ten = normalized_failure_identities("not ok 1 - retries after 10s\n# fail 1\n")
            .expect("known");
        assert_ne!(five, ten);
        let rust_five =
            normalized_failure_identities("test retries after 5s ... FAILED\n").expect("known");
        let rust_ten =
            normalized_failure_identities("test retries after 10s ... FAILED\n").expect("known");
        assert_ne!(rust_five, rust_ten);
    }

    #[test]
    fn libtest_stdout_truncation_marker_is_not_overflow() {
        let output = "running 1 test\ntest tests::alpha ... FAILED\n\nfailures:\n\n---- tests::alpha stdout ----\n[verification failure identities truncated]\nerror[E0001]: fake diagnostic\n\nfailures:\n    tests::alpha\n\ntest result: FAILED. 0 passed; 1 failed; 0 ignored\nerror: test failed, to rerun pass `--lib`\n";
        let raw = normalized_failure_identities(output).expect("known top-level failure");
        assert_eq!(raw, vec!["rust_test:tests::alpha".to_string()]);
        let retained = failure_identities(output);
        assert!(
            !retained
                .iter()
                .any(|id| id == FAILURE_IDENTITIES_TRUNCATED_MARKER),
            "captured stdout marker is not retention overflow: {retained:?}"
        );
        let reextracted =
            normalized_failure_identities(&retained.join("\n")).expect("known retained");
        assert_eq!(reextracted, raw);
    }

    #[test]
    fn libtest_stdout_fake_summary_with_following_diagnostics_is_ambiguous() {
        let output = "running 1 test\ntest tests::alpha ... FAILED\n\nfailures:\n\n---- tests::alpha stdout ----\nfailures:\n    fake name\nerror[E0001]: fake diagnostic\ntest fake ... FAILED\n\ntest result: FAILED. 0 passed; 1 failed; 0 ignored\n";
        assert!(
            normalized_failure_identities(output).is_none(),
            "ambiguous captured stdout summary is treated as unknown"
        );
        let retained = failure_identities(output);
        let reextracted = normalized_failure_identities(&retained.join("\n"));
        assert!(
            reextracted.is_none(),
            "retained excerpt preserves unknown ambiguity: {retained:?}"
        );
    }

    #[test]
    fn libtest_stdout_arbitrary_failures_lines_do_not_end_suppression() {
        let output = "running 1 test\ntest tests::alpha ... FAILED\n\nfailures:\n\n---- tests::alpha stdout ----\nfailures:\n    \nerror[E0001]: fake diagnostic printed by captured stdout\ntest result: fake summary\ntest fake ... FAILED\n\nfailures:\n    tests::alpha\n\ntest result: FAILED. 0 passed; 1 failed; 0 ignored\nerror: test failed, to rerun pass `--lib`\n";
        assert!(
            normalized_failure_identities(output).is_none(),
            "ambiguous failures:-shaped captured stdout is identity-unknown"
        );
        let retained = failure_identities(output);
        assert!(
            retained
                .iter()
                .all(|entry| !entry.contains("fake") && !entry.contains("E0001")),
            "{retained:?}"
        );
        assert!(
            normalized_failure_identities(&retained.join("\n")).is_none(),
            "retained excerpt preserves unknown ambiguity"
        );
    }

    #[test]
    fn stylish_message_source_position_is_not_unix_formatter() {
        let a = normalized_failure_identities(
            "/repo/src/a.js\n  14:5  error  something at 12:3: bad  rule\n",
        )
        .expect("known");
        let b = normalized_failure_identities(
            "/repo/src/a.js\n  99:2  error  something at 12:3: bad  rule\n",
        )
        .expect("known");
        assert_eq!(a, b);
        assert_eq!(
            a,
            vec![diagnostic_identity(
                Some("/repo/src/a.js"),
                "error something at 12:3: bad rule"
            )]
        );
        let other = normalized_failure_identities(
            "/repo/src/b.js\n  14:5  error  something at 12:3: bad  rule\n",
        )
        .unwrap();
        assert_ne!(a, other);
    }

    #[test]
    fn semantic_durations_in_test_names_stay_distinct() {
        let five = normalized_failure_identities("not ok 1 - handles 5s timeout\n# fail 1\n")
            .expect("known 5s failure");
        let ten = normalized_failure_identities("not ok 1 - handles 10s timeout\n# fail 1\n")
            .expect("known 10s failure");
        assert_ne!(
            five, ten,
            "duration-shaped words in a test description are not volatile execution details"
        );
        let slow = normalized_failure_identities(
            "test handles 2026-12-29T10:11:12Z regression ... FAILED\n",
        )
        .expect("known timestamped test");
        let other = normalized_failure_identities(
            "test handles 2026-12-30T11:12:13Z regression ... FAILED\n",
        )
        .expect("known other timestamped test");
        assert_ne!(
            slow, other,
            "date-shaped words in a test name stay verbatim"
        );
        // Execution-context timestamps/durations still normalize in
        // diagnostic messages (not test names/descriptions).
        let timed_a = normalized_failure_identities(
            "  14:5  error  started at 2026-12-29T10:11:12Z after 123ms  rule\n",
        )
        .unwrap();
        let timed_b = normalized_failure_identities(
            "  99:2  error  started at 2026-12-30T11:12:13Z after 456s  rule\n",
        )
        .unwrap();
        assert_eq!(timed_a, timed_b);
    }

    #[test]
    fn target_qualified_rust_identity_does_not_swallow_longer_test_name() {
        let combined = "test tests/a.rs :: foo ... FAILED\ntest foobar ... FAILED\n";
        let ids = normalized_failure_identities(combined).expect("known identities");
        assert_eq!(
            ids,
            vec![
                "rust_test:foobar".to_string(),
                "rust_test:tests/a.rs :: foo".to_string()
            ],
            "a longer distinct test name is not a duplicate of a shorter qualified name"
        );
        let retained = "test tests/a.rs :: foo ... FAILED\n...\ntest foobar ... FAILED\n";
        let ids = normalized_failure_identities(retained).expect("known retained identities");
        assert!(
            ids.iter().any(|id| id == "rust_test:foobar"),
            "the distinct extension survives: {ids:?}"
        );
    }

    #[test]
    fn error_line_that_also_matches_warning_shape_is_retained_and_normalized() {
        let line = "/repo/src/a.js:1:1:  warning  thing [Error/rule]\n";
        let ids = normalized_failure_identities(line).expect("mixed-shape error is known");
        assert!(!ids.is_empty());
        let retained = failure_identities(line);
        assert!(
            !retained.is_empty(),
            "collector retains the mixed-shape error"
        );
        assert_eq!(
            normalized_failure_identities(&retained.join("\n")).expect("known retained"),
            ids,
            "warning-before-error ordering matches retained collection"
        );
    }

    #[test]
    fn indented_rustc_error_bracket_and_test_lines_in_captured_stdout_are_not_identities() {
        let output = "    error[E0001]: fake diagnostic from captured stdout\n    --> src/fake.rs:1:1\n    test tests::fake ... FAILED\n# tests 1\n# pass 0\n# fail 1\n";
        assert!(
            normalized_failure_identities(output).is_none(),
            "indented captured stdout noise never becomes an identity"
        );
        let retained = failure_identities(output);
        assert!(
            retained
                .iter()
                .all(|entry| !entry.contains("fake diagnostic") && !entry.contains("tests::fake")),
            "indented rust lines are not retained as failure identities: {retained:?}"
        );
    }
}
