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

/// Maximum number of failure identity lines retained from one command
/// output.
pub const MAX_FAILURE_IDENTITIES: usize = 16;
/// Per-line character bound — a failing test name or compiler
/// diagnostic is useful as an identity, never as an unbounded echo.
pub const MAX_FAILURE_IDENTITY_CHARS: usize = 240;
/// Separator placed between retained failure identities and the
/// trailing output window so the excerpt is readable and clearly not
/// one contiguous slice of the command output.
pub const RETAINED_EXCERPT_SEPARATOR: &str = "\n...\n";

const MAX_TAP_NOT_OK_IDENTITIES: usize = 12;
const MAX_FAIL_SUMMARY_IDENTITIES: usize = 4;
const MAX_DIAGNOSTIC_IDENTITIES: usize = 12;

/// Bounded line classifier for failure identities. Streaming callers
/// feed bounded lines one at a time; in-memory callers use
/// [`failure_identities`].
#[derive(Debug, Default)]
pub struct FailureIdentityCollector {
    tap_not_ok: Vec<String>,
    fail_summary: Vec<String>,
    diagnostics: Vec<String>,
}

impl FailureIdentityCollector {
    /// Feed one line of recorded output. The line may be arbitrarily
    /// long: matching happens on the whole trimmed line and the
    /// retained identity is bounded to [`MAX_FAILURE_IDENTITY_CHARS`].
    pub fn push_line(&mut self, raw: &str) {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return;
        }
        // Classify the trimmed line before bounding it: a long
        // diagnostic's marker (`error TS`, `  error  `) can sit past
        // the character bound, and the bounded identity must still be
        // retained.
        if is_tap_not_ok(trimmed) {
            push_unique(
                &mut self.tap_not_ok,
                bound_identity(trimmed),
                MAX_TAP_NOT_OK_IDENTITIES,
            );
        } else if is_fail_summary(trimmed) {
            push_unique(
                &mut self.fail_summary,
                bound_identity(trimmed),
                MAX_FAIL_SUMMARY_IDENTITIES,
            );
        } else if is_diagnostic(trimmed) {
            push_unique(
                &mut self.diagnostics,
                bound_identity(trimmed),
                MAX_DIAGNOSTIC_IDENTITIES,
            );
        }
    }

    /// Finish the scan, ordering identities by diagnostic priority:
    /// failing test lines first, then the `# fail` summary, then
    /// lint/compiler diagnostics.
    pub fn finish(self) -> Vec<String> {
        let mut out = Vec::with_capacity(MAX_FAILURE_IDENTITIES);
        for line in self
            .tap_not_ok
            .into_iter()
            .chain(self.fail_summary)
            .chain(self.diagnostics)
        {
            if out.len() >= MAX_FAILURE_IDENTITIES {
                break;
            }
            if !out.contains(&line) {
                out.push(line);
            }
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
    for line in first.iter().chain(second.iter()) {
        collector.push_line(line);
    }
    collector.finish()
}

/// Stable kind marker for a TAP `not ok` failure line.
pub const FAILURE_KIND_TAP_NOT_OK: &str = "tap_not_ok";
/// Stable kind marker for a lint/compiler diagnostic failure line.
pub const FAILURE_KIND_DIAGNOSTIC: &str = "diagnostic";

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
    for raw in output.lines() {
        let line = raw.trim();
        if line.is_empty() || is_fail_summary(line) {
            continue;
        }
        if is_tap_not_ok(line) {
            saw_failure_line = true;
            identities.insert(normalized_tap_identity(line)?);
        } else if is_diagnostic(line)
            || (line.starts_with("error:")
                && !raw.starts_with(char::is_whitespace)
                && !line.ends_with('|'))
        {
            saw_failure_line = true;
            identities.insert(normalized_diagnostic_identity(line)?);
        }
    }
    if saw_failure_line && !identities.is_empty() {
        Some(identities.into_iter().collect())
    } else {
        None
    }
}

fn normalized_tap_identity(line: &str) -> Option<String> {
    let rest = line.strip_prefix("not ok")?.trim_start();
    let rest = strip_leading_digits(rest).trim_start();
    let rest = rest
        .strip_prefix('-')
        .map_or(rest, |after| after.trim_start());
    let description = normalize_volatile(strip_tap_directive(rest.trim()));
    if description.is_empty() {
        return None;
    }
    Some(format!("{FAILURE_KIND_TAP_NOT_OK}:{description}"))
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

fn normalized_diagnostic_identity(line: &str) -> Option<String> {
    if let Some(pos) = error_ts_marker_start(line) {
        let path = normalize_diagnostic_path(line[..pos].trim());
        let message = normalize_volatile(line[pos..].trim());
        if message.is_empty() {
            return None;
        }
        let identity = if path.is_empty() {
            format!("{FAILURE_KIND_DIAGNOSTIC}:{message}")
        } else {
            format!("{FAILURE_KIND_DIAGNOSTIC}:{path}:{message}")
        };
        return Some(identity);
    }
    let rest = strip_leading_line_col(line);
    let identity = normalize_volatile(rest);
    if identity.is_empty() {
        return None;
    }
    Some(format!("{FAILURE_KIND_DIAGNOSTIC}:{identity}"))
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
    while i < input.len() {
        let boundary_before = prev.is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_');
        if boundary_before
            && let Some(end) = timestamp_end(bytes, i)
            && boundary_after(bytes, end)
        {
            out.push_str("<timestamp>");
            i = end;
            prev = Some('>');
            continue;
        }
        if boundary_before
            && let Some(end) = time_end(bytes, i)
            && boundary_after(bytes, end)
        {
            out.push_str("<time>");
            i = end;
            prev = Some('>');
            continue;
        }
        let ch = input[i..].chars().next().expect("non-empty remainder");
        out.push(ch);
        i += ch.len_utf8();
        prev = Some(ch);
    }
    out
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
    while i < input.len() {
        let boundary_before = prev.is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_');
        if boundary_before
            && input.as_bytes()[i].is_ascii_digit()
            && let Some(end) = duration_end(input, i)
        {
            out.push_str("<duration>");
            i = end;
            prev = Some('>');
            continue;
        }
        let ch = input[i..].chars().next().expect("non-empty remainder");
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

fn push_unique(bucket: &mut Vec<String>, line: String, cap: usize) {
    if bucket.len() < cap && !bucket.contains(&line) {
        bucket.push(line);
    }
}

fn bound_identity(line: &str) -> String {
    if line.chars().count() <= MAX_FAILURE_IDENTITY_CHARS {
        return line.to_string();
    }
    let prefix_cut = line
        .char_indices()
        .nth(MAX_FAILURE_IDENTITY_CHARS - 1)
        .map(|(i, _)| i)
        .unwrap_or(line.len());
    // A TAP/summary identity carries its marker at the start; a
    // long diagnostic's marker (`error TS`, `  error  `) can sit past
    // or straddle the prefix window. Keep a bounded path head plus a
    // bounded window starting at the marker so the retained identity
    // still identifies the file and re-classifies on a later trim
    // (evidence body -> prompt) instead of silently disappearing.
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
                .saturating_sub(2);
            let window = line[marker..]
                .char_indices()
                .nth(window_chars)
                .map(|(i, _)| &line[marker..marker + i])
                .unwrap_or(&line[marker..]);
            return format!("{head}…{window}…");
        }
    }
    format!("{}…", &line[..prefix_cut])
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
    // fast path instead of being needlessly rewritten.
    let all_identities_present = identities.iter().all(|id| {
        let id = id.trim();
        let id = id.strip_prefix('…').unwrap_or(id);
        let probe = id.strip_suffix('…').unwrap_or(id);
        probe.is_empty()
            || output.contains(probe)
            || (probe.contains('…')
                && probe
                    .split('…')
                    .filter(|part| !part.is_empty())
                    .all(|part| output.contains(part)))
    });
    if all_identities_present && output.len() <= raw_budget && cost(output) <= cost_budget {
        return output.to_string();
    }

    let sep = RETAINED_EXCERPT_SEPARATOR;
    let sep_cost = cost(sep);
    let sep_len = sep.len();

    let mut block = String::new();
    for identity in identities {
        let identity = identity.trim();
        if identity.is_empty() || block.split('\n').any(|line| line == identity) {
            continue;
        }
        let candidate = if block.is_empty() {
            identity.to_string()
        } else {
            format!("{block}\n{identity}")
        };
        if candidate.len() <= raw_budget && cost(&candidate) <= cost_budget {
            block = candidate;
        } else if block.is_empty() {
            let fitted = truncate_prefix_to_budget(identity, cost_budget, raw_budget, &cost);
            if !fitted.is_empty() {
                block = fitted;
            }
            break;
        } else {
            break;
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
            output.push_str(&format!("not ok {i} - {}\n", "x".repeat(500)));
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
        let first = "not ok 1 - starts in /tmp/run-aaa/work/a.test.js at 2026-12-29T10:11:12Z after 123ms (issue #249 review)\n# fail 1\n";
        let second = "not ok 77 - starts in /tmp/run-bbb/work/a.test.js at 2026-12-29 10:11:13Z after 456s (issue #249 review)\n# fail 1\n";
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
}
