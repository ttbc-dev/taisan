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
    /// long: matching happens on the trimmed prefix and the retained
    /// identity is bounded to [`MAX_FAILURE_IDENTITY_CHARS`].
    pub fn push_line(&mut self, raw: &str) {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return;
        }
        let normalized = bound_identity(trimmed);
        if is_tap_not_ok(&normalized) {
            push_unique(&mut self.tap_not_ok, normalized, MAX_TAP_NOT_OK_IDENTITIES);
        } else if is_fail_summary(&normalized) {
            push_unique(
                &mut self.fail_summary,
                normalized,
                MAX_FAIL_SUMMARY_IDENTITIES,
            );
        } else if is_diagnostic(&normalized) {
            push_unique(&mut self.diagnostics, normalized, MAX_DIAGNOSTIC_IDENTITIES);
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

fn push_unique(bucket: &mut Vec<String>, line: String, cap: usize) {
    if bucket.len() < cap && !bucket.contains(&line) {
        bucket.push(line);
    }
}

fn bound_identity(line: &str) -> String {
    if line.chars().count() <= MAX_FAILURE_IDENTITY_CHARS {
        return line.to_string();
    }
    let cut = line
        .char_indices()
        .nth(MAX_FAILURE_IDENTITY_CHARS)
        .map(|(i, _)| i)
        .unwrap_or(line.len());
    format!("{}…", &line[..cut])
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
    if let Some(pos) = line.find("error TS") {
        let after = &line[pos + "error TS".len()..];
        if after.chars().next().is_some_and(|c| c.is_ascii_digit()) {
            return true;
        }
    }
    // ESLint stylish/unix formatters and compiler diagnostics.
    line.contains("  error  ") || line.contains(" [Error/") || line.starts_with("error[")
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
        let probe = id.strip_suffix('…').unwrap_or(id);
        probe.is_empty() || output.contains(probe)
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
}
