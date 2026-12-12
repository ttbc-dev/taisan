//! Explicit escalation for a scoped permission that overlaps a global
//! forbidden rule.
//!
//! A scope may grant a path while an installation-wide rule forbids it.
//! Neither side can be silently weakened: the verifier must not retry the
//! same unchanging pair forever. This module records the conflict as one
//! deterministic escalation record so the operator decision is visible and
//! a re-observation deduplicates instead of re-waking the run.
//!
//! This module owns the record, not the matching. Path resolution —
//! lexical normalization, symlink resolution, glob support — lives in
//! `workloop-config`'s canonical scope matcher (`scope::evaluate_path`,
//! `PathScope`), which is the single resolver deciding whether a grant
//! and a forbidden rule both cover a path. A second lexical-only resolver
//! here would miss spellings the canonical matcher catches (a symlinked
//! prefix needs filesystem reads) and would derive a different
//! `escalation_id` for the same conflict, breaking re-observation
//! deduplication — so callers resolve through the canonical matcher and
//! only build the record here.

use serde::{Deserialize, Serialize};

use crate::domain::{canonical_json, sha256_hex};

/// Schema version of the escalation record.
pub const POLICY_CONFLICT_SCHEMA_VERSION: u32 = 1;

/// One scoped grant: an operator (or an issue/request scope) permitted a
/// path that a global rule may also cover.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopedPermission {
    /// The scope that granted the permission (issue, request, role, ...).
    pub scope: String,
    /// The path or path rule the scope granted.
    pub allowed_path: String,
}

/// The explicit record for a scoped-permission/global-forbidden conflict.
/// `escalation_id` is deterministic over the pair, so observing the same
/// conflict again yields the same record rather than a fresh retry loop.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyConflictEscalation {
    pub schema_version: u32,
    pub escalation_id: String,
    /// The normalized path the decision concerns.
    pub path: String,
    /// The scoped permission that matched.
    pub scoped_permission: String,
    /// The global forbidden rule that matched.
    pub global_forbidden: String,
    /// Human-facing explanation of why this needs an operator decision.
    pub reason: String,
    /// The decision the operator must make.
    pub decision_needed: String,
}

impl PolicyConflictEscalation {
    /// Build the deterministic record for one path/rule conflict.
    ///
    /// `path` is the canonical spelling the scope matcher produced
    /// (`workloop-config`'s `display_path`); it is recorded verbatim —
    /// the identity is defined over exactly the triple the caller
    /// established, encoded as canonical JSON so field boundaries can
    /// never alias.
    pub fn new(path: &str, scoped_permission: &str, global_forbidden: &str) -> Self {
        let escalation_id = sha256_hex(
            "policy-conflict-v1",
            &canonical_json(&serde_json::json!({
                "path": path,
                "scoped_permission": scoped_permission,
                "global_forbidden": global_forbidden,
            })),
        );
        Self {
            schema_version: POLICY_CONFLICT_SCHEMA_VERSION,
            escalation_id,
            path: path.to_string(),
            scoped_permission: scoped_permission.to_string(),
            global_forbidden: global_forbidden.to_string(),
            reason: "the scoped permission grants a path that a global forbidden rule also \
                     covers; the pair cannot be retried to a different outcome"
                .to_string(),
            decision_needed: "decide whether to narrow the scoped permission or change the \
                              global forbidden rule"
                .to_string(),
        }
    }
}

/// Build the escalation record directly when the caller has already
/// established — through the canonical scope matcher — that both a
/// scoped grant and a global rule match. `path` must be the matcher's
/// canonical spelling for the candidate (the `Escalate` record's
/// `path`, equivalently `display_path(root, candidate)`): this
/// function never re-normalizes it. A second lexical fold here would
/// derive a different `escalation_id` than the matcher's own record
/// for the same conflict, breaking re-observation deduplication.
pub fn escalation_for_conflict(
    path: &str,
    scoped_permission: &str,
    global_forbidden: &str,
) -> PolicyConflictEscalation {
    PolicyConflictEscalation::new(path, scoped_permission, global_forbidden)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_established_conflict_records_the_pair() {
        let record = escalation_for_conflict("secret/file", "secret", "secret/file");
        assert_eq!(record.path, "secret/file");
        assert_eq!(record.scoped_permission, "secret");
        assert_eq!(record.global_forbidden, "secret/file");
        assert!(!record.escalation_id.is_empty());
    }

    #[test]
    fn the_escalation_id_is_stable_for_the_same_pair() {
        let a = escalation_for_conflict("secret/file", "secret", "secret/file");
        let b = escalation_for_conflict("secret/file", "secret", "secret/file");
        assert_eq!(a.escalation_id, b.escalation_id);
        assert_eq!(a.schema_version, POLICY_CONFLICT_SCHEMA_VERSION);
    }

    #[test]
    fn the_record_path_is_the_callers_canonical_spelling() {
        // A `..` the canonical resolver left verbatim is recorded as
        // spelled, never folded — folding would derive a different id
        // than the matcher's own record for the same conflict.
        let record = escalation_for_conflict("missing/../secret", "secret", "secret");
        assert_eq!(record.path, "missing/../secret");
        let direct = PolicyConflictEscalation::new("missing/../secret", "secret", "secret");
        assert_eq!(record.escalation_id, direct.escalation_id);
    }

    #[test]
    fn distinct_conflict_triples_never_share_an_id() {
        // A leading `..` is part of the identity, not folded away.
        assert_ne!(
            escalation_for_conflict("../a", "p", "r").escalation_id,
            escalation_for_conflict("a", "p", "r").escalation_id
        );
        // Fields carrying the former join separator cannot alias
        // across a field boundary.
        assert_ne!(
            escalation_for_conflict("a\nb", "c", "d").escalation_id,
            escalation_for_conflict("a", "b\nc", "d").escalation_id
        );
    }
}
