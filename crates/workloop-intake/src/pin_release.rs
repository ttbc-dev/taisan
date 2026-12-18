//! The operator pin release (#789, `docs/intake-identity-storage.md`):
//! `taisan release-proposal`. A selector proposal's saved `submit`
//! decision pins its replay identity forever — once the recorded Work
//! reaches a terminal state the pin still replays the dead decision,
//! and the proposal can never mint again. The commands ledger is
//! append-only, so the release does not delete the pin: it records an
//! immutable [`IntakePinRelease`] row that advances the family's
//! effective replay key to `base#r<N>`, the key the next identical
//! proposal submits under and is decided fresh. Re-minting is always
//! operator-explicit — no scheduler tick, recovery pass, or admission
//! path writes a release — so a released family gains exactly one new
//! pin generation per recorded operator action, never a silent
//! retry loop.

use std::fmt;

use workloop_core::command::CommandDecision;
use workloop_core::domain::{Actor, Origin, WorkId};
use workloop_core::store::{
    Effect, IntakePinRelease, Store, StoreError, release_base_key, released_replay_key,
};
use workloop_selector::admission;
use workloop_store::sqlite::SqliteStore;

/// Which pin the operator named for release.
#[derive(Debug)]
pub enum PinTarget {
    /// The exact replay identity — the family's base
    /// `proposal/<selector_id>:<proposal_key>` or its current
    /// `base#r<N>` effective key.
    ReplayKey(String),
    /// The Work the pinned accepted decision minted — resolved to the
    /// `proposal/` key the decision is stored under.
    Work(WorkId),
}

/// A recorded pin release plus the identity it mints.
#[derive(Debug)]
pub struct PinRelease {
    /// The durable release record.
    pub record: IntakePinRelease,
    /// The replay key the family's next identical proposal submits
    /// under (`base_key#r<generation>`).
    pub next_replay_key: String,
}

/// One decided `proposal/` pin as `release-proposal --list` reports
/// it — the pool-exhaustion view the issue asks operators to have:
/// which replay identities are pinned by dead decisions, and which
/// releases already superseded them.
#[derive(Debug)]
pub struct ProposalPin {
    /// The decided replay identity. A `#<digest>` idempotency-conflict
    /// key or a `#r<N>` released-generation key may appear.
    pub replay_key: String,
    /// The family this key belongs to.
    pub base_key: String,
    /// `"accepted"` or `"rejected"` — the saved decision's status.
    pub decision: &'static str,
    /// The Work the decision minted, when it accepted.
    pub work_id: Option<WorkId>,
    /// Whether the minted Work still holds a nonterminal Execution —
    /// `None` for rejection pins and workless accepts.
    pub work_live: Option<bool>,
    /// The family's current effective replay key — equal to
    /// `replay_key` while this pin is live, ahead of it once a
    /// release superseded it.
    pub effective_key: String,
}

/// Why a pin release refused. Every variant is bounded and
/// payload-free.
#[derive(Debug)]
pub enum PinReleaseError {
    /// Not a `proposal/` replay identity, or a form that can never be
    /// a releasable pin (a `#<digest>` idempotency-conflict key).
    NotAProposalPin { replay_key: String },
    /// No saved decision exists under the named key for this
    /// installation actor.
    UnknownPin { replay_key: String },
    /// The named pin was already superseded — the family moved to the
    /// returned effective key.
    AlreadyReleased {
        replay_key: String,
        effective_key: String,
    },
    /// No selector pin's saved decision minted this Work.
    WorkNotPinned { work_id: WorkId },
    /// The pinned Work still holds a nonterminal Execution — release
    /// waits for terminal settlement.
    WorkLive { work_id: WorkId },
    /// A concurrent release won the family's next generation.
    Conflict { replay_key: String },
    /// A store fault.
    Store(StoreError),
}

impl fmt::Display for PinReleaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotAProposalPin { replay_key } => {
                write!(f, "{replay_key} is not a releasable proposal pin")
            }
            Self::UnknownPin { replay_key } => {
                write!(f, "no saved decision exists under {replay_key}")
            }
            Self::AlreadyReleased {
                replay_key,
                effective_key,
            } => write!(
                f,
                "pin {replay_key} is already superseded; the family's live key is {effective_key}"
            ),
            Self::WorkNotPinned { work_id } => {
                write!(f, "no selector pin's saved decision minted {}", work_id.0)
            }
            Self::WorkLive { work_id } => {
                write!(f, "work {} still holds a nonterminal execution", work_id.0)
            }
            Self::Conflict { replay_key } => {
                write!(f, "a concurrent release superseded {replay_key} first")
            }
            Self::Store(e) => write!(f, "{e}"),
        }
    }
}

impl std::error::Error for PinReleaseError {}

impl From<StoreError> for PinReleaseError {
    fn from(e: StoreError) -> Self {
        Self::Store(e)
    }
}

/// Release one proposal pin: validate the named identity against the
/// durable truth, then append the release record. The apply-time
/// check inside the store's transaction re-derives the family's live
/// key and next generation, so a concurrent release is a conflict,
/// never a torn family.
///
/// An accepted pin releases only a settled Work — the recorded
/// decision's Work must hold no nonterminal Execution. A rejection
/// pin needs no such gate: it minted nothing to protect. Releasing
/// never tears down the pinned decision itself: replay under the
/// released key stays verbatim forever, for recovery and audit.
pub fn release_proposal_pin(
    store: &SqliteStore,
    actor: &Actor,
    target: PinTarget,
    now_unix_seconds: i64,
) -> Result<PinRelease, PinReleaseError> {
    let origin = Origin(admission::SELECTOR_ORIGIN.into());
    let released_key = match &target {
        PinTarget::ReplayKey(key) => {
            // A releasable pin is a `proposal/` replay identity whose
            // recovered base carries no `#` — a `#<digest>` conflict
            // key or a foreign key is never a family.
            if !key.starts_with(admission::REPLAY_KEY_PREFIX) || release_base_key(key).contains('#')
            {
                return Err(PinReleaseError::NotAProposalPin {
                    replay_key: key.clone(),
                });
            }
            key.clone()
        }
        PinTarget::Work(work_id) => store
            .transact_deferred(|tx| tx.decision_key_for_work(&origin, actor, work_id))?
            .map(|(key, _)| key)
            .ok_or_else(|| PinReleaseError::WorkNotPinned {
                work_id: work_id.clone(),
            })?,
    };
    let base_key = release_base_key(&released_key).to_string();

    // The pin must exist and must still be the family's live key — a
    // superseded pin releases nothing a second time.
    let decision = store
        .transact_deferred(|tx| tx.stored_decision(&origin, actor, &released_key))?
        .ok_or_else(|| PinReleaseError::UnknownPin {
            replay_key: released_key.clone(),
        })?
        .1;
    let family_len =
        store.transact_deferred(|tx| Ok(tx.pin_releases(&origin, actor, &base_key)?.len()))? as u64;
    let effective_key = released_replay_key(&base_key, family_len);
    if released_key != effective_key {
        return Err(PinReleaseError::AlreadyReleased {
            replay_key: released_key,
            effective_key,
        });
    }

    // An accepted pin releases only a settled Work: a live Execution
    // means the proposal's Work may still run, and re-minting it
    // would duplicate the lane.
    let (released_command_id, released_work_id) = match &decision {
        CommandDecision::Accepted {
            command_id,
            work_id,
            ..
        } => {
            let work_id = work_id.clone().ok_or_else(|| {
                PinReleaseError::Store(StoreError::Internal {
                    detail: "accepted proposal decision carries no work".into(),
                })
            })?;
            let live = store.transact_deferred(|tx| tx.active_execution(&work_id))?;
            if live.is_some() {
                return Err(PinReleaseError::WorkLive { work_id });
            }
            (command_id.clone(), Some(work_id))
        }
        CommandDecision::Rejected { command_id, .. } => (command_id.clone(), None),
    };

    let key_for_conflict = released_key.clone();
    let release = store
        .transact(|tx| {
            // Re-checked inside the write transaction, before the
            // release id and event tick are allocated: a Retry that
            // committed a new Execution between the pre-check above
            // and this transaction's begin is visible here, so the
            // race lands the same typed refusal — and the refusal
            // commits nothing, no counter bump or phantom tick.
            if let Some(work_id) = &released_work_id
                && tx.active_execution(work_id)?.is_some()
            {
                return Ok(Err(PinReleaseError::WorkLive {
                    work_id: work_id.clone(),
                }));
            }
            let release = IntakePinRelease {
                release_id: tx.alloc_id("pin-release")?,
                origin: origin.clone(),
                actor: actor.clone(),
                base_key,
                released_key,
                generation: family_len + 1,
                released_command_id,
                released_work_id,
                recorded_seq: tx.alloc_seq()?,
                recorded_unix_seconds: now_unix_seconds,
            };
            tx.apply(&Effect::ReleaseProposalPin {
                release: release.clone(),
            })?;
            Ok(Ok(release))
        })
        .map_err(|e| match e {
            // The apply-time guard re-derives the family's live pin:
            // a conflict here means a concurrent release (or a store
            // that disagrees about the decision) won the generation.
            StoreError::ConstraintConflict { .. } | StoreError::StateConflict { .. } => {
                PinReleaseError::Conflict {
                    replay_key: key_for_conflict,
                }
            }
            e => PinReleaseError::Store(e),
        })??;
    let next_replay_key = released_replay_key(&release.base_key, release.generation);
    Ok(PinRelease {
        record: release,
        next_replay_key,
    })
}

/// Every decided `proposal/` pin for this installation actor,
/// bounded by `limit` like every other evidence list — the operator's
/// pool-exhaustion view: which replay identities a dead decision pins
/// (`work_live == Some(false)` is the re-mintable set), which still
/// hold live work, and which a release already superseded.
pub fn proposal_pins(
    store: &SqliteStore,
    actor: &Actor,
    limit: u32,
) -> Result<Vec<ProposalPin>, StoreError> {
    let origin = Origin(admission::SELECTOR_ORIGIN.into());
    store.transact_deferred(|tx| {
        let keys =
            tx.decided_idempotency_keys(&origin, actor, admission::REPLAY_KEY_PREFIX, limit)?;
        let mut pins = Vec::with_capacity(keys.len());
        for key in keys {
            let Some((_, decision)) = tx.stored_decision(&origin, actor, &key)? else {
                continue;
            };
            let base_key = release_base_key(&key).to_string();
            let effective_key = released_replay_key(
                &base_key,
                tx.pin_releases(&origin, actor, &base_key)?.len() as u64,
            );
            let (status, work_id, work_live) = match &decision {
                CommandDecision::Accepted { work_id, .. } => {
                    let live = match work_id {
                        Some(w) => Some(tx.active_execution(w)?.is_some()),
                        None => None,
                    };
                    ("accepted", work_id.clone(), live)
                }
                CommandDecision::Rejected { .. } => ("rejected", None, None),
            };
            pins.push(ProposalPin {
                replay_key: key,
                base_key,
                decision: status,
                work_id,
                work_live,
                effective_key,
            });
        }
        Ok(pins)
    })
}
