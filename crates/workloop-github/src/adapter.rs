//! The real GitHub integration adapter: the same port the slice-0
//! fixture implements ([`crate::port::IntegrationPort`]) — inbound
//! `ingest(Observation)`, outbound recorded `HostActionIntent`s —
//! with every GitHub call made through the [`crate::api::GitHubApi`]
//! transport seam.
//!
//! Contract points this adapter holds (docs/module-contracts.md,
//! docs/decisions.md, docs/github-adapter-mapping.md):
//!
//! - **Webhook deliveries** carry their transport GUID as the
//!   `source_event_id`; a redelivery deduplicates to one recorded
//!   effect. A delivery is always followed by a fresh read of the
//!   current head, so a delayed delivery for an old head leaves its
//!   own fact as evidence for *its* revision while the recorded
//!   current head never moves backward.
//! - **Check and review facts** carry the exact head they examined —
//!   the check run's SHA and the review's `commit_id` — never the
//!   change's current head, so a newer head inherits nothing.
//! - **Review findings come from the findings surface**: a complete
//!   review round is claimed only after `review_findings` answered,
//!   carrying every finding examined at the review's head plus one
//!   occurrence per change-requesting review. A webhook delivery for a
//!   review records partial evidence (the event carries no findings)
//!   while the fresh review read behind that delivery records the
//!   host's current review state; a failed findings read records the
//!   review `unavailable` — an empty clean round is never invented.
//! - **Head-bound writes** (`update_change_request`,
//!   `post_comment`) re-read the head immediately before writing; a
//!   mismatch against `expected_head` aborts before any write and
//!   records `failed` plus a fresh `change_head` Observation. v0.1
//!   never re-issues an action automatically — a terminal receipt is
//!   terminal.
//! - **An unknown GitHub result** is recorded `unknown`, stays
//!   outstanding, and is never retried by a later drain; only
//!   [`GitHubAdapter::reconcile_outstanding`] resolves it, by action
//!   ID, against the host's current state.
//! - **Merge is outside the adapter**: no `HostAction` and no
//!   [`crate::api::GitHubApi`] operation can merge; `succeeded` turns
//!   on evidence, never on a merge.

use std::collections::{BTreeSet, HashMap, HashSet, hash_map::Entry};
use std::time::{Duration, Instant};

use workloop_core::coverage::{CoverageReport, ScanBounds};
use workloop_core::domain::{
    ExecutionId, ExecutionState, PollTarget, WorkId, canonical_json, new_id, sha256_hex,
};
use workloop_core::identity::{
    ActorRole, ChangeRequestId, ChangeRequestRef, CommitRevision, CredentialRef, DiffTarget,
    HostActorId, HostActorRef, HostCapability, HostInstanceId, RepositoryRef, RoleBinding,
    SourceSnapshot, canonical_host_instance,
};
use workloop_core::mergeability::{
    MAX_CONFLICT_RECHECKS_PER_PASS, MAX_MERGE_CHECKS_PER_PASS, MAX_MERGE_RECHECKS_PER_PASS,
    MergeabilityState, bound_conflict_paths, bound_reason_text,
};
use workloop_core::observation::{
    BranchState, CapabilityEntry, CapabilityState, CheckConclusion, Completeness, DeliveryId,
    DeliveryScope, HostActionStatus, IssueState, NormalizedEffectFact, Observation,
    ObservationFact, OccurrenceInput, ReadSubject, RefRelation,
};
use workloop_core::store::{
    Effect, HostAction, HostActionIntent, OutboxHoldKind, Store, StoreError,
};
use workloop_core::work::{
    IngestReceipt, IntentWriteGate, WorkloopConfig, gate_intent_write, handle_observation,
    reviewer_actor_mismatch_reason,
};

use crate::api::{
    ApiError, GitHubApi, PermissionEvidence, PullState, ReadyAttribution, RemoteMergeability,
    RemotePull, RemoteReview, RemoteReviewFinding, RemoteReviewThread, RemoteThreadComment,
    RepositoryPermissions, TRANSPORT_UNSUPPORTED_PREFIX,
};
use crate::credential::{
    AccessLevel, CredentialError, CredentialProviders, ResolvedCredential, resolve_credential,
};

/// Which credential a capability probe binds before reading
/// permissions.
enum ProbeCredential {
    /// The publication role's resolved credential.
    Resolved(ResolvedCredential),
    /// The ambient login — the shared `default` slot or no book.
    Ambient,
    /// The bound slot cannot resolve — the probe reads nothing.
    Unresolvable,
}

/// One Work bound to a change: its own service cursor and its own merge
/// evidence slot — a shared change still records per-work state, it
/// just costs the pass one remote read.
struct MergeMember {
    work_id: WorkId,
    /// The member's recorded merge evidence `(head, base, target)` —
    /// durable proof that needs no pull re-read.
    recorded: Option<(CommitRevision, CommitRevision, String)>,
}

/// #744: the worklist is derived per change, not per (Work, change)
/// pair — several Works bound to the same pull produce one candidate,
/// so the deferred remainder names each change once and one remote read
/// services every bound Work.
struct MergeCandidate {
    /// The least-recently-serviced member's record position, shared
    /// across recorded merges and unmerged pairs.
    key: (i64, i64),
    change: ChangeRequestRef,
    members: Vec<MergeMember>,
}

/// Pass-wide merge-recheck budgets and the already-scanned target map,
/// carried across individual merge candidates by the fair scheduler.
struct MergeRecheckState {
    scanned_targets: HashMap<String, CommitRevision>,
    merge_scans: usize,
    rechecked: usize,
    merge_checks: usize,
    check_epoch: String,
}

/// The scheduling class of one source-refresh poll task (#885).
///
/// Progress-critical observations (live change-pair refreshes carrying
/// target-branch revision, head, CI checks, reviews and conflict-repair
/// sources; live merge/settlement observations) lead the bounded pass.
/// Live intake issue-source reads follow, and historical maintenance
/// (terminal-Work merge checks and scans) is bounded by a fair share and
/// a durable per-pass rotation so it can never be starved either.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PollClass {
    Progress,
    Intake,
    Maintenance,
}

/// Recorded merges grouped by `(repository, target_branch)`: one fresh
/// target-branch read and one sibling-conflict scan serve every merged
/// change on that branch in the pass, instead of one candidate per
/// historical change (#885).
struct MergeScanGroup {
    repository: RepositoryRef,
    target_branch: String,
    candidates: Vec<MergeCandidate>,
    key: (i64, i64),
    live: bool,
}

/// The pass's derived merge worklist: unrecorded detections per change,
/// recorded merges grouped per repository/target branch, and the retired
/// target count/arrivals (#744, #885).
struct MergeWorklist {
    detections: Vec<(bool, MergeCandidate)>,
    scans: Vec<MergeScanGroup>,
    retired: usize,
    retired_targets: Vec<(WorkId, PollTarget)>,
}

/// One queue item the source-refresh pass schedules by its durable
/// least-recently-serviced key across every polled kind (#852).
struct PollTask {
    position: (i64, i64),
    live: bool,
    class: PollClass,
    kind: u8,
    body: PollTaskBody,
}

enum PollTaskBody {
    Issue {
        work_id: WorkId,
        execution_id: ExecutionId,
        source: SourceSnapshot,
    },
    ChangePair {
        work_id: WorkId,
        execution_id: ExecutionId,
        change: ChangeRequestRef,
    },
    Merge {
        candidate: MergeCandidate,
    },
    MergeScan {
        group: MergeScanGroup,
    },
}
use crate::fixture::{
    AttemptOutcome, CredentialBlock, OutboxReport, ReconcileReport, SkippedIntent,
    SourceRefreshReport, change_currently_closed, clear_outbox_hold,
    declared_sources_with_position, hold_deferred_outbox, latest_recorded_head,
    latest_recorded_issue, latest_recorded_merge, latest_recorded_merge_check,
    latest_recorded_mergeability, next_poll_pass, record_outbox_hold, recorded_change_pairs,
    register_poll_targets, retire_poll_enqueues, store_merge_obligations,
};

/// One delivered GitHub webhook: the transport GUID GitHub assigned,
/// the time it stamped on the event, and the fact the event asserts —
/// bound to the head the event was about, never re-labeled onto a
/// newer one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebhookDelivery {
    /// The GitHub delivery GUID — the `source_event_id` the store
    /// deduplicates on.
    pub event_id: String,
    /// When GitHub emitted the event. Evidence is ordered by this
    /// time (clamped to the delivery time), so a delayed delivery is
    /// history for its own revision, never a rollback.
    pub emitted_at: i64,
    pub fact: WebhookFact,
}

/// What one webhook event asserts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WebhookFact {
    /// `pull_request.synchronize` / `push`: the head the event was
    /// about.
    ChangeHead {
        change: ChangeRequestRef,
        head: CommitRevision,
    },
    /// A check run concluded — on the exact head it examined.
    Check {
        change: ChangeRequestRef,
        head: CommitRevision,
        check_id: String,
        producer: HostActorRef,
        conclusion: CheckConclusion,
    },
    /// A review was submitted — on the exact head it examined. The
    /// event itself carries no findings, so it records partial
    /// evidence; the fresh review read behind the delivery records the
    /// findings the host reports.
    Review {
        change: ChangeRequestRef,
        head: CommitRevision,
        review_id: String,
        source: String,
    },
}

/// What one [`GitHubAdapter`] session applied, in order — the write
/// history assertions drive. Encoding is adapter-internal, matching
/// the fixtures' so shared-suite assertions need no special case.
#[derive(Default)]
pub struct GitHubAdapter<C> {
    client: C,
    /// When set, only intents recorded for this host instance are
    /// drained; another instance's intents stay `pending` for their
    /// own adapter — an effect never migrates across hosts.
    bound_host: Option<HostInstanceId>,
    /// The credential providers the adapter resolves `credential_ref`s
    /// through at the adapter boundary. `None` keeps the transport's
    /// ambient identity (the construction tests use); production
    /// installs the OS providers so every intent binds its declared
    /// credential before any read or write.
    credentials: Option<Box<dyn CredentialProviders>>,
    applied: Vec<String>,
    poll_records: u64,
}

impl<C: GitHubApi> GitHubAdapter<C> {
    pub fn new(client: C) -> Self {
        Self {
            client,
            bound_host: None,
            credentials: None,
            applied: Vec::new(),
            poll_records: 0,
        }
    }

    /// Bound to one host instance — the adapter drains only intents
    /// recorded for `host`.
    pub fn for_host(host: HostInstanceId, client: C) -> Self {
        Self {
            client,
            bound_host: Some(host),
            credentials: None,
            applied: Vec::new(),
            poll_records: 0,
        }
    }

    /// Install the credential providers `credential_ref`s resolve
    /// through — the adapter-boundary binding gate.
    pub fn with_credentials(mut self, providers: Box<dyn CredentialProviders>) -> Self {
        self.credentials = Some(providers);
        self
    }

    /// The logical comment body a stored comment carries: live
    /// transports append the marker envelope (`{body}\n\n<!--
    /// {marker} -->`) for idempotence, so reconciliation and the
    /// recorded digest both key on the body before the decoration —
    /// a fixture's raw body strips to itself. Only the exact
    /// `\n\n<!-- {marker} -->` tail strips; a body that merely ends in
    /// the envelope markup stays whole — a foreign comment carrying the
    /// marker without our separator is never adopted as ours.
    fn logical_comment_body<'a>(stored: &'a str, marker: &str) -> &'a str {
        stored
            .strip_suffix(&format!("\n\n<!-- {marker} -->"))
            .unwrap_or(stored)
    }

    /// The host-reported login as the actor it names on this
    /// transport's configured host. An empty or malformed login is
    /// `None`: an effect whose producer the host does not attribute
    /// cannot settle an intent.
    fn observed_actor(&self, login: &str) -> Option<HostActorRef> {
        HostActorId::new(login).ok().map(|actor| HostActorRef {
            host: self.client.configured_host_instance(),
            actor,
        })
    }

    /// Locate the prior own-authored finding thread a verified-fixed
    /// lifecycle action may reply to/resolve (#936): the thread's
    /// original comment must be authored by the intent's bound actor
    /// and carry the active shadow-review finding marker matching the
    /// finding key, prior head, and anchor. Marker text authored by a
    /// human or any other actor is never matched. An incomplete comment
    /// listing cannot prove absence and stays indeterminate.
    fn locate_own_finding_thread(
        &mut self,
        intent: &HostActionIntent,
        change: &ChangeRequestRef,
        finding_key: &str,
        prior_head: &str,
        path: Option<&str>,
        line: Option<u64>,
    ) -> Result<Option<RemoteReviewThread>, ApiError> {
        let threads = self
            .client
            .review_threads(&intent.repository, &change.change_request)?;
        let mut truncated = false;
        for thread in threads {
            if thread.change_id != change.change_request.as_str() {
                continue;
            }
            let Some(original) = thread.comments.first() else {
                if !thread.comments_complete {
                    truncated = true;
                }
                continue;
            };
            let own_author = self.observed_actor(&original.author) == Some(intent.actor.clone());
            if own_author
                && workloop_core::publication::body_carries_own_finding_marker(
                    &original.body,
                    finding_key,
                    prior_head,
                    path,
                    line,
                )
            {
                if !thread.comments_complete {
                    return Err(ApiError::Unknown {
                        reason: "matched finding thread comment listing is truncated".into(),
                        deadline_cut: None,
                    });
                }
                return Ok(Some(thread));
            }
            if !thread.comments_complete {
                truncated = true;
            }
        }
        if truncated {
            return Err(ApiError::Unknown {
                reason: "review thread listing is truncated".into(),
                deadline_cut: None,
            });
        }
        Ok(None)
    }

    /// Resolve the one tracking reply carrying `marker` on a thread:
    /// exactly one reply envelope authored by the intent's actor.
    /// Multiple marker replies are ambiguous, an incomplete comment
    /// page with no match cannot prove absence, and a forged marker on
    /// a foreign comment is never adopted as ours.
    fn own_tracking_reply<'a>(
        &self,
        thread: &'a RemoteReviewThread,
        intent: &HostActionIntent,
        marker: &str,
    ) -> Result<Option<&'a RemoteThreadComment>, &'static str> {
        let envelope = format!("\n\n<!-- {marker} -->");
        let marked: Vec<&RemoteThreadComment> = thread
            .comments
            .iter()
            .filter(|comment| comment.body.ends_with(&envelope))
            .collect();
        match marked.as_slice() {
            [] if !thread.comments_complete => Err("the thread comment listing is truncated"),
            [] => Ok(None),
            [reply] => {
                if self.observed_actor(&reply.author) != Some(intent.actor.clone()) {
                    return Err("the verified-fixed reply is not authored by the bound actor");
                }
                Ok(Some(reply))
            }
            _ => Err("multiple replies carry the verified-fixed tracking marker"),
        }
    }

    /// Whether a tracking reply carries one of the action's two bodies.
    fn tracking_reply_body<'a>(
        &self,
        reply: &'a RemoteThreadComment,
        marker: &str,
        resolved_body: &str,
        unresolved_body: &str,
    ) -> Option<&'a str> {
        let logical = Self::logical_comment_body(&reply.body, marker);
        (logical == resolved_body || logical == unresolved_body).then_some(logical)
    }

    /// Whether the intent already records exactly this foreign-attributed
    /// effect as its `<lane mismatch>` verdict. Reconcile receipts carry no
    /// delivery identity, so re-ingesting the identical attribution on every
    /// pass would append duplicate Observation rows; the fixture's reconcile
    /// guards the same way.
    fn already_recorded_mismatch(
        intent: &HostActionIntent,
        actor: &Option<HostActorRef>,
        fact: &NormalizedEffectFact,
    ) -> bool {
        matches!(
            &intent.status,
            HostActionStatus::Unknown { reason }
                if reason == reviewer_actor_mismatch_reason(intent)
        ) && intent.authenticated_actor == *actor
            && intent.effects.len() == 1
            && intent.effects[0] == *fact
    }

    /// Whether a recorded unknown reason is a durable verdict class an
    /// indeterminate or refused read must never overwrite: the
    /// attribution mismatch classes, an unverifiable actor, or a
    /// recorded read refusal. Alternating attribution/refusal/
    /// indeterminate reads must not flip-flop the status or defeat the
    /// duplicate-receipt guards.
    fn protected_unknown_reason(intent: &HostActionIntent, reason: &str) -> bool {
        reason.starts_with("read refused:")
            || reason == reviewer_actor_mismatch_reason(intent)
            || reason == "actor_unverifiable"
    }

    /// The adapter-boundary credential gate — the same binding the
    /// fixture's book performs: the intent's recorded role binding
    /// resolves its credential slot at use time and the resolved value
    /// authenticates as the intent's authorized actor before any read
    /// or write. On success the transport runs under the bound
    /// credential for the rest of this intent's calls. `Ok(None)` —
    /// no credential book installed — keeps the ambient identity; a
    /// `credential.*` failure never rebinds an outstanding action
    /// under another account.
    fn bind_intent_credential(
        &mut self,
        store: &impl Store,
        intent: &HostActionIntent,
    ) -> Result<Option<CredentialError>, StoreError> {
        // Every intent's binding starts from ambient: a credential a
        // previous intent installed must never leak into this one —
        // not when the binding resolves, not when it is blocked, and
        // not when the intent declares no binding at all.
        self.client.set_credential(None);
        let Some(providers) = &self.credentials else {
            return Ok(None);
        };
        let reference = store.transact(|tx| {
            Ok(tx.work(&intent.work_id)?.and_then(|work| {
                work.binding
                    .actors
                    .iter()
                    .find(|binding| binding.role == intent.role)
                    .map(|binding| binding.credential_ref.clone())
            }))
        })?;
        // `default` is the shared ambient slot: there is no credential
        // to inject, but the ambient login still proves its actor —
        // `gh api user` under the transport's own credential answers
        // who the intent's calls act as, and an unprovable or foreign
        // ambient identity blocks the intent the same way a resolved
        // credential would.
        if reference.as_ref().is_some_and(|r| r.as_str() == "default") {
            // Ambient first — a credential a previous intent left bound
            // must not impersonate the ambient login.
            self.client.set_credential(None);
            // `gh api user` answers for the transport's own configured
            // host: the proven host is `configured_host_instance()`,
            // never the intent's pinned spelling — a login proved on a
            // different host compares unequal and fails closed instead
            // of standing in as the bound actor for a foreign host.
            let proven = self.client.viewer().ok().flatten().and_then(|login| {
                HostActorId::new(login).ok().map(|actor| HostActorRef {
                    host: self.client.configured_host_instance(),
                    actor,
                })
            });
            return Ok(match proven {
                Some(actor) if actor == intent.actor => None,
                Some(actor) => Some(CredentialError::ActorMismatch {
                    bound: intent.actor.clone(),
                    authenticated: actor,
                }),
                None => Some(CredentialError::unresolvable(
                    "the ambient credential cannot prove its actor",
                )),
            });
        }
        let bind = resolve_credential(reference.as_ref(), &**providers).and_then(|resolved| {
            let authenticated = self.client.authenticate(&resolved)?;
            if authenticated != intent.actor {
                return Err(CredentialError::ActorMismatch {
                    bound: intent.actor.clone(),
                    authenticated,
                });
            }
            Ok(resolved)
        });
        match bind {
            Ok(resolved) => {
                self.client.set_credential(Some(resolved));
                Ok(None)
            }
            Err(error) => Ok(Some(error)),
        }
    }

    /// The capability set this adapter declares. Every name is backed
    /// by a concrete [`GitHubApi`] operation — support is never
    /// declared without the surface that provides it.
    pub fn declared_capabilities() -> &'static [&'static str] {
        &[
            "repository_read",
            "branch_read",
            "push_ref",
            "change_request_list",
            "change_request_create",
            "change_request_read",
            "change_request_update",
            "comment_create",
            "comment_read",
            "checks_read",
            "review_findings_read",
            "issue_read",
            "review_feedback",
            "thread_reply",
            "thread_resolve",
            "mark_ready",
        ]
    }

    /// The contract operation an action needs; the declared set gates
    /// each intent before any host call.
    fn capability_for(action: &HostAction) -> &'static str {
        match action {
            HostAction::PushRef { .. } => "push_ref",
            HostAction::OpenChangeRequest { .. } => "change_request_create",
            HostAction::UpdateChangeRequest { .. } => "change_request_update",
            HostAction::PostComment { .. } => "comment_create",
            HostAction::UpsertComment { .. } => "comment_create",
            HostAction::PublishReviewFeedback { .. } => "review_feedback",
            HostAction::ReplyToThread { .. } => "thread_reply",
            HostAction::ResolveThread { .. } => "thread_resolve",
            HostAction::OutdateReviewFinding { .. } => "thread_resolve",
            HostAction::MarkReady { .. } => "mark_ready",
        }
    }

    fn supports(action: &HostAction) -> bool {
        let declared = Self::declared_capabilities();
        if matches!(action, HostAction::OutdateReviewFinding { .. }) {
            return declared.contains(&"thread_resolve") && declared.contains(&"thread_reply");
        }
        declared.contains(&Self::capability_for(action))
    }

    /// Whether the capability-report `support` axis can honestly claim
    /// `capability`: backed by a concrete [`GitHubApi`] operation —
    /// the same declared surface `attempt` gates on.
    fn implements(capability: HostCapability) -> bool {
        Self::declared_capabilities()
            .iter()
            .any(|name| HostCapability::from_name(name) == Some(capability))
    }

    pub fn client(&self) -> &C {
        &self.client
    }

    pub fn client_mut(&mut self) -> &mut C {
        &mut self.client
    }

    pub fn applied(&self) -> &[String] {
        &self.applied
    }

    /// The inbound half of the port: one Observation through the
    /// shared ingest pipeline (dedup, reconciliation, assessment).
    pub fn ingest(
        &self,
        store: &impl Store,
        config: &WorkloopConfig,
        observation: Observation,
        now_unix_seconds: i64,
    ) -> Result<IngestReceipt, StoreError> {
        let mut observation = observation;
        // A local CLI usage/capability defect never reached the host, so
        // it must never settle an intent `failed` or mint a blind retry.
        // Even a per-action write branch that recorded the transport's
        // definite `Refused` as a failed receipt is normalized here to an
        // outstanding `unknown` carrying the defect reason.
        if let ObservationFact::HostActionResult { status, .. } = &mut observation.fact
            && let HostActionStatus::Failed { reason } = status
            && reason.starts_with(TRANSPORT_UNSUPPORTED_PREFIX)
        {
            let detail = std::mem::take(reason);
            *status = HostActionStatus::Unknown {
                reason: format!("read refused: {detail}"),
            };
        }
        handle_observation(store, config, &observation, now_unix_seconds)
    }

    /// The outbound half of the port: attempt every outstanding
    /// (`pending`) intent in order. `unknown`, `failed`, and
    /// `unsupported` receipts are terminal — a later drain never
    /// replays them; only `pending` intents are attempted.
    pub fn apply_outbox(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        now_unix_seconds: i64,
    ) -> Result<(), StoreError> {
        // The installation-level grant is the outermost control: a
        // revoked `host_write` stops the drain even for executions
        // admitted under a more permissive configuration. Every
        // pending intent gets a durable hold so a denied drain does
        // not starve intents invisibly.
        if !config.allowed_effects.host_write {
            store.transact(|tx| {
                for intent in tx.action_intents()? {
                    if intent.status == HostActionStatus::Pending {
                        tx.apply(&Effect::RecordOutboxHold {
                            action_id: intent.action_id.clone(),
                            work_id: intent.work_id.clone(),
                            hold_kind: OutboxHoldKind::Skipped,
                            reason: "host_write_denied".to_string(),
                        })?;
                    }
                }
                Ok(())
            })?;
            return Ok(());
        }
        let mut attempted: HashSet<String> = HashSet::new();
        loop {
            let next = store.transact(|tx| {
                Ok(tx.action_intents()?.into_iter().find(|i| {
                    i.status == HostActionStatus::Pending && !attempted.contains(&i.action_id)
                }))
            })?;
            let Some(intent) = next else { break };
            attempted.insert(intent.action_id.clone());
            match self.attempt(store, config, intent.clone(), now_unix_seconds)? {
                AttemptOutcome::Attempted | AttemptOutcome::Crashed => {
                    clear_outbox_hold(store, &intent.action_id)?;
                }
                AttemptOutcome::CredentialBlocked(code) => {
                    record_outbox_hold(
                        store,
                        &intent.action_id,
                        &intent.work_id,
                        OutboxHoldKind::CredentialBlocked,
                        code,
                    )?;
                }
                AttemptOutcome::Skipped(reason) => {
                    record_outbox_hold(
                        store,
                        &intent.action_id,
                        &intent.work_id,
                        OutboxHoldKind::Skipped,
                        reason,
                    )?;
                }
                AttemptOutcome::TransportIncompatible(reason) => {
                    record_outbox_hold(
                        store,
                        &intent.action_id,
                        &intent.work_id,
                        OutboxHoldKind::Skipped,
                        &format!("transport_incompatible: {reason}"),
                    )?;
                }
            }
        }
        Ok(())
    }

    /// The bounded write drain the normal driver runs each tick:
    /// attempt every outstanding (`pending`) in-scope intent in
    /// order, bounded by the per-tick item budget and the tick
    /// deadline. Only a real host attempt consumes the item budget —
    /// an intent that cannot run yet (its host binding, missing
    /// Execution, or denied `host_write` grant) is reported `skipped`
    /// without charging the budget, so a permanently unroutable
    /// intent never starves the ready intents behind it. The
    /// untouched remainder is reported `deferred`, never dropped.
    ///
    /// Credential binding is per intent: [`Self::attempt`] resolves
    /// the intent's role-bound `credential_ref` and authenticates it
    /// as the intent's authorized actor before any read or write — a
    /// `credential.*` failure reports the intent `credential_blocked`
    /// and leaves it pending for repair.
    pub fn apply_outbox_bounded(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        max_items: usize,
    ) -> Result<OutboxReport, StoreError> {
        // Attempts are tracked so an intent that cannot make progress
        // is skipped for the rest of this pass — it neither loops the
        // pass forever nor blocks later independent intents.
        let mut report = OutboxReport::default();
        let in_scope = |intent: &HostActionIntent| scope.is_none_or(|w| &intent.work_id == w);
        let now = clock();
        // The drain leg's own window bounds every remote call it
        // makes — the same read-deadline mechanism the refresh and
        // coverage passes install. The install is unconditional on
        // the sticky client — before even the `host_write` early
        // return: an unbounded or denied call clears the slot, so a
        // leftover deadline from an earlier phase can never bound (or
        // immediately refuse) the drain's reads and writes (#329
        // review).
        self.client.set_read_deadline(deadline.map(|d| {
            let remaining = d.saturating_sub(now).max(0) as u64;
            Instant::now() + Duration::from_secs(remaining)
        }));
        // The installation-level `host_write` grant denies the whole
        // drain — the pass still classifies every pending in-scope
        // intent `host_write_denied` instead of returning an empty
        // report that hides the held work. The durable hold row
        // records the same verdict so a denied drain cannot starve
        // intents invisibly.
        if !config.allowed_effects.host_write {
            report.skipped = store.transact(|tx| {
                let mut skipped = Vec::new();
                for intent in tx.action_intents()? {
                    if intent.status == HostActionStatus::Pending && in_scope(&intent) {
                        tx.apply(&Effect::RecordOutboxHold {
                            action_id: intent.action_id.clone(),
                            work_id: intent.work_id.clone(),
                            hold_kind: OutboxHoldKind::Skipped,
                            reason: "host_write_denied".to_string(),
                        })?;
                        skipped.push(SkippedIntent {
                            action_id: intent.action_id,
                            reason: "host_write_denied",
                        });
                    }
                }
                Ok(skipped)
            })?;
            return Ok(report);
        }
        let mut attempted = HashSet::new();
        loop {
            // Both bounds stop the drain before the next item starts:
            // the per-tick item budget and the leg deadline. Whichever
            // trips, the untouched remainder is reported, never dropped.
            if report.attempted >= max_items || deadline.is_some_and(|d| clock() >= d) {
                let reason = if report.attempted >= max_items {
                    "max_items"
                } else {
                    "deadline"
                };
                report.deferred = hold_deferred_outbox(store, &attempted, scope, reason)?;
                // The window only "cut" when it actually stopped work:
                // a deadline that trips at the loop head after the
                // last intent was attempted leaves an empty remainder
                // and stamps no cut.
                if reason == "deadline" {
                    report.deadline_cut = !report.deferred.is_empty();
                }
                break;
            }
            let next = store.transact(|tx| {
                Ok(tx.action_intents()?.into_iter().find(|i| {
                    i.status == HostActionStatus::Pending
                        && !attempted.contains(&i.action_id)
                        && in_scope(i)
                }))
            })?;
            let Some(intent) = next else { break };
            let action_id = intent.action_id.clone();
            let work_id = intent.work_id.clone();
            attempted.insert(action_id.clone());
            match self.attempt(store, config, intent, now)? {
                AttemptOutcome::Attempted => {
                    report.attempted += 1;
                    clear_outbox_hold(store, &action_id)?;
                }
                AttemptOutcome::CredentialBlocked(code) => {
                    record_outbox_hold(
                        store,
                        &action_id,
                        &work_id,
                        OutboxHoldKind::CredentialBlocked,
                        code,
                    )?;
                    report.credential_blocked.push(CredentialBlock {
                        action_id: action_id.clone(),
                        code,
                    });
                }
                AttemptOutcome::Skipped(reason) => {
                    record_outbox_hold(
                        store,
                        &action_id,
                        &work_id,
                        OutboxHoldKind::Skipped,
                        reason,
                    )?;
                    report.skipped.push(SkippedIntent {
                        action_id: action_id.clone(),
                        reason,
                    });
                }
                AttemptOutcome::TransportIncompatible(reason) => {
                    record_outbox_hold(
                        store,
                        &action_id,
                        &work_id,
                        OutboxHoldKind::Skipped,
                        &format!("transport_incompatible: {reason}"),
                    )?;
                    report.skipped.push(SkippedIntent {
                        action_id: action_id.clone(),
                        reason: "transport_incompatible",
                    });
                }
                AttemptOutcome::Crashed => {
                    report.attempted += 1;
                    clear_outbox_hold(store, &action_id)?;
                    report.deferred =
                        hold_deferred_outbox(store, &attempted, scope, "attempt_crashed")?;
                    break;
                }
            }
            let status = store.transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .find(|i| i.action_id == action_id)
                    .map(|i| i.status))
            })?;
            match status {
                Some(HostActionStatus::Applied) => report.applied += 1,
                Some(HostActionStatus::Failed { .. }) => report.failed += 1,
                Some(HostActionStatus::Unknown { .. }) => report.unknown += 1,
                Some(HostActionStatus::Unsupported { .. }) => report.unsupported += 1,
                // Denied or unchanged: counted as attempted, still pending.
                _ => {}
            }
        }
        Ok(report)
    }

    /// The bounded read-only reconcile pass the normal driver runs
    /// before the write drain each tick: compare every outstanding
    /// (`pending` or `unknown`) in-scope intent's recorded effect
    /// against the remote's current state and feed the verdict
    /// through the same `host_action_result` receipt path a write
    /// attempt uses.
    ///
    /// An observed effect settles `applied` with the normalized fact
    /// a fresh read derives — never on this adapter's say-so — a
    /// definitive-absence read settles an `unknown` intent `failed`
    /// (a `pending` intent may simply not have been attempted yet, so
    /// absence leaves it pending), and an indeterminate read changes
    /// nothing for `pending` and only refreshes the recorded reason
    /// for `unknown`. Reconciliation performs host reads only and is
    /// never a substitute for a write grant: the `host_write` check
    /// stays in [`Self::attempt`] alone. Intents bound to another
    /// host instance are left for that adapter.
    pub fn reconcile_outbox_bounded(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        max_items: usize,
    ) -> Result<ReconcileReport, StoreError> {
        let mut report = ReconcileReport::default();
        let now = clock();
        // The reconcile leg's own slice bounds every remote read it
        // makes: a read can never overrun the slice into the write
        // drain's share of the class window. The install is
        // unconditional on the sticky client — an unbounded call
        // clears the slot — so a leftover deadline from an earlier
        // phase can never bound this leg's reads.
        self.client.set_read_deadline(deadline.map(|d| {
            let remaining = d.saturating_sub(now).max(0) as u64;
            Instant::now() + Duration::from_secs(remaining)
        }));
        let in_scope = |intent: &HostActionIntent| scope.is_none_or(|w| &intent.work_id == w);
        let outstanding = |i: &HostActionIntent| {
            matches!(
                i.status,
                HostActionStatus::Pending | HostActionStatus::Unknown { .. }
            )
        };
        let mut examined = HashSet::new();
        loop {
            if report.examined >= max_items || deadline.is_some_and(|d| clock() >= d) {
                let by_deadline = report.examined < max_items;
                report.deferred = store.transact(|tx| {
                    Ok(tx
                        .action_intents()?
                        .into_iter()
                        .filter(|i| {
                            outstanding(i) && !examined.contains(&i.action_id) && in_scope(i)
                        })
                        .map(|i| i.action_id)
                        .collect())
                })?;
                // The window only "cut" when it actually stopped work:
                // a deadline that trips at the loop head after the
                // last intent was examined leaves an empty remainder
                // and stamps no cut.
                if by_deadline {
                    report.deadline_cut = !report.deferred.is_empty();
                }
                break;
            }
            let next = store.transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .find(|i| outstanding(i) && !examined.contains(&i.action_id) && in_scope(i)))
            })?;
            let Some(intent) = next else { break };
            let action_id = intent.action_id.clone();
            examined.insert(action_id.clone());
            // Not this instance's intent: leave it outstanding for the
            // adapter bound to the recorded host — reconciliation
            // never migrates an effect across host instances.
            if self
                .bound_host
                .as_ref()
                .is_some_and(|bound| *bound != intent.host)
            {
                continue;
            }
            report.examined += 1;
            // The same adapter-boundary credential gate `attempt` and
            // `reconcile_outstanding` run: the intent's role binding
            // resolves and authenticates as the intent's actor before
            // any remote read under it. A `credential.*` failure leaves
            // the intent outstanding — a reconcile read under the
            // ambient or previously bound credential could settle
            // somebody else's effect onto this intent.
            if let Some(error) = self.bind_intent_credential(store, &intent)? {
                report.credential_blocked.push(CredentialBlock {
                    action_id,
                    code: error.blocked_code(intent.role),
                });
                continue;
            }
            let work_id = intent.work_id.clone();
            let execution_id = store.transact(|tx| {
                Ok(tx
                    .executions_for_work(&work_id)?
                    .into_iter()
                    .max_by_key(|execution| execution.ordinal)
                    .map(|execution| execution.id))
            })?;
            let obs = |fact: ObservationFact| Observation {
                delivery: None,
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: execution_id.clone(),
                fact,
                observed_unix_seconds: now,
            };
            let receipt = |authenticated_actor: Option<HostActorRef>,
                           status: HostActionStatus,
                           effects: Vec<NormalizedEffectFact>| {
                ObservationFact::HostActionResult {
                    action_id: action_id.clone(),
                    authenticated_actor,
                    status,
                    effects,
                }
            };
            match self.observe_effect(store, &intent)? {
                RemoteEffect::Present { actor, fact } => {
                    if !Self::already_recorded_mismatch(&intent, &actor, &fact) {
                        self.ingest(
                            store,
                            config,
                            obs(receipt(actor, HostActionStatus::Applied, vec![*fact])),
                            now,
                        )?;
                    }
                }
                RemoteEffect::Absent { reason } => {
                    // Absence settles only an intent that already
                    // carries a verdict: `unknown` becomes `failed` — a
                    // definite no-effect outcome. A `pending` intent is
                    // possibly never attempted, so absence is not
                    // evidence of failure and the write drain's guarded
                    // attempt arbitrates instead.
                    if matches!(intent.status, HostActionStatus::Unknown { .. }) {
                        self.ingest(
                            store,
                            config,
                            obs(receipt(None, HostActionStatus::Failed { reason }, vec![])),
                            now,
                        )?;
                    }
                }
                RemoteEffect::Refused { reason } => {
                    // A refused read does not prove the earlier write
                    // failed (403/FORBIDDEN/INSUFFICIENT_SCOPES are
                    // not evidence of absence): an unknown intent stays
                    // outstanding with the refusal recorded as its
                    // reason; a pending intent is left for the write
                    // drain, whose own precondition read records the
                    // definite refusal.
                    let reason = format!("read refused: {reason}");
                    // Record the refusal class once: the raw detail can
                    // vary per pass (request ids, reset times), and a
                    // fresh Observation per tick would grow the durable
                    // log unboundedly. Never overwrite a durable
                    // attribution verdict either: a flaky transport
                    // alternating foreign-attribution and refused reads
                    // must not grow the log or lose the class.
                    let recorded_reason = match &intent.status {
                        HostActionStatus::Unknown { reason } => Some(reason.as_str()),
                        _ => None,
                    };
                    let protected = recorded_reason
                        .is_some_and(|recorded| Self::protected_unknown_reason(&intent, recorded));
                    if recorded_reason.is_some() && !protected {
                        self.ingest(
                            store,
                            config,
                            obs(receipt(None, HostActionStatus::Unknown { reason }, vec![])),
                            now,
                        )?;
                    }
                }
                RemoteEffect::Indeterminate { reason } => {
                    // Update the record when the read's explanation
                    // moved; an unchanged reason needs no new receipt,
                    // a `pending` intent stays untouched — the write
                    // drain's pre-write read records `unknown` — and a
                    // durable attribution/refusal class is never
                    // overwritten (alternating mismatch/indeterminate
                    // reads would grow the log and lose the class).
                    if let HostActionStatus::Unknown { reason: recorded } = &intent.status
                        && recorded != &reason
                        && !Self::protected_unknown_reason(&intent, recorded)
                    {
                        self.ingest(
                            store,
                            config,
                            obs(receipt(None, HostActionStatus::Unknown { reason }, vec![])),
                            now,
                        )?;
                    }
                }
            }
            let status = store.transact(|tx| {
                Ok(tx
                    .action_intents()?
                    .into_iter()
                    .find(|i| i.action_id == action_id)
                    .map(|i| i.status))
            })?;
            match status {
                Some(HostActionStatus::Applied) => report.applied += 1,
                Some(HostActionStatus::Failed { .. }) => report.failed += 1,
                Some(HostActionStatus::Unknown { .. }) => report.still_unknown += 1,
                _ => {}
            }
        }
        Ok(report)
    }

    /// Deliver one webhook. The event's own fact is recorded under its
    /// transport GUID (a redelivery deduplicates), and every recorded
    /// delivery is followed by a fresh read of the change's current
    /// head — so a delayed event for an old head stays evidence for
    /// its own revision while the recorded current head is what GitHub
    /// reports now, never the event's stale head.
    pub fn deliver_webhook(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        delivery: &WebhookDelivery,
        now_unix_seconds: i64,
    ) -> Result<IngestReceipt, StoreError> {
        let (change, fact) = match &delivery.fact {
            WebhookFact::ChangeHead { change, head } => (
                change,
                ObservationFact::ChangeHead {
                    change: change.clone(),
                    head: head.clone(),
                },
            ),
            WebhookFact::Check {
                change,
                head,
                check_id,
                producer,
                conclusion,
            } => (
                change,
                ObservationFact::Check {
                    change: change.clone(),
                    head: head.clone(),
                    check_id: check_id.clone(),
                    producer: producer.clone(),
                    conclusion: conclusion.clone(),
                },
            ),
            WebhookFact::Review {
                change,
                head,
                review_id,
                source,
            } => (
                change,
                ObservationFact::Review {
                    target: DiffTarget {
                        change: change.clone(),
                        head: head.clone(),
                        base: None,
                        target_revision: None,
                    },
                    source: source.clone(),
                    source_revision: Some(review_id.clone()),
                    // The delivery asserts only that a review was
                    // submitted: it carries no findings, so it is
                    // partial evidence — never a complete round that
                    // could pass the review lane on its own.
                    completeness: Completeness::Partial {
                        reason: "webhook delivery carries no review findings".into(),
                    },
                    occurrences: vec![],
                },
            ),
        };
        // Only this installation's changes are ingested: a delivery
        // naming an unattributable change is refused, never recorded
        // as an unbound fact.
        let Some((work_id, execution_id)) = attribute_change(store, change)? else {
            return Ok(IngestReceipt::Rejected(
                "change request is not attributed to this installation".into(),
            ));
        };
        // Evidence ranks by the time GitHub stamped on the event,
        // clamped to the delivery time — a delayed delivery cannot
        // post-date a read taken before it arrived. State transitions
        // and human-wait accounting still anchor at the processing
        // (delivery) time, never the event's older timestamp.
        let observed_at = delivery.emitted_at.min(now_unix_seconds);
        let receipt = self.ingest(
            store,
            config,
            Observation {
                delivery: Some(DeliveryId {
                    scope: DeliveryScope::Host {
                        host: change.repository.host.clone(),
                    },
                    source: "github.webhook".into(),
                    event_id: delivery.event_id.clone(),
                }),
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: execution_id.clone(),
                fact,
                observed_unix_seconds: observed_at,
            },
            now_unix_seconds,
        )?;
        if matches!(&receipt, IngestReceipt::Rejected(_)) {
            return Ok(receipt);
        }
        // A review delivery is always followed by a fresh read of the
        // review state (reviews plus findings) — the event asserted no
        // findings, so what GitHub reports *now* is the only source
        // that can record a complete round for this review.
        if matches!(&delivery.fact, WebhookFact::Review { .. }) {
            self.ingest_review_state(
                store,
                config,
                change,
                &work_id,
                &execution_id,
                now_unix_seconds,
                None,
                None,
                &delivery.event_id,
                false,
            )?;
        }
        // The fresh read: what GitHub reports *now* is the recorded
        // current head, ingested after (and therefore outranking) the
        // event's own observation under the same ordering rule.
        if let Ok(pull) = self
            .client
            .read_pull(&change.repository, &change.change_request)
        {
            let head = CommitRevision::new(change.repository.clone(), pull.head_sha.clone())
                .map_err(|detail| StoreError::Internal { detail })?;
            // The read is keyed by the delivery that triggered it, not
            // by the head it re-reports: a redelivery of the same
            // webhook deduplicates, while a different delivery that
            // observes a previously seen head (a force push back)
            // still records the current head. Including the head keeps
            // a redelivery after the host moved from reusing one
            // identity for different content.
            let event_id = format!("read:{change}:{}@{}", delivery.event_id, pull.head_sha);
            self.ingest(
                store,
                config,
                Observation {
                    delivery: Some(DeliveryId {
                        scope: DeliveryScope::Local,
                        source: "github.poll".into(),
                        event_id,
                    }),
                    subject_work_id: Some(work_id),
                    subject_execution_id: execution_id,
                    fact: ObservationFact::ChangeHead {
                        change: change.clone(),
                        head,
                    },
                    observed_unix_seconds: now_unix_seconds,
                },
                now_unix_seconds,
            )?;
        }
        Ok(receipt)
    }

    /// Read one change from GitHub and ingest each fact bound to the
    /// exact revision it examined: the current head, the check runs
    /// GitHub reports *for that head* (a run recorded for a
    /// superseded head is never re-labeled onto the new one), and
    /// every review with the `commit_id` it examined — so a newer
    /// head inherits no check and no review conclusion. Reads never
    /// mutate the remote; an outage invents nothing.
    pub fn refresh_change(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        change: &ChangeRequestRef,
        now_unix_seconds: i64,
    ) -> Result<(), StoreError> {
        let Some((work_id, execution_id)) = attribute_change(store, change)? else {
            return Ok(());
        };
        self.refresh_change_for_work(
            store,
            config,
            change,
            &work_id,
            &execution_id,
            now_unix_seconds,
        )
    }

    pub fn refresh_change_for_work(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        change: &ChangeRequestRef,
        work_id: &WorkId,
        execution_id: &Option<ExecutionId>,
        now_unix_seconds: i64,
    ) -> Result<(), StoreError> {
        let bound = store.transact(|tx| {
            Ok(tx.work(work_id)?.map(|work| {
                (
                    work.binding.repository,
                    work.binding.adapter,
                    work.binding.contract_version,
                    work.change_binding.map(|b| b.source_branch),
                )
            }))
        })?;
        let Some((bound_repository, bound_adapter, bound_contract, bound_source_branch)) = bound
        else {
            return Err(StoreError::ConstraintConflict {
                detail: "work binding missing".into(),
            });
        };
        if bound_adapter != config.host.adapter
            || bound_contract != config.host.contract_version
            || bound_repository != config.host.repository
            || bound_repository != change.repository
        {
            return Err(StoreError::ConstraintConflict {
                detail: format!(
                    "work {work} binding does not cover change repository {repo}",
                    work = work_id.0.as_str(),
                    repo = change.repository,
                ),
            });
        }
        if self
            .bound_host
            .as_ref()
            .is_some_and(|bound| *bound != change.repository.host)
        {
            return Err(StoreError::ConstraintConflict {
                detail: format!(
                    "adapter host binding does not cover {host}",
                    host = change.repository.host,
                ),
            });
        }
        if let Some(eid) = execution_id {
            let belongs = store.transact(|tx| {
                Ok(tx
                    .executions_for_work(work_id)?
                    .iter()
                    .any(|execution| &execution.id == eid))
            })?;
            if !belongs {
                return Err(StoreError::ConstraintConflict {
                    detail: "execution does not belong to the supplied work".into(),
                });
            }
        }
        // Distinguishes successive local head reads. A read is evidence
        // of what the host reports *now*, so re-observing a head after a
        // force push must not deduplicate against an earlier read of the
        // same revision.
        let epoch = new_id("poll");
        let mut target_revision: Option<CommitRevision> = None;
        // The repository read gates every subject read: an unreachable
        // repository invents no facts and the next pass catches up.
        if let Err(error) = self.client.read_repository(&change.repository) {
            return self.record_unavailable_review(
                store,
                config,
                change,
                work_id,
                execution_id,
                None,
                &unavailable_reason("repository read failed", &error),
                None,
                &epoch,
                true,
                now_unix_seconds,
            );
        }
        let pull = match self
            .client
            .read_pull(&change.repository, &change.change_request)
        {
            Ok(pull) => pull,
            // Outage or unknown change: no facts invented, nothing
            // recorded — the next successful read catches up.
            Err(error) => {
                return self.record_unavailable_review(
                    store,
                    config,
                    change,
                    work_id,
                    execution_id,
                    None,
                    &unavailable_reason("change read failed", &error),
                    None,
                    &epoch,
                    true,
                    now_unix_seconds,
                );
            }
        };
        // A pull the host closed without merge is dead history for the
        // lane: record the close so the bound open stage's satisfaction
        // re-derives from live evidence (#578). A merged pull is the
        // landed terminal the merge pass owns — never a close — and an
        // open pull is the live lane the rest of this refresh reads.
        if pull.state == PullState::Closed && !pull.merged {
            self.poll_ingest(
                store,
                config,
                Observation {
                    delivery: Some(DeliveryId {
                        scope: DeliveryScope::Host {
                            host: change.repository.host.clone(),
                        },
                        source: "github.poll".into(),
                        event_id: format!(
                            "closed:{}:{}:{change}#{epoch}",
                            work_id.0.as_str(),
                            execution_id
                                .as_ref()
                                .map(|id| id.0.as_str())
                                .unwrap_or("none"),
                        ),
                    }),
                    subject_work_id: Some(work_id.clone()),
                    subject_execution_id: execution_id.clone(),
                    fact: ObservationFact::ChangeClosed {
                        change: change.clone(),
                    },
                    observed_unix_seconds: now_unix_seconds,
                },
                now_unix_seconds,
            )?;
            return Ok(());
        }
        let head = CommitRevision::new(change.repository.clone(), pull.head_sha)
            .map_err(|detail| StoreError::Internal { detail })?;
        let work_label = work_id.0.as_str();
        let exec_label = execution_id
            .as_ref()
            .map(|id| id.0.clone())
            .unwrap_or_else(|| "none".into());
        let host_obs = |fact: ObservationFact, event_id: String, at: i64| -> Observation {
            Observation {
                delivery: Some(DeliveryId {
                    scope: DeliveryScope::Host {
                        host: change.repository.host.clone(),
                    },
                    source: "github.poll".into(),
                    event_id,
                }),
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: execution_id.clone(),
                fact,
                observed_unix_seconds: at,
            }
        };
        let read_id = format!(
            "read:{work_label}:{exec_label}:{change}@{}#{epoch}",
            head.object
        );
        self.poll_ingest(
            store,
            config,
            Observation {
                delivery: Some(DeliveryId {
                    scope: DeliveryScope::Local,
                    source: "github.poll".into(),
                    event_id: read_id,
                }),
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: execution_id.clone(),
                fact: ObservationFact::ChangeHead {
                    change: change.clone(),
                    head: head.clone(),
                },
                observed_unix_seconds: now_unix_seconds,
            },
            now_unix_seconds,
        )?;
        // Check runs come from the exact head's endpoint; each fact
        // carries the run's own SHA.
        let runs = match self.client.check_runs(&change.repository, &head.object) {
            Ok(runs) => runs,
            Err(error) => {
                return self.record_unavailable_review(
                    store,
                    config,
                    change,
                    work_id,
                    execution_id,
                    Some(&head),
                    &unavailable_reason("check runs read failed", &error),
                    target_revision.clone(),
                    &epoch,
                    true,
                    now_unix_seconds,
                );
            }
        };
        for run in runs {
            let run_head = CommitRevision::new(change.repository.clone(), run.head_sha.clone())
                .map_err(|detail| StoreError::Internal { detail })?;
            self.poll_ingest(
                store,
                config,
                host_obs(
                    ObservationFact::Check {
                        change: change.clone(),
                        head: run_head,
                        check_id: run.name.clone(),
                        producer: HostActorRef {
                            host: change.repository.host.clone(),
                            actor: HostActorId::trusted(run.producer.clone()),
                        },
                        conclusion: run.conclusion.clone(),
                    },
                    format!(
                        "check:{work_label}:{exec_label}:{change}:{}@{:?}#{epoch}",
                        run.check_run_id, run.conclusion
                    ),
                    now_unix_seconds,
                ),
                now_unix_seconds,
            )?;
        }
        // Reviews keep the commit they examined — a review of the
        // superseded head stays bound to it, and the round it seals
        // carries the findings read from the host. The empty stream
        // binds this read's own head, the revision just recorded as
        // current.
        match self
            .client
            .read_branch(&change.repository, &pull.target_branch)
        {
            Ok(remote_head) => {
                let state = match remote_head {
                    Some(object) => {
                        let revision = CommitRevision::new(change.repository.clone(), object)
                            .map_err(|detail| StoreError::Internal { detail })?;
                        target_revision = Some(revision.clone());
                        BranchState::At { revision }
                    }
                    None => BranchState::Absent,
                };
                self.poll_ingest(
                    store,
                    config,
                    host_obs(
                        ObservationFact::BranchState {
                            repository: change.repository.clone(),
                            branch: pull.target_branch.clone(),
                            state,
                        },
                        format!(
                            "branch:{work_label}:{exec_label}:{}:{}#{epoch}",
                            change.repository, pull.target_branch
                        ),
                        now_unix_seconds,
                    ),
                    now_unix_seconds,
                )?;
            }
            Err(error) => {
                self.poll_ingest(
                    store,
                    config,
                    host_obs(
                        ObservationFact::HostRead {
                            subject: ReadSubject::Head {
                                repository: change.repository.clone(),
                                branch: pull.target_branch.clone(),
                            },
                            revision: None,
                            subject_version: 0,
                            actor: HostActorRef {
                                host: change.repository.host.clone(),
                                actor: HostActorId::trusted("github.poll"),
                            },
                            completeness: Completeness::Unavailable {
                                reason: unavailable_reason("target branch read failed", &error),
                            },
                        },
                        format!(
                            "branch-read:{work_label}:{exec_label}:{}:{}#{epoch}",
                            change.repository, pull.target_branch
                        ),
                        now_unix_seconds,
                    ),
                    now_unix_seconds,
                )?;
                let known_target = latest_recorded_target_revision(
                    store,
                    work_id,
                    &change.repository,
                    &pull.target_branch,
                )?;
                return self.record_unavailable_review(
                    store,
                    config,
                    change,
                    work_id,
                    execution_id,
                    Some(&head),
                    &unavailable_reason("target branch read failed", &error),
                    known_target,
                    &epoch,
                    true,
                    now_unix_seconds,
                );
            }
        }
        // An adopted Work republishes on the change's own source
        // branch (#382): the push guard's `expected_prior` needs the
        // branch's freshest observed position, so the refresh records
        // its state alongside the target branch's.
        if let Some(source_branch) = &bound_source_branch
            && source_branch != &pull.target_branch
        {
            match self.client.read_branch(&change.repository, source_branch) {
                Ok(remote_head) => {
                    let state = match remote_head {
                        Some(object) => {
                            let revision = CommitRevision::new(change.repository.clone(), object)
                                .map_err(|detail| StoreError::Internal { detail })?;
                            BranchState::At { revision }
                        }
                        None => BranchState::Absent,
                    };
                    self.poll_ingest(
                        store,
                        config,
                        host_obs(
                            ObservationFact::BranchState {
                                repository: change.repository.clone(),
                                branch: source_branch.clone(),
                                state,
                            },
                            format!(
                                "branch:{work_label}:{exec_label}:{}:{}#{epoch}",
                                change.repository, source_branch
                            ),
                            now_unix_seconds,
                        ),
                        now_unix_seconds,
                    )?;
                }
                Err(error) => {
                    self.poll_ingest(
                        store,
                        config,
                        host_obs(
                            ObservationFact::HostRead {
                                subject: ReadSubject::Head {
                                    repository: change.repository.clone(),
                                    branch: source_branch.clone(),
                                },
                                revision: None,
                                subject_version: 0,
                                actor: HostActorRef {
                                    host: change.repository.host.clone(),
                                    actor: HostActorId::trusted("github.poll"),
                                },
                                completeness: Completeness::Unavailable {
                                    reason: unavailable_reason("source branch read failed", &error),
                                },
                            },
                            format!(
                                "branch-read:{work_label}:{exec_label}:{}:{}#{epoch}",
                                change.repository, source_branch
                            ),
                            now_unix_seconds,
                        ),
                        now_unix_seconds,
                    )?;
                }
            }
        }
        // Reviews keep the commit they examined — a review of the
        // superseded head stays bound to it, and the round it seals
        // carries the findings read from the host. The empty stream
        // binds this read's own head, the revision just recorded as
        // current.
        self.ingest_review_state(
            store,
            config,
            change,
            work_id,
            execution_id,
            now_unix_seconds,
            Some(&head),
            target_revision,
            &epoch,
            true,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn record_unavailable_review(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        change: &ChangeRequestRef,
        work_id: &WorkId,
        execution_id: &Option<ExecutionId>,
        head: Option<&CommitRevision>,
        reason: &str,
        target_revision: Option<CommitRevision>,
        epoch: &str,
        dedup_by_content: bool,
        now_unix_seconds: i64,
    ) -> Result<(), StoreError> {
        let head = match head {
            Some(head) => Some(head.clone()),
            None => latest_recorded_head(store, work_id, change)?
                .and_then(|object| CommitRevision::new(change.repository.clone(), object).ok()),
        };
        let Some(head) = head else { return Ok(()) };
        let work_label = work_id.0.as_str();
        let exec_label = execution_id
            .as_ref()
            .map(|id| id.0.clone())
            .unwrap_or_else(|| "none".into());
        let token = sha256_hex("poll-unavailable-v1", reason.as_bytes());
        let observation = Observation {
            delivery: Some(DeliveryId {
                scope: DeliveryScope::Host {
                    host: change.repository.host.clone(),
                },
                source: "github.poll".into(),
                event_id: format!(
                    "review-unavailable:{work_label}:{exec_label}:{change}@{}#{token}#{epoch}",
                    head.object
                ),
            }),
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: execution_id.clone(),
            fact: ObservationFact::Review {
                target: DiffTarget {
                    change: change.clone(),
                    head,
                    base: None,
                    target_revision,
                },
                source: "github.reviews".into(),
                source_revision: None,
                completeness: Completeness::Unavailable {
                    reason: reason.into(),
                },
                occurrences: vec![],
            },
            observed_unix_seconds: now_unix_seconds,
        };
        if dedup_by_content {
            self.poll_ingest(store, config, observation, now_unix_seconds)?;
        } else {
            self.ingest(store, config, observation, now_unix_seconds)?;
        }
        Ok(())
    }

    fn poll_ingest(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        observation: Observation,
        now_unix_seconds: i64,
    ) -> Result<(), StoreError> {
        let Some(work_id) = observation.subject_work_id.clone() else {
            let receipt = self.ingest(store, config, observation, now_unix_seconds)?;
            if matches!(receipt, IngestReceipt::Recorded) {
                self.poll_records = self.poll_records.wrapping_add(1);
            }
            return Ok(());
        };
        let execution_id = observation.subject_execution_id.clone();
        if !poll_fact_is_new(store, &work_id, &execution_id, &observation.fact)? {
            return Ok(());
        }
        let receipt = self.ingest(store, config, observation, now_unix_seconds)?;
        if matches!(receipt, IngestReceipt::Recorded) {
            self.poll_records = self.poll_records.wrapping_add(1);
        }
        Ok(())
    }

    /// The credential a role's capability probe runs under — the
    /// bound role slot's `credential_ref` (`publication`, `review`,
    /// or `discussion`, as selected by `probe_role_permissions`) when
    /// a credential book is installed. The ambient/default slot and an
    /// absent book probe under the transport's own login; a slot that
    /// cannot resolve probes nothing, so the report records `unknown`
    /// rather than an authorization the adapter cannot prove.
    fn capability_probe_credential(
        &self,
        credential_ref: Option<&CredentialRef>,
    ) -> ProbeCredential {
        let Some(providers) = &self.credentials else {
            return ProbeCredential::Ambient;
        };
        match credential_ref {
            None => ProbeCredential::Ambient,
            Some(r) if r.as_str() == "default" => ProbeCredential::Ambient,
            Some(r) => match resolve_credential(Some(r), &**providers) {
                Ok(resolved) => ProbeCredential::Resolved(resolved),
                Err(_) => ProbeCredential::Unresolvable,
            },
        }
    }

    /// Resolve one role binding's credential at the probe boundary,
    /// prove it authenticates as the bound actor, and read the
    /// repository permissions under it. `None` means unproven —
    /// unresolved slot, failed attestation, or a failed permission
    /// read — never a guessed grant. The credential is cleared before
    /// returning so no probe credential leaks into the rest of the pass.
    fn probe_role_permissions(
        &mut self,
        repository: &RepositoryRef,
        binding: Option<&RoleBinding>,
    ) -> Option<RepositoryPermissions> {
        let bound_actor = binding.map(|binding| binding.actor.clone());
        let permissions = match self
            .capability_probe_credential(binding.map(|binding| &binding.credential_ref))
        {
            ProbeCredential::Resolved(credential) => {
                let proven = self.client.authenticate(&credential).ok();
                match (bound_actor, proven) {
                    (Some(bound), Some(actor)) if actor == bound => {
                        self.client.set_credential(Some(credential));
                        self.client.read_permissions(repository).ok()
                    }
                    _ => {
                        self.client.set_credential(None);
                        None
                    }
                }
            }
            ProbeCredential::Ambient => {
                self.client.set_credential(None);
                let proven = self.client.viewer().ok().flatten().and_then(|login| {
                    HostActorId::new(login).ok().map(|actor| HostActorRef {
                        host: self.client.configured_host_instance(),
                        actor,
                    })
                });
                match (bound_actor, proven) {
                    (Some(bound), Some(actor)) if actor == bound => {
                        self.client.read_permissions(repository).ok()
                    }
                    _ => None,
                }
            }
            ProbeCredential::Unresolvable => {
                self.client.set_credential(None);
                None
            }
        };
        self.client.set_credential(None);
        permissions
    }

    /// The capability report this adapter can honestly emit, refreshed
    /// once per source pass. `support` is the adapter's own declared
    /// operation surface — the same names `attempt` gates on, mapped
    /// into the capability vocabulary — never a wider promise;
    /// `authorization` is the credential's real permission read, and a
    /// read that fails records `unknown` for every entry: unconfirmed
    /// is never granted. The report is re-emitted only when its content
    /// changes, so an unchanged credential costs no durable rows.
    ///
    /// An unscoped pass issues the host's complete declaration. A
    /// scoped (`run --work`) pass issues a bounded report instead
    /// (#454): the probe reads the scoped Work's bound repository under
    /// each role's bound credential (publication for publication-class
    /// capabilities and `CommentWrite`, when bound; review for
    /// `ReviewFeedback`; every bound reviewer role — `review` and/or
    /// `discussion` — for thread writes and `CommentWrite`), and an
    /// entry is refreshed only when the capability sits in the Work's
    /// required set or is a declared implicit capability
    /// (`SCOPED_IMPLICIT_CAPABILITIES`: `CommentWrite` for signal and
    /// status comments plus advisory review comments, `ReviewFeedback`,
    /// `ThreadReply`, `ThreadResolve`) and every role's probe that
    /// capability uses proved the credential; an implicit capability
    /// with no applicable bound role records `unknown` rather than
    /// carrying a stale authorization. Every other entry repeats the
    /// previous report's row verbatim, so the bounded report can
    /// neither widen authorization beyond the scope's granted set nor,
    /// when a role probe cannot prove its bound credential, poison
    /// entries a stronger report recorded. A failed probe for any role
    /// the in-scope set uses ingests no merged report over an existing
    /// ledger, so a carried authorization never looks freshly confirmed.
    /// A scope whose frozen publication, review, or discussion binding
    /// no longer matches the configured one emits nothing:
    /// stale-generation evidence never speaks for the current binding.
    /// The observation carries the scoped Work as subject, bounding
    /// Core's `capability_held` re-drive to it — the diagnostic pass
    /// mints no intents for out-of-scope Works.
    fn report_capabilities(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        now_unix_seconds: i64,
        scope: Option<&WorkId>,
    ) -> Result<(), StoreError> {
        // The scoped pass's probe subject: the Work's own binding —
        // its repository, publication credential, and required
        // capability set — is what the scope bounds the probe to. A
        // scope naming no servable Work — absent, bound to a host
        // this transport does not serve, or frozen onto a publication
        // binding the config no longer binds — emits nothing: the
        // `work_bound_to_config` rule the source reads apply, plus
        // the report's own host-global rule that stale-generation
        // evidence never speaks for the current binding.
        let scoped_work = match scope {
            Some(work_id) => {
                let work = store.transact(|tx| tx.work(work_id))?;
                let served = work.as_ref().is_some_and(|work| {
                    work.binding.adapter == config.host.adapter
                        && work.binding.repository == config.host.repository
                        && work.binding.contract_version == config.host.contract_version
                        && self
                            .bound_host
                            .as_ref()
                            .is_none_or(|bound| *bound == work.binding.repository.host)
                        // The bounded report is host-global evidence
                        // about this installation's publish path: a
                        // Work whose frozen publication binding no
                        // longer matches the configured one — a
                        // credential rotation since acceptance — is
                        // not served by this binding, and its probe
                        // must not flip host-wide state for Works on
                        // the current binding.
                        && work
                            .binding
                            .actors
                            .iter()
                            .find(|binding| binding.role == ActorRole::Publication)
                            == config
                                .host
                                .actors
                                .iter()
                                .find(|binding| binding.role == ActorRole::Publication)
                        && work
                            .binding
                            .actors
                            .iter()
                            .find(|binding| binding.role == ActorRole::Review)
                            == config
                                .host
                                .actors
                                .iter()
                                .find(|binding| binding.role == ActorRole::Review)
                        && work
                            .binding
                            .actors
                            .iter()
                            .find(|binding| binding.role == ActorRole::Discussion)
                            == config
                                .host
                                .actors
                                .iter()
                                .find(|binding| binding.role == ActorRole::Discussion)
                });
                if !served {
                    return Ok(());
                }
                work
            }
            None => None,
        };
        let (host, repository, publication, review, discussion) = match &scoped_work {
            Some(work) => (
                work.binding.repository.host.clone(),
                work.binding.repository.clone(),
                work.binding
                    .actors
                    .iter()
                    .find(|binding| binding.role == ActorRole::Publication),
                work.binding
                    .actors
                    .iter()
                    .find(|binding| binding.role == ActorRole::Review),
                work.binding
                    .actors
                    .iter()
                    .find(|binding| binding.role == ActorRole::Discussion),
            ),
            None => (
                config.host.repository.host.clone(),
                config.host.repository.clone(),
                config
                    .host
                    .actors
                    .iter()
                    .find(|binding| binding.role == ActorRole::Publication),
                config
                    .host
                    .actors
                    .iter()
                    .find(|binding| binding.role == ActorRole::Review),
                config
                    .host
                    .actors
                    .iter()
                    .find(|binding| binding.role == ActorRole::Discussion),
            ),
        };
        // Authorization is probed under the credential that owns the
        // operation's role: publication-class capabilities under the
        // publication role's bound slot (as before), `ReviewFeedback`
        // under the review role binding that mints verdict reviews,
        // and thread writes (`ThreadReply`/`ThreadResolve`) under
        // every bound reviewer role the adapter executes them under —
        // both `review` and `discussion` when both are bound — so a
        // Discussion-role thread write can never ride a Review
        // credential's grant (nor the reverse). When no dedicated
        // reviewer binding is configured, the single-token legacy
        // configuration falls back to the publication probe. Never the
        // ambient login or a credential a previous intent left bound.
        // `default` is the ambient slot; an unresolvable slot reports
        // `unknown`, never a guessed grant.
        let publication_permissions = self.probe_role_permissions(&repository, publication);
        let review_permissions = if review.is_some() {
            self.probe_role_permissions(&repository, review)
        } else {
            None
        };
        let discussion_permissions = if discussion.is_some() {
            self.probe_role_permissions(&repository, discussion)
        } else {
            None
        };
        let publication_slot = (publication.is_some(), publication_permissions.as_ref());
        let review_slot = (review.is_some(), review_permissions.as_ref());
        let discussion_slot = (discussion.is_some(), discussion_permissions.as_ref());
        let dedicated_reviewer_bound = review_slot.0 || discussion_slot.0;
        let capability_probes =
            |capability: &HostCapability| -> Vec<Option<&RepositoryPermissions>> {
                if matches!(capability, HostCapability::CommentWrite) {
                    // CommentWrite covers publication-role signal comments,
                    // the review-role shadow-status comment (#926), and
                    // advisory review comments posted by the
                    // review/discussion identities: the publication
                    // credential and every bound reviewer credential that
                    // can perform the write must grant it.
                    let mut probes = Vec::new();
                    if publication_slot.0 {
                        probes.push(publication_slot.1);
                    }
                    if review_slot.0 {
                        probes.push(review_slot.1);
                    }
                    if discussion_slot.0 {
                        probes.push(discussion_slot.1);
                    }
                    probes
                } else if capability_is_review_lane(capability) {
                    let mut probes = Vec::new();
                    if capability_is_discussion_thread_write(capability) && discussion_slot.0 {
                        probes.push(discussion_slot.1);
                    }
                    if review_slot.0 {
                        probes.push(review_slot.1);
                    }
                    if probes.is_empty() && !dedicated_reviewer_bound {
                        // Legacy single-token configuration: no dedicated
                        // reviewer binding exists at all, so the
                        // publication probe stands in as before. Any bound
                        // reviewer role disables the fallback: a missing
                        // role for this capability stays unknown rather
                        // than borrowing the publication credential.
                        probes.push(publication_slot.1);
                    }
                    probes
                } else {
                    vec![publication_slot.1]
                }
            };
        // No applicable probe (a role-lane capability whose only role
        // is unbound) is vacuously proven for gating: the entry still
        // records unknown, but it cannot suppress every scoped pass.
        let capability_proven =
            |capability: &HostCapability| capability_probes(capability).iter().all(|p| p.is_some());
        let publication_probed = publication_permissions.is_some();
        let review_probed = review_permissions.is_some();
        let discussion_probed = discussion_permissions.is_some();
        // The scope's in-scope capability set is the Work's required
        // set plus every implicit capability (`SCOPED_IMPLICIT_CAPABILITIES`:
        // the review-lane effects `ReviewFeedback`, `ThreadReply`,
        // `ThreadResolve` and the publication-signal/review-status
        // comment vehicles `CommentWrite`): accepted Work bindings never
        // record these in `required_capabilities`, yet Work-driven
        // effects depend on them, so a scoped pass must re-probe and
        // refresh them instead of carrying a stale
        // publication-credential-derived Authorized row verbatim.
        let scoped_refresh_capability = |capability: HostCapability| match &scoped_work {
            Some(work) => {
                work.binding.required_capabilities.contains(&capability)
                    || SCOPED_IMPLICIT_CAPABILITIES.contains(&capability)
            }
            None => true,
        };
        // A scoped pass must prove every role its in-scope capability
        // set actually uses before it may ingest a merged report: an
        // unproven required role carrying its previous authorization
        // into a newly ingested host-global report would look freshly
        // confirmed to Core's redrive and release parked writes on an
        // unverified grant. An unproven publication/review/discussion
        // role therefore gates a reported row exactly like any required
        // role — but only capabilities the installation declares, since
        // an undeclared implicit capability is not in the report and
        // its unrelated role's unproven credential must not suppress a
        // fresh publication result.
        let scoped_required_proven = scoped_work.as_ref().is_none_or(|work| {
            work.binding
                .required_capabilities
                .iter()
                .copied()
                .all(|capability| capability_proven(&capability))
                && SCOPED_IMPLICIT_CAPABILITIES
                    .iter()
                    .copied()
                    .filter(|capability| config.declared_capabilities.contains(capability))
                    .all(|capability| capability_proven(&capability))
        });
        let latest = latest_capability_entries(store, &host)?;
        if scoped_work.is_some() && !scoped_required_proven && latest.is_some() {
            return Ok(());
        }
        // A deduped pass re-drives waiters only for capabilities this
        // pass freshly confirmed for the scope's required roles.
        let confirmed_for_scope = match &scoped_work {
            Some(_) => scoped_required_proven,
            None => publication_probed || review_probed || discussion_probed,
        };
        let mut capabilities: Vec<CapabilityEntry> = config
            .declared_capabilities
            .iter()
            .map(|capability| {
                // The scope's granted set is the Work's required
                // capability set: under a scope only those entries
                // take the fresh probed declaration; every other
                // entry repeats the previous report's row verbatim —
                // `support` included — so the bounded report cannot
                // widen authorization beyond the scope's grant, and a
                // carried grant can never become usable through a
                // support bit a pass neither owns nor probed. A probe
                // that could not prove the bound credential writes
                // back exactly what it read: the in-scope entry
                // carries the previous row verbatim too — `support`
                // included — so the failed probe can neither promote
                // a carried grant through a fresh support bit nor
                // downgrade what a stronger report recorded.
                let scoped_refresh = scoped_refresh_capability(*capability);
                let probes = capability_probes(capability);
                let proven = probes.iter().all(|permissions| permissions.is_some());
                let carries_previous = !scoped_refresh || (scoped_work.is_some() && !proven);
                if carries_previous
                    && let Some(previous) = latest
                        .as_ref()
                        .and_then(|entries| entries.iter().find(|e| e.capability == *capability))
                {
                    return previous.clone();
                }
                let authorization = if scoped_refresh {
                    capability_authorization(*capability, &probes)
                } else {
                    CapabilityState::Unknown
                };
                CapabilityEntry {
                    capability: *capability,
                    support: if Self::implements(*capability) {
                        CapabilityState::Supported
                    } else {
                        CapabilityState::Denied
                    },
                    authorization,
                }
            })
            .collect();
        capabilities.sort_by_key(|entry| entry.capability);
        if latest
            .as_ref()
            .is_some_and(|entries| same_capability_set(entries, &capabilities))
        {
            // An unchanged report costs no durable row — but the pass
            // still owes the `capability_held` re-drive the suppressed
            // ingest would have run: the sweep is the only event that
            // releases a parked publish chain, and a Work whose merged
            // report repeats the latest (an earlier bounded report
            // already recorded its grant) would otherwise stay parked
            // behind an authorized ledger forever. The re-drive takes
            // the suppressed observation's bound: the scoped Work for
            // a bounded pass, host-wide for an unscoped one. A pass
            // that proved nothing re-drives nothing: the released rows
            // are always ones this pass freshly confirmed.
            if confirmed_for_scope {
                workloop_core::work::reassess_capability_waiters(
                    store,
                    config,
                    &host,
                    scoped_work.as_ref().map(|work| &work.id),
                    now_unix_seconds,
                )?;
            }
            return Ok(());
        }
        self.ingest(
            store,
            config,
            Observation {
                delivery: None,
                subject_work_id: scoped_work.map(|work| work.id),
                subject_execution_id: None,
                fact: ObservationFact::CapabilityReport { host, capabilities },
                observed_unix_seconds: now_unix_seconds,
            },
            now_unix_seconds,
        )?;
        Ok(())
    }

    /// The §6 coverage pass (`docs/review-arming.md`): enumerate the
    /// open pull requests of each configured repository and let Core
    /// classify each `(change, head)`, emit bounded arm requests, and
    /// record the per-head coverage row. Read-only toward the host —
    /// the enumeration is the only remote read and nothing writes to
    /// a pull. A repository the transport cannot enumerate is held
    /// for a later pass with the recorded reason.
    ///
    /// `deadline` bounds servicing — repositories visited, pulls
    /// classified — while `read_deadline` bounds the enumeration's
    /// remote call itself. The two are deliberately separate
    /// (`docs/execution-loop.md`): the bounds cap servicing, never
    /// the listing, so a maintenance servicing window can never hold
    /// a slow-but-finite listing back pass after pass.
    #[allow(clippy::too_many_arguments)]
    pub fn reconcile_review_coverage(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        read_deadline: Option<i64>,
        repositories: &[RepositoryRef],
        bounds: &ScanBounds,
    ) -> Result<CoverageReport, StoreError> {
        // Host-level reads are ambient work — the same rule
        // `refresh_sources` applies: no intent's bound credential
        // leaks into the enumeration, and the pass's read deadline
        // bounds the one remote call the scan makes.
        self.client.set_credential(None);
        // The install is unconditional on the sticky client: an
        // unbounded enumeration clears the slot instead of inheriting
        // a previous leg's deadline.
        let now = clock();
        self.client.set_read_deadline(read_deadline.map(|d| {
            let remaining = d.saturating_sub(now).max(0) as u64;
            Instant::now() + Duration::from_secs(remaining)
        }));
        crate::coverage::reconcile_review_coverage(
            store,
            config,
            repositories,
            bounds,
            clock,
            deadline,
            read_deadline,
            &mut |repository| {
                let pulls = self
                    .client
                    .list_open_pull_requests(repository)
                    .map_err(|error| StoreError::Internal {
                        detail: format!("open-pull enumeration: {}", api_reason(&error)),
                    })?;
                Ok(pulls
                    .iter()
                    .filter_map(|pull| crate::coverage::observed_pull(repository, pull))
                    .collect())
            },
        )
    }

    pub fn refresh_sources(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
    ) -> Result<SourceRefreshReport, StoreError> {
        let mut snapshots = Vec::new();
        let mut report = self.refresh_sources_retaining(
            store,
            config,
            clock,
            deadline,
            scope,
            &mut |read, _now| {
                snapshots.push(read);
                Ok(())
            },
        )?;
        report.snapshots = snapshots;
        Ok(report)
    }

    /// Refresh with the retention callback invoked for each completed
    /// authoritative issue read before its observation is ingested
    /// (#329 review): snapshot persistence is charged to the same item
    /// loop as the read, so a class-window cut lands between complete
    /// items and never leaves an ingested observation without its
    /// retained snapshot. The timestamp is the pass's own
    /// refresh-start clock reading.
    pub fn refresh_sources_retaining(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        clock: &mut dyn FnMut() -> i64,
        deadline: Option<i64>,
        scope: Option<&WorkId>,
        retain: &mut dyn FnMut(crate::api::IssueSnapshotRead, i64) -> Result<(), StoreError>,
    ) -> Result<SourceRefreshReport, StoreError> {
        // Host-level reads are ambient work: the transport's bound
        // credential is per intent and an earlier attempt's binding
        // must not leak into capability probing or source reads —
        // reset to the ambient identity before any refresh read.
        self.client.set_credential(None);
        let now = clock();
        let mut report = SourceRefreshReport {
            now_unix_seconds: now,
            ..SourceRefreshReport::default()
        };
        // The install is unconditional on the sticky client: an
        // unbounded refresh clears the slot instead of inheriting a
        // previous leg's deadline.
        self.client.set_read_deadline(deadline.map(|d| {
            let remaining = d.saturating_sub(now).max(0) as u64;
            Instant::now() + Duration::from_secs(remaining)
        }));
        // Every pass issues the capability report it can honestly
        // emit. The unscoped pass owns the host's complete
        // declaration; a scoped (`run --work`) pass issues a bounded
        // report carrying the scoped Work as subject, so the
        // ingest's `capability_held` re-drive touches only that
        // Work's lane and a scoped-only installation recovers a
        // poisoned ledger without an unscoped pass (#454).
        self.report_capabilities(store, config, now, scope)?;
        // The declared sources and attributed change pairs form ONE
        // worklist ordered least-recently-serviced — the durable
        // per-candidate cursor on each Work's usage row is the same
        // machinery the merge legs already rotate by (#329 review,
        // docs/execution-loop.md §29): the shared class window is
        // consumed in service order across both item kinds, every
        // completed service stamps its position in place, and the
        // deferred tail leads the next pass instead of the leading
        // set re-reading every pass. The eligibility filters run
        // while the list is built — a window that crosses over only
        // candidates the pass would skip anyway stops no serviceable
        // work, so it stamps no cut and names no deferred remainder.
        let mut deduped = BTreeSet::new();
        // One fair queue across every polled kind (#852): issue
        // sources, change-head pairs and merge checks/scans are ordered
        // together by each target's durable least-recently-serviced
        // key `(observed, serviced_seq)`. A bounded pass that runs out
        // of its deadline defers the tail in that service order, so
        // the deferred tail rotates instead of the same leading set
        // winning every pass while trail kinds starve.
        let mut tasks: Vec<PollTask> = Vec::new();
        let mut retired_targets: Vec<(WorkId, PollTarget)> = Vec::new();
        let mut retired = 0usize;
        for (_position, work_id, execution_id, source) in
            declared_sources_with_position(store, scope)?
        {
            if !work_bound_to_config(store, config, self.bound_host.as_ref(), &work_id)? {
                continue;
            }
            tasks.push(PollTask {
                position: (i64::MIN, 0),
                live: true,
                class: PollClass::Intake,
                kind: 0,
                body: PollTaskBody::Issue {
                    work_id,
                    execution_id,
                    source,
                },
            });
        }
        // Liveness is read once per pass: only an active Execution
        // owes its change a poll — the same scope `declared_sources`
        // applies to issue reads — so a finished Work's pair is
        // skipped before the deadline accounting: never polled,
        // never a deferred subject, never a queue occupant the live
        // reads wait behind (#794). Its merge evidence stays the
        // merge-check worklist's maintenance, serviced deprioritized
        // below every live candidate.
        let live_executions: HashMap<WorkId, ExecutionId> = store.transact(|tx| {
            Ok(tx
                .nonterminal_executions()?
                .into_iter()
                .map(|execution| (execution.work_id, execution.id))
                .collect())
        })?;
        for (work_id, change) in attributed_change_pairs(store, scope)? {
            let Some(execution_id) = live_executions.get(&work_id).cloned() else {
                continue;
            };
            if change.repository != config.host.repository
                || !work_bound_to_config(store, config, self.bound_host.as_ref(), &work_id)?
            {
                continue;
            }
            // A close already observed on this Work retires the change
            // from the live-head poll queue (#578, #885): the lane's
            // publication path re-mints a fresh open rather than
            // watching the dead request forever.
            if change_currently_closed(store, &work_id, &change)? {
                retired += 1;
                retired_targets.push((work_id.clone(), PollTarget::ChangePoll(change.clone())));
                continue;
            }
            tasks.push(PollTask {
                position: (i64::MIN, 0),
                live: true,
                class: PollClass::Progress,
                kind: 1,
                body: PollTaskBody::ChangePair {
                    work_id,
                    execution_id,
                    change,
                },
            });
        }
        let merge_worklist =
            self.recorded_merge_candidates(store, config, scope, &live_executions)?;
        retired += merge_worklist.retired;
        retired_targets.extend(merge_worklist.retired_targets.iter().cloned());
        for (live, candidate) in merge_worklist.detections {
            tasks.push(PollTask {
                position: (i64::MIN, 0),
                live,
                class: if live {
                    PollClass::Progress
                } else {
                    PollClass::Maintenance
                },
                kind: 2,
                body: PollTaskBody::Merge { candidate },
            });
        }
        for group in merge_worklist.scans {
            let live = group.live;
            tasks.push(PollTask {
                position: (i64::MIN, 0),
                live,
                class: if live {
                    PollClass::Progress
                } else {
                    PollClass::Maintenance
                },
                kind: 2,
                body: PollTaskBody::MergeScan { group },
            });
        }
        // Register never-serviced targets in live-before-dead order so
        // an equally fresh live target keeps its documented priority
        // (#794), then use each target's durable position as the
        // shared least-recently-serviced key (#852).
        // A pass whose deadline already elapsed consumes no slot, so
        // it registers no arrival positions and reports the remainder
        // in the queue's declaration/service order.
        if !deadline.is_some_and(|d| now >= d) {
            let mut ranges: Vec<(usize, usize)> = vec![(0, 0); tasks.len()];
            let mut registration: Vec<(WorkId, PollTarget)> = Vec::new();
            let order: Vec<usize> = tasks
                .iter()
                .enumerate()
                .filter(|(_, task)| task.live)
                .chain(tasks.iter().enumerate().filter(|(_, task)| !task.live))
                .map(|(index, _)| index)
                .collect();
            for index in order {
                let start = registration.len();
                match &tasks[index].body {
                    PollTaskBody::Issue {
                        work_id, source, ..
                    } => registration
                        .push((work_id.clone(), PollTarget::Issue(source.issue.clone()))),
                    PollTaskBody::ChangePair {
                        work_id, change, ..
                    } => {
                        registration.push((work_id.clone(), PollTarget::ChangePoll(change.clone())))
                    }
                    PollTaskBody::Merge { candidate } => {
                        for member in &candidate.members {
                            registration.push((
                                member.work_id.clone(),
                                PollTarget::MergeCheck(candidate.change.clone()),
                            ));
                        }
                    }
                    PollTaskBody::MergeScan { group } => {
                        for candidate in &group.candidates {
                            for member in &candidate.members {
                                registration.push((
                                    member.work_id.clone(),
                                    PollTarget::MergeCheck(candidate.change.clone()),
                                ));
                            }
                        }
                    }
                }
                ranges[index] = (start, registration.len());
            }
            let positions = register_poll_targets(store, now, &registration)?;
            for (index, (start, end)) in ranges.into_iter().enumerate() {
                if start == end {
                    continue;
                }
                let position = positions[start..end]
                    .iter()
                    .copied()
                    .min()
                    .unwrap_or((i64::MIN, 0));
                tasks[index].position = position;
                match &mut tasks[index].body {
                    PollTaskBody::Merge { candidate } => candidate.key = position,
                    PollTaskBody::MergeScan { group } => {
                        group.key = position;
                        for candidate in &mut group.candidates {
                            candidate.key = position;
                        }
                    }
                    _ => {}
                }
            }
        }
        // Bounded fair scheduling across the three classes (#885):
        // progress-critical observations lead, live intake issue reads
        // follow, and historical maintenance gets a durable bounded
        // service share rotated by the persisted pass counter. Within
        // each class the durable least-recently-serviced key (#852)
        // still rotates every target, so no kind or Work is starved.
        let (mut progress_tasks, mut intake_tasks, mut maintenance_tasks): (
            Vec<PollTask>,
            Vec<PollTask>,
            Vec<PollTask>,
        ) = (Vec::new(), Vec::new(), Vec::new());
        for task in tasks {
            let age = if task.position.0 == i64::MIN {
                0
            } else {
                now.saturating_sub(task.position.0).max(0)
            };
            match task.class {
                PollClass::Progress => {
                    report.oldest_progress_age_seconds =
                        report.oldest_progress_age_seconds.max(age);
                    progress_tasks.push(task);
                }
                PollClass::Intake => {
                    report.oldest_intake_age_seconds = report.oldest_intake_age_seconds.max(age);
                    intake_tasks.push(task);
                }
                PollClass::Maintenance => {
                    report.oldest_maintenance_age_seconds =
                        report.oldest_maintenance_age_seconds.max(age);
                    maintenance_tasks.push(task);
                }
            }
        }
        for class_tasks in [
            &mut progress_tasks,
            &mut intake_tasks,
            &mut maintenance_tasks,
        ] {
            class_tasks.sort_by_key(|task| (task.position, task.kind));
        }
        let total_tasks = progress_tasks.len() + intake_tasks.len() + maintenance_tasks.len();
        let pass_seq = if total_tasks > 0 {
            next_poll_pass(store)?
        } else {
            0
        };
        let cycle = [
            PollClass::Progress,
            PollClass::Progress,
            PollClass::Intake,
            PollClass::Maintenance,
        ];
        let offset = if pass_seq == 0 {
            0
        } else {
            ((pass_seq - 1) % cycle.len() as u64) as usize
        };
        let mut progress_iter = progress_tasks.into_iter();
        let mut intake_iter = intake_tasks.into_iter();
        let mut maintenance_iter = maintenance_tasks.into_iter();
        let mut ordered: Vec<PollTask> = Vec::with_capacity(total_tasks);
        while ordered.len() < total_tasks {
            let mut progressed = false;
            for step in 0..cycle.len() {
                let class = cycle[(offset + step) % cycle.len()];
                let task = match class {
                    PollClass::Progress => progress_iter.next(),
                    PollClass::Intake => intake_iter.next(),
                    PollClass::Maintenance => maintenance_iter.next(),
                };
                if let Some(task) = task {
                    ordered.push(task);
                    progressed = true;
                    if ordered.len() == total_tasks {
                        break;
                    }
                }
            }
            if !progressed {
                break;
            }
        }
        retire_poll_enqueues(store, &retired_targets)?;
        report.poll_tasks = total_tasks;
        report.retired = retired;
        let mut merge_state = MergeRecheckState {
            scanned_targets: HashMap::new(),
            merge_scans: 0,
            rechecked: 0,
            merge_checks: 0,
            check_epoch: new_id("merge-check"),
        };
        // A read cut by the shared read deadline proves the shared
        // read window is spent: the remaining issue reads defer for
        // the next pass instead of spending empty sub-second calls
        // that would also be cut (#881). A per-call timeout that hit
        // the transport ceiling does not exhaust the shared window,
        // so only that read defers and the remaining reads continue.
        let mut read_deadline_exhausted = false;
        for task in ordered {
            match task.body {
                PollTaskBody::Issue {
                    work_id,
                    execution_id,
                    source,
                } => {
                    let key = source.issue.to_string();
                    if read_deadline_exhausted || deadline.is_some_and(|d| clock() >= d) {
                        report.deadline_cut = true;
                        report.intake_deferred += 1;
                        report.deferred.push(key);
                        continue;
                    }
                    // The transport serves exactly one host instance: a
                    // declared source on any other host can never be read
                    // through it, so it records `unavailable` — the source
                    // gate holds — rather than reading a same-slug issue on
                    // the served host and binding the foreign identity to the
                    // wrong remote's state.
                    let served = canonical_host_instance(source.issue.repository.host.as_str())
                        == canonical_host_instance(config.host.repository.host.as_str());
                    let remote = if !served {
                        None
                    } else {
                        match self.client.read_issue(&source.issue) {
                            Ok(remote) => Some(remote),
                            Err(error) if error.is_deadline_cut() => {
                                // The read was cut by the read deadline,
                                // not answered by the host. Defer the
                                // source to the next pass rather than
                                // recording an unavailability the host
                                // never reported (#881). The attempted
                                // slot stamps the durable attempt cursor
                                // (#885) so one slow/unavailable source
                                // rotates behind the rest of the queue
                                // instead of pinning its head forever.
                                report.deadline_cut = true;
                                self.ingest(
                                    store,
                                    config,
                                    Observation {
                                        delivery: None,
                                        subject_work_id: Some(work_id.clone()),
                                        subject_execution_id: None,
                                        fact: ObservationFact::SourceRefresh {
                                            issue: source.issue.clone(),
                                        },
                                        observed_unix_seconds: now,
                                    },
                                    now,
                                )?;
                                // Only a spent shared read deadline
                                // defers the remaining reads: a cut on
                                // the transport's per-call ceiling
                                // defers this source alone and keeps
                                // serving the rest (#881).
                                if error.exhausts_read_deadline() {
                                    read_deadline_exhausted = true;
                                }
                                report.intake_deferred += 1;
                                report.deferred.push(key);
                                continue;
                            }
                            Err(_) => None,
                        }
                    };
                    let (revision, digest, state) = match &remote {
                        Some(remote) => (
                            remote.source_revision.clone(),
                            remote.content_digest.clone(),
                            remote.state.clone(),
                        ),
                        None => (String::new(), String::new(), IssueState::Unavailable),
                    };
                    // Every completed authoritative read is carried out for
                    // retention — even when the recorded observation is
                    // unchanged — so the composition root can (re)retain the
                    // immutable snapshot body a bound request resolves.
                    // Retention runs here, before the observation is
                    // ingested: a retention fault or a deadline cut lands
                    // between complete items instead of leaving an ingested
                    // observation without its snapshot.
                    if let Some(remote) = &remote {
                        retain(
                            crate::api::IssueSnapshotRead {
                                issue: source.issue.clone(),
                                source_revision: remote.source_revision.clone(),
                                content_digest: remote.content_digest.clone(),
                                title: remote.title.clone(),
                                body: remote.body.clone(),
                            },
                            now,
                        )?;
                    }
                    // The consumed slot stamps the source's durable service
                    // cursor — including a deduped or unavailable read, which
                    // appends no `Issue` fact — so the deferred tail rotates
                    // least-recently-serviced instead of the same leading set
                    // winning every pass (#809). The fact is a service
                    // envelope only: ingest stamps the cursor and appends no
                    // observation row.
                    self.ingest(
                        store,
                        config,
                        Observation {
                            delivery: None,
                            subject_work_id: Some(work_id.clone()),
                            // The service record is a position, not history —
                            // it carries no execution subject, same as the
                            // `MergeCheck` envelope.
                            subject_execution_id: None,
                            fact: ObservationFact::SourceRefresh {
                                issue: source.issue.clone(),
                            },
                            observed_unix_seconds: now,
                        },
                        now,
                    )?;
                    report.intake_processed += 1;
                    let latest = latest_recorded_issue(store, &work_id, &source.issue)?;
                    if latest.as_ref() == Some(&(revision.clone(), digest.clone(), state.clone())) {
                        // The read itself still happened: the recorded gate
                        // re-derives on it after the pass (below). No new fact
                        // is ingested — the reread stays a no-op for the log.
                        deduped.insert(work_id);
                        report.unchanged += 1;
                        continue;
                    }
                    self.ingest(
                        store,
                        config,
                        Observation {
                            delivery: None,
                            subject_work_id: Some(work_id),
                            subject_execution_id: Some(execution_id),
                            fact: ObservationFact::Issue {
                                issue: source.issue,
                                source_revision: revision,
                                content_digest: digest,
                                state,
                            },
                            observed_unix_seconds: now,
                        },
                        now,
                    )?;
                    report.ingested += 1;
                }
                PollTaskBody::ChangePair {
                    work_id,
                    execution_id,
                    change,
                } => {
                    let key = format!("{}:{change}", work_id.0);
                    if let Some(d) = deadline
                        && clock() >= d
                    {
                        report.deadline_cut = true;
                        report.progress_deferred += 1;
                        report.deferred.push(key);
                        continue;
                    }
                    // The consumed poll slot stamps the pair's durable
                    // service cursor even when the poll lands unchanged
                    // or unavailable and appends no observation row —
                    // so a stable or failing pair cannot pin the head
                    // of the queue and starve the deferred tail (#852).
                    self.ingest(
                        store,
                        config,
                        Observation {
                            delivery: None,
                            subject_work_id: Some(work_id.clone()),
                            subject_execution_id: None,
                            fact: ObservationFact::ChangePoll {
                                change: change.clone(),
                            },
                            observed_unix_seconds: now,
                        },
                        now,
                    )?;
                    let before = self.poll_records;
                    self.refresh_change_for_work(
                        store,
                        config,
                        &change,
                        &work_id,
                        &Some(execution_id),
                        now,
                    )?;
                    if self.poll_records != before {
                        report.ingested += 1;
                    } else {
                        report.unchanged += 1;
                    }
                    report.progress_processed += 1;
                }
                PollTaskBody::Merge { candidate } => {
                    let before_deferred = report.deferred.len();
                    self.service_merge_candidate(
                        store,
                        config,
                        scope,
                        deadline,
                        clock,
                        now,
                        &mut report,
                        &mut merge_state,
                        candidate,
                    )?;
                    let deferred = report.deferred.len() - before_deferred;
                    if task.class == PollClass::Progress {
                        if deferred > 0 {
                            report.progress_deferred += deferred;
                        } else {
                            report.progress_processed += 1;
                        }
                    } else if deferred > 0 {
                        report.maintenance_deferred += deferred;
                    } else {
                        report.maintenance_processed += 1;
                    }
                }
                PollTaskBody::MergeScan { group } => {
                    let before_deferred = report.deferred.len();
                    self.service_merge_scan_group(
                        store,
                        config,
                        scope,
                        deadline,
                        clock,
                        now,
                        &mut report,
                        &mut merge_state,
                        group,
                    )?;
                    let deferred = report.deferred.len() - before_deferred;
                    if task.class == PollClass::Progress {
                        if deferred > 0 {
                            report.progress_deferred += 1;
                        } else {
                            report.progress_processed += 1;
                        }
                    } else if deferred > 0 {
                        report.maintenance_deferred += 1;
                    } else {
                        report.maintenance_processed += 1;
                    }
                }
            }
        }
        // A deduped read still re-evaluates the recorded gate: a gate
        // recorded under an older basis re-derives on it rather than
        // holding a stale classification until the remote moves again
        // (#703) — one transaction for the whole pass. An ingest error
        // above aborts the pass before this runs; the stale gate fails
        // closed (held, never released) and the next pass re-derives it.
        workloop_core::work::reassess_source_gates(store, &deduped, now)?;
        Ok(report)
    }

    /// The durable ordering record every issued merge-detection read
    /// and every consumed merge-scan slot leaves behind: ingest stamps
    /// the pair's service cursor on the Work's usage row — one bounded
    /// record per pair, overwritten in place, never a log of services.
    /// The head is the pull-reported or recorded head when it is a
    /// usable revision, else the last recorded head so the pair still
    /// advances the least-recently-serviced key. A pair with no usable
    /// head at all records nothing — there is no truthful head to bind.
    #[allow(clippy::too_many_arguments)]
    fn record_merge_check(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        work_id: &WorkId,
        change: &ChangeRequestRef,
        reported_head: Option<&str>,
        check_epoch: &str,
        now: i64,
    ) -> Result<(), StoreError> {
        let head = match reported_head.and_then(|object| {
            CommitRevision::new(change.repository.clone(), object.to_string()).ok()
        }) {
            Some(head) => Some(head),
            None => latest_recorded_head(store, work_id, change)?
                .and_then(|object| CommitRevision::new(change.repository.clone(), object).ok()),
        };
        let Some(head) = head else { return Ok(()) };
        self.poll_ingest(
            store,
            config,
            Observation {
                delivery: Some(DeliveryId {
                    scope: DeliveryScope::Host {
                        host: change.repository.host.clone(),
                    },
                    source: "github.merge".into(),
                    event_id: format!(
                        "merge-check:{}:{}@{}#{check_epoch}",
                        work_id.0, change, head.object
                    ),
                }),
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::MergeCheck {
                    change: change.clone(),
                    head,
                },
                observed_unix_seconds: now,
            },
            now,
        )
    }

    /// Every merge-check/merge-scan work item for the pass, derived per
    /// change (#744), grouped recorded merges per repository/target
    /// branch, and retired where no settlement obligation remains
    /// (#794, #852, #885).
    fn recorded_merge_candidates(
        &self,
        store: &impl Store,
        config: &WorkloopConfig,
        scope: Option<&WorkId>,
        live_executions: &HashMap<WorkId, ExecutionId>,
    ) -> Result<MergeWorklist, StoreError> {
        let mut candidates: Vec<(bool, MergeCandidate)> = Vec::new();
        let mut positions: HashMap<ChangeRequestRef, usize> = HashMap::new();
        for (work_id, change) in recorded_change_pairs(store, scope)? {
            if change.repository != config.host.repository
                || !work_bound_to_config(store, config, self.bound_host.as_ref(), &work_id)?
            {
                continue;
            }
            let recorded = latest_recorded_merge(store, &work_id, &change)?;
            // A never-serviced pair always sorts before a serviced
            // one, so the deferred tail is reached within ceil(N/bound)
            // passes; a recorded merge's scan stamps the same ordering
            // record a detection read does, so no constant leading set
            // can consume the scan bound on every pass.
            let key =
                latest_recorded_merge_check(store, &work_id, &change)?.unwrap_or((i64::MIN, 0));
            let member = MergeMember { work_id, recorded };
            match positions.entry(change.clone()) {
                Entry::Occupied(slot) => {
                    // One stale bound Work keeps the whole change at
                    // the head of the queue; equal keys keep
                    // first-seen order so the sort is fully
                    // deterministic.
                    let candidate = &mut candidates[*slot.get()];
                    candidate.1.key = candidate.1.key.min(key);
                    candidate.1.members.push(member);
                }
                Entry::Vacant(slot) => {
                    slot.insert(candidates.len());
                    candidates.push((
                        false,
                        MergeCandidate {
                            key,
                            change,
                            members: vec![member],
                        },
                    ));
                }
            }
        }
        for (live, candidate) in &mut candidates {
            *live = candidate
                .members
                .iter()
                .any(|member| live_executions.contains_key(&member.work_id));
        }
        // Open unmerged changes on a target branch are the sibling
        // conflict-repair obligations that keep a recorded merge's
        // target scan alive (#885). They are read store-wide without
        // the pass scope: a scoped `--work` refresh must never retire a
        // target whose obligation lives on an out-of-scope Work. A
        // branch-named change with no durable target yet is treated
        // conservatively as an obligation on every branch rather than
        // silently retiring a real scan.
        let open_obligations = store_merge_obligations(store, config, self.bound_host.as_ref())?;
        let mut worklist = MergeWorklist {
            detections: Vec::new(),
            scans: Vec::new(),
            retired: 0,
            retired_targets: Vec::new(),
        };
        let mut scan_ports: HashMap<(String, String), usize> = HashMap::new();
        for (live, candidate) in candidates {
            let all_closed = {
                let mut closed = true;
                for member in &candidate.members {
                    if !change_currently_closed(store, &member.work_id, &candidate.change)? {
                        closed = false;
                        break;
                    }
                }
                closed
            };
            let recorded = candidate
                .members
                .iter()
                .find_map(|member| member.recorded.clone());
            let Some((_, _, target_branch)) = recorded else {
                if all_closed {
                    worklist.retired += 1;
                    for member in &candidate.members {
                        worklist.retired_targets.push((
                            member.work_id.clone(),
                            PollTarget::MergeCheck(candidate.change.clone()),
                        ));
                    }
                    continue;
                }
                worklist.detections.push((live, candidate));
                continue;
            };
            let all_recorded = candidate
                .members
                .iter()
                .all(|member| member.recorded.is_some());
            if all_closed || all_recorded {
                let obligation = open_obligations.iter().any(|open| {
                    open.repository == candidate.change.repository
                        && (open.target.is_none() || open.target.as_deref() == Some(&target_branch))
                });
                if !obligation {
                    worklist.retired += 1;
                    for member in &candidate.members {
                        worklist.retired_targets.push((
                            member.work_id.clone(),
                            PollTarget::MergeCheck(candidate.change.clone()),
                        ));
                    }
                    continue;
                }
            }
            let target_live = open_obligations.iter().any(|open| {
                open.live
                    && open.repository == candidate.change.repository
                    && (open.target.is_none() || open.target.as_deref() == Some(&target_branch))
            });
            let key = (
                candidate.change.repository.to_string(),
                target_branch.clone(),
            );
            let group_live = live || target_live;
            match scan_ports.entry(key) {
                Entry::Occupied(slot) => {
                    let group = &mut worklist.scans[*slot.get()];
                    group.key = group.key.min(candidate.key);
                    group.live = group.live || group_live;
                    group.candidates.push(candidate);
                }
                Entry::Vacant(slot) => {
                    slot.insert(worklist.scans.len());
                    worklist.scans.push(MergeScanGroup {
                        repository: candidate.change.repository.clone(),
                        target_branch: target_branch.clone(),
                        key: candidate.key,
                        live: group_live,
                        candidates: vec![candidate],
                    });
                }
            }
        }
        Ok(worklist)
    }

    /// Service one grouped recorded-merge scan: the per-target branch
    /// read and sibling scan run once in the group's first candidate;
    /// the remaining recorded merges on the branch mint any missing
    /// evidence and stamp their cursors from the scanned base without
    /// another remote read (#885).
    #[allow(clippy::too_many_arguments)]
    fn service_merge_scan_group(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        scope: Option<&WorkId>,
        deadline: Option<i64>,
        clock: &mut dyn FnMut() -> i64,
        now: i64,
        report: &mut SourceRefreshReport,
        state: &mut MergeRecheckState,
        group: MergeScanGroup,
    ) -> Result<(), StoreError> {
        let _ = (&group.repository, &group.target_branch);
        for candidate in group.candidates {
            self.service_merge_candidate(
                store, config, scope, deadline, clock, now, report, state, candidate,
            )?;
        }
        Ok(())
    }

    /// Service one merge candidate: detection read for an unobserved
    /// merge, or a bounded base/sibling scan for a recorded merge. The
    /// pass-wide budgets and scanned-target set ride `state`, so the
    /// fair scheduler can interleave this candidate with other polled
    /// kinds (#852).
    #[allow(clippy::too_many_arguments)]
    fn service_merge_candidate(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        scope: Option<&WorkId>,
        deadline: Option<i64>,
        clock: &mut dyn FnMut() -> i64,
        now: i64,
        report: &mut SourceRefreshReport,
        state: &mut MergeRecheckState,
        candidate: MergeCandidate,
    ) -> Result<(), StoreError> {
        let MergeRecheckState {
            scanned_targets,
            merge_scans,
            rechecked,
            merge_checks,
            check_epoch,
        } = state;
        let check_epoch = check_epoch.as_str();
        for MergeCandidate {
            change, members, ..
        } in std::iter::once(candidate)
        {
            // A merge already recorded on any bound Work needs no pull
            // re-read: its head, base and target branch are durable
            // evidence. Only an unobserved merge is read to detect it —
            // and that read holds the same deadline and per-pass bound
            // as every other remote read in this loop.
            let recorded = members.iter().find_map(|member| member.recorded.clone());
            let (head, target_branch, base_hint, newly_detected) = match recorded {
                Some((head, base, target_branch)) => (head, target_branch, Some(base), false),
                None => {
                    // The item bound takes attribution precedence:
                    // once it has bound the pass, the remaining
                    // candidates count as a bound remainder — a clock
                    // crossing while deferring them is never a window
                    // cut (#329 review).
                    if *merge_checks >= MAX_MERGE_CHECKS_PER_PASS {
                        report.deferred.push(format!("merge-check:{change}"));
                        continue;
                    }
                    if deadline.is_some_and(|d| clock() >= d) {
                        report.deadline_cut = true;
                        report.deferred.push(format!("merge-check:{change}"));
                        continue;
                    }
                    // Every issued detection read consumes the bound —
                    // a refused or failed call was still a remote read.
                    *merge_checks += 1;
                    report.merge_detections += 1;
                    let pull = match self
                        .client
                        .read_pull(&change.repository, &change.change_request)
                    {
                        Ok(pull) => pull,
                        // A read outage invents no merge and no conflict,
                        // but the read still ran — it must leave the
                        // durable ordering record on every bound Work or
                        // the failing change leads the queue again on
                        // every later pass and starves the deferred tail.
                        Err(_) => {
                            for member in &members {
                                self.record_merge_check(
                                    store,
                                    config,
                                    &member.work_id,
                                    &change,
                                    None,
                                    check_epoch,
                                    now,
                                )?;
                            }
                            continue;
                        }
                    };
                    if !pull.merged {
                        // A closed-unmerged pull retires each bound open
                        // stage the same way the bound-change refresh
                        // reports it (#578). The durable check record
                        // still advances the ordering key.
                        if pull.state == PullState::Closed {
                            for member in &members {
                                self.poll_ingest(
                                    store,
                                    config,
                                    Observation {
                                        delivery: Some(DeliveryId {
                                            scope: DeliveryScope::Host {
                                                host: change.repository.host.clone(),
                                            },
                                            source: "github.merge".into(),
                                            event_id: format!(
                                                "merge-closed:{}:{change}#{check_epoch}",
                                                member.work_id.0.as_str(),
                                            ),
                                        }),
                                        subject_work_id: Some(member.work_id.clone()),
                                        subject_execution_id: None,
                                        fact: ObservationFact::ChangeClosed {
                                            change: change.clone(),
                                        },
                                        observed_unix_seconds: now,
                                    },
                                    now,
                                )?;
                            }
                        }
                        // The durable check record is the ordering key
                        // the next pass sorts on; without it the same
                        // leading changes would be re-read every pass and
                        // the deferred tail would never be reached.
                        for member in &members {
                            self.record_merge_check(
                                store,
                                config,
                                &member.work_id,
                                &change,
                                Some(&pull.head_sha),
                                check_epoch,
                                now,
                            )?;
                        }
                        continue;
                    }
                    let Ok(head) =
                        CommitRevision::new(change.repository.clone(), pull.head_sha.clone())
                    else {
                        // A merged pull whose reported head cannot be
                        // bound still consumed the read — advance the
                        // ordering key the same way a failed read does.
                        for member in &members {
                            self.record_merge_check(
                                store,
                                config,
                                &member.work_id,
                                &change,
                                Some(&pull.head_sha),
                                check_epoch,
                                now,
                            )?;
                        }
                        continue;
                    };
                    let hint = (!pull.base_sha.is_empty())
                        .then(|| {
                            CommitRevision::new(change.repository.clone(), pull.base_sha.clone())
                                .ok()
                        })
                        .flatten();
                    (head, pull.target_branch.clone(), hint, true)
                }
            };
            if let Some(scanned_base) = scanned_targets.get(&target_branch) {
                // This pass already scanned the target; another merge on
                // the same branch adds no new base or sibling set. A
                // bound Work lacking the merge record still receives it —
                // a just-detected merge binds the scanned base, a
                // recorded merge binds its durable tuple — and every
                // member's cursor advances: the scan that already ran
                // covered this change's service, so it must not lead
                // the queue again for a redundant rescan next pass.
                for member in &members {
                    if member.recorded.is_some() {
                        continue;
                    }
                    let evidence_base = if newly_detected {
                        scanned_base.clone()
                    } else {
                        base_hint.clone().unwrap_or_else(|| scanned_base.clone())
                    };
                    self.poll_ingest(
                        store,
                        config,
                        Observation {
                            delivery: Some(DeliveryId {
                                scope: DeliveryScope::Host {
                                    host: change.repository.host.clone(),
                                },
                                source: "github.merge".into(),
                                event_id: format!(
                                    "merge:{}:{}@{}:{}",
                                    member.work_id.0, change, head.object, evidence_base.object
                                ),
                            }),
                            subject_work_id: Some(member.work_id.clone()),
                            subject_execution_id: None,
                            fact: ObservationFact::ChangeMerged {
                                change: change.clone(),
                                head: head.clone(),
                                base: evidence_base,
                                target_branch: target_branch.clone(),
                            },
                            observed_unix_seconds: now,
                        },
                        now,
                    )?;
                }
                for member in &members {
                    self.record_merge_check(
                        store,
                        config,
                        &member.work_id,
                        &change,
                        Some(&head.object),
                        check_epoch,
                        now,
                    )?;
                }
                continue;
            }
            // The item bound takes attribution precedence: once it
            // has bound the pass, the remaining candidates count as a
            // bound remainder — a clock crossing while deferring them
            // is never a window cut (#329 review).
            if *merge_scans >= MAX_MERGE_RECHECKS_PER_PASS {
                if newly_detected {
                    // A detection read consumed this pass and discovered
                    // the merge, but the scan window closed before the
                    // scan started: stamp the service cursor so the
                    // candidate rotates behind the unserviced tail
                    // instead of leading the queue again forever (#852).
                    for member in &members {
                        self.record_merge_check(
                            store,
                            config,
                            &member.work_id,
                            &change,
                            Some(&head.object),
                            check_epoch,
                            now,
                        )?;
                    }
                }
                report.deferred.push(format!("merge:{change}"));
                continue;
            }
            if deadline.is_some_and(|d| clock() >= d) {
                report.deadline_cut = true;
                if newly_detected {
                    for member in &members {
                        self.record_merge_check(
                            store,
                            config,
                            &member.work_id,
                            &change,
                            Some(&head.object),
                            check_epoch,
                            now,
                        )?;
                    }
                }
                report.deferred.push(format!("merge:{change}"));
                continue;
            }
            // The fresh target-branch read is the new base. The recorded
            // or pull-cached base is only the fallback: after a merge it
            // can lag the branch the sibling change must now rebase
            // onto, and the trigger must bind the revision actually
            // present.
            let base_object = self
                .client
                .read_branch(&change.repository, &target_branch)
                .ok()
                .flatten()
                .or_else(|| base_hint.as_ref().map(|base| base.object.clone()));
            let Some(base_object) = base_object else {
                // A merge whose new base cannot be established cannot
                // bind a repair; nothing is guessed. A detection read
                // still ran for a newly seen change, so it advances the
                // ordering key rather than leading the queue forever.
                if newly_detected {
                    for member in &members {
                        self.record_merge_check(
                            store,
                            config,
                            &member.work_id,
                            &change,
                            Some(&head.object),
                            check_epoch,
                            now,
                        )?;
                    }
                }
                continue;
            };
            let Ok(base) = CommitRevision::new(change.repository.clone(), base_object) else {
                if newly_detected {
                    for member in &members {
                        self.record_merge_check(
                            store,
                            config,
                            &member.work_id,
                            &change,
                            Some(&head.object),
                            check_epoch,
                            now,
                        )?;
                    }
                }
                continue;
            };
            // Mint the merge evidence for every bound Work lacking it:
            // a merge this pass just observed binds the fresh base —
            // the recorded fact's base is the target revision observed
            // immediately after the merge, durable proof that must
            // never be re-stamped with a later pass's fresh base — so
            // a bound Work that never recorded the merge receives the
            // recorded tuple. The fresh base still drives the sibling
            // scan below.
            for member in &members {
                if member.recorded.is_some() {
                    continue;
                }
                let evidence_base = if newly_detected {
                    base.clone()
                } else {
                    base_hint.clone().unwrap_or_else(|| base.clone())
                };
                self.poll_ingest(
                    store,
                    config,
                    Observation {
                        delivery: Some(DeliveryId {
                            scope: DeliveryScope::Host {
                                host: change.repository.host.clone(),
                            },
                            source: "github.merge".into(),
                            event_id: format!(
                                "merge:{}:{}@{}:{}",
                                member.work_id.0, change, head.object, evidence_base.object
                            ),
                        }),
                        subject_work_id: Some(member.work_id.clone()),
                        subject_execution_id: None,
                        fact: ObservationFact::ChangeMerged {
                            change: change.clone(),
                            head: head.clone(),
                            base: evidence_base,
                            target_branch: target_branch.clone(),
                        },
                        observed_unix_seconds: now,
                    },
                    now,
                )?;
            }
            report.merge_rechecks += 1;
            *merge_scans += 1;
            scanned_targets.insert(target_branch.clone(), base.clone());
            // A consumed scan slot stamps the same durable service
            // cursor a detection read does — on every bound Work: the
            // change sorts behind the never-serviced remainder next
            // pass instead of leading the queue again and starving
            // the deferred tail.
            for member in &members {
                self.record_merge_check(
                    store,
                    config,
                    &member.work_id,
                    &change,
                    Some(&head.object),
                    check_epoch,
                    now,
                )?;
            }
            let siblings = match self
                .client
                .list_open_pulls_on_base(&change.repository, &target_branch)
                .or_else(|_| {
                    self.client
                        .list_pulls_by_base(&change.repository, &target_branch)
                })
                .or_else(|_| {
                    self.client
                        .list_open_pulls(&change.repository, &target_branch)
                }) {
                Ok(siblings) => siblings,
                // The sibling list was unavailable: no fact is invented.
                Err(_) => continue,
            };
            // Candidate order is what makes the bound fair: a sibling
            // whose current `(head, base)` pair already has a settled
            // recorded verdict is final for that episode — any real
            // change moves the head or base and mints a new pair — so
            // it is never re-read. Unrecorded pairs and provisional
            // `Unknown` verdicts are read first, least recently
            // recorded first, so the pass-wide bound reaches the
            // deferred tail on a later pass instead of spending every
            // pass re-reading the same leading set.
            let mut candidates: Vec<(i64, RemotePull, WorkId, ChangeRequestRef)> = Vec::new();
            for sibling in siblings {
                if sibling.merged || sibling.id == change.change_request.as_str() {
                    continue;
                }
                if !sibling.target_branch.is_empty() && sibling.target_branch != target_branch {
                    continue;
                }
                let sibling_change = ChangeRequestRef {
                    repository: change.repository.clone(),
                    change_request: ChangeRequestId::trusted(sibling.id.clone()),
                    display_number: Some(sibling.display_number),
                };
                let Some((sibling_work, _)) = attribute_change(store, &sibling_change)? else {
                    // Only this installation's managed changes are
                    // re-checked; a foreign open change is not ours to
                    // repair.
                    continue;
                };
                if let Some(scoped) = scope
                    && &sibling_work != scoped
                {
                    // A scoped (`run --work`) pass records nothing for
                    // another Work: its merge may seed the scan, but a
                    // sibling owned outside the scope waits for the
                    // unscoped driver.
                    continue;
                }
                let recorded = latest_recorded_mergeability(
                    store,
                    &sibling_work,
                    &sibling_change,
                    &sibling.head_sha,
                    &base,
                )?;
                let key = match recorded {
                    Some((MergeabilityState::Unknown, observed)) => observed,
                    Some(_) => continue,
                    None => i64::MIN,
                };
                candidates.push((key, sibling, sibling_work, sibling_change));
            }
            candidates.sort_by_key(|candidate| candidate.0);
            for (_, sibling, sibling_work, sibling_change) in candidates {
                if *rechecked >= MAX_CONFLICT_RECHECKS_PER_PASS {
                    report.deferred.push(format!("merge-siblings:{change}"));
                    break;
                }
                if deadline.is_some_and(|d| clock() >= d) {
                    report.deadline_cut = true;
                    report.deferred.push(format!("merge-siblings:{change}"));
                    break;
                }
                let verdict = match self
                    .client
                    .read_mergeability(&sibling_change.repository, &sibling_change.change_request)
                {
                    Ok(verdict) => verdict,
                    Err(error) => RemoteMergeability {
                        change_id: sibling_change.change_request.as_str().to_string(),
                        head_sha: sibling.head_sha.clone(),
                        base_sha: (!sibling.base_sha.is_empty()).then(|| sibling.base_sha.clone()),
                        target_branch: sibling.target_branch.clone(),
                        state: MergeabilityState::Unknown,
                        conflicting_paths: sibling.conflicting_paths.clone(),
                        reason: Some(format!("mergeability read failed: {}", api_reason(&error))),
                    },
                };
                // Every remote verdict read consumes the pass-wide
                // sibling bound — re-reading a provisional `Unknown`
                // pair is still a re-check.
                *rechecked += 1;
                let head_object = if verdict.head_sha.is_empty() {
                    sibling.head_sha.clone()
                } else {
                    verdict.head_sha.clone()
                };
                let sibling_head =
                    CommitRevision::new(sibling_change.repository.clone(), head_object.clone());
                let sibling_head = match sibling_head {
                    Ok(head) => head,
                    Err(_) => {
                        // The read carried no usable head. Binding the new
                        // target base as the head would fabricate a
                        // head==base episode and misreport the source
                        // revision; use the last head this installation
                        // actually recorded instead. With no recorded head
                        // there is nothing truthful to bind, so no
                        // mergeability fact is invented.
                        let Some(recorded_head) =
                            latest_recorded_head(store, &sibling_work, &sibling_change)?.and_then(
                                |object| {
                                    CommitRevision::new(sibling_change.repository.clone(), object)
                                        .ok()
                                },
                            )
                        else {
                            report
                                .deferred
                                .push(format!("mergeability-head:{sibling_change}"));
                            report.merge_rechecks += 1;
                            continue;
                        };
                        let invalid: String = head_object.chars().take(80).collect();
                        let reason = format!(
                            "conflict head {invalid:?} is not a valid revision; bound to the last recorded head"
                        );
                        self.ingest_unknown_mergeability(
                            store,
                            config,
                            &sibling_work,
                            &sibling_change,
                            &recorded_head,
                            &base,
                            verdict.conflicting_paths.clone(),
                            &reason,
                            now,
                        )?;
                        report.merge_rechecks += 1;
                        continue;
                    }
                };
                let state = verdict.state;
                // The host controls this list: the durable verdict and
                // any request it mints keep only the bounded leading set.
                let paths = bound_conflict_paths(&verdict.conflicting_paths);
                let token = workloop_core::domain::sha256_hex(
                    "mergeability-observation-v1",
                    format!("{:?}:{paths:?}", state).as_bytes(),
                );
                self.poll_ingest(
                    store,
                    config,
                    Observation {
                        delivery: Some(DeliveryId {
                            scope: DeliveryScope::Host {
                                host: sibling_change.repository.host.clone(),
                            },
                            source: "github.mergeability".into(),
                            event_id: format!(
                                "mergeability:{}:{}@{}:{}#{token}",
                                sibling_work.0, sibling_change, sibling_head.object, base.object
                            ),
                        }),
                        subject_work_id: Some(sibling_work),
                        subject_execution_id: None,
                        fact: ObservationFact::Mergeability {
                            target: DiffTarget {
                                change: sibling_change,
                                head: sibling_head,
                                base: Some(base.clone()),
                                target_revision: Some(base.clone()),
                            },
                            state,
                            conflicting_paths: paths,
                            reason: verdict.reason,
                        },
                        observed_unix_seconds: now,
                    },
                    now,
                )?;
                report.merge_rechecks += 1;
                if state == MergeabilityState::Conflicting {
                    report.sibling_conflicts += 1;
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn ingest_unknown_mergeability(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        work_id: &WorkId,
        change: &ChangeRequestRef,
        head: &CommitRevision,
        base: &CommitRevision,
        paths: Vec<String>,
        reason: &str,
        now: i64,
    ) -> Result<(), StoreError> {
        // The same bound the Conflicting arm applies: the durable fact
        // keeps only the bounded leading set the host reported.
        let paths = bound_conflict_paths(&paths);
        let token = workloop_core::domain::sha256_hex(
            "mergeability-unknown-v1",
            format!("{reason}:{paths:?}").as_bytes(),
        );
        self.poll_ingest(
            store,
            config,
            Observation {
                delivery: Some(DeliveryId {
                    scope: DeliveryScope::Host {
                        host: change.repository.host.clone(),
                    },
                    source: "github.mergeability".into(),
                    event_id: format!(
                        "mergeability-unknown:{}:{}:{}:{}#{token}",
                        work_id.0, change, head.object, base.object
                    ),
                }),
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: None,
                fact: ObservationFact::Mergeability {
                    target: DiffTarget {
                        change: change.clone(),
                        head: head.clone(),
                        base: Some(base.clone()),
                        target_revision: Some(base.clone()),
                    },
                    state: MergeabilityState::Unknown,
                    conflicting_paths: paths,
                    reason: Some(reason.to_string()),
                },
                observed_unix_seconds: now,
            },
            now,
        )
    }

    /// Record the bounded prior→current head diff evidence (#936)
    /// for every delivered prior publication of this change whose
    /// head differs from the current head. A missing or unavailable
    /// compare read records nothing — the lifecycle never closes a
    /// finding without positive evidence.
    #[allow(clippy::too_many_arguments)]
    fn record_review_diff_evidence(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        change: &ChangeRequestRef,
        work_id: &WorkId,
        execution_id: &Option<ExecutionId>,
        current_head: &CommitRevision,
        now_unix_seconds: i64,
    ) -> Result<(), StoreError> {
        let prior_heads: Vec<CommitRevision> = store.transact(|tx| {
            let mut heads = Vec::new();
            for publication in
                tx.publications_for_change(&change.repository, change.change_request.as_str())?
            {
                if publication.state == workloop_core::publication::PublicationState::Delivered
                    && publication.findings_count > 0
                    && &publication.head != current_head
                    && !heads.contains(&publication.head)
                {
                    heads.push(publication.head.clone());
                }
            }
            Ok(heads)
        })?;
        for prior in prior_heads {
            let already = store.transact(|tx| {
                Ok(tx
                    .observations_for_change(change)?
                    .iter()
                    .any(|observation| {
                        matches!(
                            &observation.fact,
                            ObservationFact::ReviewDiff {
                                change: recorded,
                                from_head,
                                to_head,
                                ..
                            } if recorded == change
                                && from_head == &prior
                                && to_head == current_head
                        )
                    }))
            })?;
            if already {
                continue;
            }
            let Ok(files) = self.client.compare_files(
                &change.repository,
                prior.object.as_str(),
                current_head.object.as_str(),
            ) else {
                continue;
            };
            // Defensive bound even if a transport ignores its own
            // limits: no oversized diff evidence is persisted.
            if files.len() > 300
                || files.iter().map(|file| file.patch.len()).sum::<usize>() > 512 * 1024
                || files.iter().any(|file| file.patch.len() > 128 * 1024)
            {
                continue;
            }
            let exec_label = execution_id
                .as_ref()
                .map(|id| id.0.clone())
                .unwrap_or_else(|| "none".into());
            let observation = Observation {
                delivery: Some(DeliveryId {
                    scope: DeliveryScope::Host {
                        host: change.repository.host.clone(),
                    },
                    source: "github.poll".into(),
                    event_id: format!(
                        "review-diff:{}:{exec_label}:{change}@{}..{}",
                        work_id.0, prior.object, current_head.object
                    ),
                }),
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: execution_id.clone(),
                fact: ObservationFact::ReviewDiff {
                    change: change.clone(),
                    from_head: prior,
                    to_head: current_head.clone(),
                    files,
                },
                observed_unix_seconds: now_unix_seconds,
            };
            self.ingest(store, config, observation, now_unix_seconds)?;
        }
        Ok(())
    }

    /// Read one change's review state — the review stream plus the
    /// findings surface — and ingest each review bound to the exact
    /// revision it examined. Every review fact for one head carries
    /// that head's full occurrence set (all findings examined there,
    /// plus one occurrence per change-requesting review), so sealing is
    /// order-independent: a later clean review never masks an earlier
    /// reviewer's findings. A findings read that fails records the
    /// review `unavailable` — the empty clean round is never claimed
    /// without the findings source answering. An empty stream is an
    /// answer too: one fact for the stream itself, bound to `poll_head`
    /// (or a fresh pull read when the caller has none), so a published
    /// change with zero submitted reviews still seals the
    /// complete-empty round the enabled review lane needs instead of
    /// showing the review source unavailable with no round at all.
    ///
    /// Taisan's own posted verdict-publication reviews are never
    /// ingested as review evidence (#903): a review authored by the
    /// Work's bound review actor whose exact body and bound commit
    /// match a recorded `review_publications` obligation is the
    /// artifact the obligation itself posted, not an independent review.
    /// Letting it through would seal a clean empty round from the
    /// artifact body (which carries no inline findings) and could
    /// supersede an inconclusive obligation or mask findings.
    #[allow(clippy::too_many_arguments)]
    fn ingest_review_state(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        change: &ChangeRequestRef,
        work_id: &WorkId,
        execution_id: &Option<ExecutionId>,
        now_unix_seconds: i64,
        poll_head: Option<&CommitRevision>,
        mut target_revision: Option<CommitRevision>,
        epoch: &str,
        dedup_by_content: bool,
    ) -> Result<(), StoreError> {
        // Record prior→current diff evidence on both the poll path and
        // the webhook-triggered review-state read: a webhook delivery
        // passes no poll head, so resolve the current PR head with a
        // fresh pull read before the review facts seal.
        let current_head = match poll_head {
            Some(head) => Some(head.clone()),
            None => match self
                .client
                .read_pull(&change.repository, &change.change_request)
            {
                Ok(pull) => CommitRevision::new(change.repository.clone(), pull.head_sha).ok(),
                Err(_) => None,
            },
        };
        if let Some(current_head) = &current_head {
            self.record_review_diff_evidence(
                store,
                config,
                change,
                work_id,
                execution_id,
                current_head,
                now_unix_seconds,
            )?;
        }
        let reviews = match self
            .client
            .reviews(&change.repository, &change.change_request)
        {
            Ok(reviews) => reviews,
            // Outage or unknown change: no facts invented — the next
            // successful read catches up.
            Err(error) => {
                return self.record_unavailable_review(
                    store,
                    config,
                    change,
                    work_id,
                    execution_id,
                    poll_head,
                    &unavailable_reason("reviews read failed", &error),
                    target_revision,
                    epoch,
                    dedup_by_content,
                    now_unix_seconds,
                );
            }
        };
        let findings = self
            .client
            .review_findings(&change.repository, &change.change_request);
        // Each recorded publication carries the actor its owning Work
        // bound for the review role at admission: that Work's binding
        // is frozen across credential rotation and review-actor
        // replacement, so the artifact is matched against the actor
        // that posted the publication, never the current Work's actor.
        let publications = store.transact(|tx| {
            let mut publications = Vec::new();
            for publication in
                tx.publications_for_change(&change.repository, change.change_request.as_str())?
            {
                let posted_actor = tx.work(&publication.work_id)?.and_then(|work| {
                    work.binding
                        .actor_for(ActorRole::Review)
                        .map(|actor| actor.actor.as_str().to_string())
                });
                publications.push((publication, posted_actor));
            }
            Ok(publications)
        })?;
        let matches_publication = |review: &RemoteReview, own_work_only: bool| {
            publications.iter().any(|(publication, posted_actor)| {
                posted_actor.as_deref() == Some(review.author.as_str())
                    && (!own_work_only || &publication.work_id == work_id)
                    && publication.head.object == review.commit_sha
                    && (publication.body == review.body
                        || (!publication.inline_comments.is_empty()
                            && workloop_core::publication::degraded_review_body(
                                &publication.body,
                                &publication.inline_comments,
                            ) == review.body))
            })
        };
        let is_verdict_publication_artifact =
            |review: &RemoteReview| matches_publication(review, false);
        let is_own_verdict_publication = |review: &RemoteReview| matches_publication(review, true);
        // Top-level inline comments attached to taisan's own
        // verdict-publication review are part of that artifact too
        // (#904): never ingest them as independent review findings on
        // the poll head. Replies on those threads are not part of the
        // posted artifact — they remain independent review evidence.
        let own_verdict_review_ids: HashSet<String> = reviews
            .iter()
            .filter(|review| is_verdict_publication_artifact(review))
            .map(|review| review.review_id.clone())
            .collect();
        let findings = findings.map(|findings| {
            findings
                .into_iter()
                .filter(|finding| {
                    finding.is_reply || !own_verdict_review_ids.contains(&finding.review_id)
                })
                .collect::<Vec<_>>()
        });
        // Replies on taisan's own verdict-publication review threads are
        // independent review evidence too. Their heads need a review fact
        // even when no non-artifact review exists on that head.
        let reply_heads = match &findings {
            Ok(findings) => {
                let mut heads: Vec<String> = findings
                    .iter()
                    .filter(|finding| {
                        finding.is_reply && own_verdict_review_ids.contains(&finding.review_id)
                    })
                    .map(|finding| finding.commit_sha.clone())
                    .collect();
                heads.sort();
                heads.dedup();
                heads
            }
            Err(_) => Vec::new(),
        };
        let reply_heads_without_independent_review: Vec<String> = reply_heads
            .into_iter()
            .filter(|head| {
                !reviews.iter().any(|review| {
                    !is_verdict_publication_artifact(review) && review.commit_sha == *head
                })
            })
            .collect();
        let has_independent_review = reviews
            .iter()
            .any(|review| !is_verdict_publication_artifact(review));
        if !has_independent_review {
            // The stream answered with no independent reviews (either
            // zero remote reviews, or only taisan's own posted
            // verdict-publication reviews): one fact for the stream
            // itself, bound to the head GitHub reports now — the
            // caller's fresh pull read when it has one, otherwise a
            // pull read of our own. With no head the empty state binds
            // to nothing and records nothing.
            let head = match poll_head {
                Some(head) => head.clone(),
                None => {
                    let pull = match self
                        .client
                        .read_pull(&change.repository, &change.change_request)
                    {
                        Ok(pull) => pull,
                        Err(error) => {
                            return self.record_unavailable_review(
                                store,
                                config,
                                change,
                                work_id,
                                execution_id,
                                None,
                                &unavailable_reason("change read failed", &error),
                                None,
                                epoch,
                                dedup_by_content,
                                now_unix_seconds,
                            );
                        }
                    };
                    target_revision = latest_recorded_target_revision(
                        store,
                        work_id,
                        &change.repository,
                        &pull.target_branch,
                    )?;
                    CommitRevision::new(change.repository.clone(), pull.head_sha)
                        .map_err(|detail| StoreError::Internal { detail })?
                }
            };
            // Replies left on an own verdict-publication review at a
            // prior head still need their own review fact on that head.
            for reply_head in reply_heads_without_independent_review
                .iter()
                .filter(|reply_head| **reply_head != head.object)
            {
                let reply_commit =
                    CommitRevision::new(change.repository.clone(), reply_head.clone())
                        .map_err(|detail| StoreError::Internal { detail })?;
                let occurrences = match &findings {
                    Ok(findings) => review_occurrences(&reviews, findings, reply_head),
                    Err(_) => Vec::new(),
                };
                self.record_stream_review_fact(
                    store,
                    config,
                    change,
                    work_id,
                    execution_id,
                    reply_commit,
                    target_revision.clone(),
                    Completeness::Complete,
                    occurrences,
                    epoch,
                    dedup_by_content,
                    now_unix_seconds,
                )?;
            }
            // A verdict-publication review this Work itself posted on
            // this head is the artifact itself, not an independent
            // empty stream: never record a complete-empty round for
            // that head (it would re-ingest the artifact as a clean
            // review and could supersede its own inconclusive/findings
            // verdict). A preserved reply on that own review is
            // independent evidence, so it keeps the round. When the own
            // reviews sit only on prior heads, this head still gets its
            // empty-stream fact. A verdict publication recorded for a
            // *different* Work on this head (a terminal Work's
            // obligation beside a re-adopted Work) is still excluded
            // from independent review evidence, but it never suppresses
            // this Work's complete-empty stream round.
            let current_head_has_reply =
                reply_heads_without_independent_review.contains(&head.object);
            if !current_head_has_reply
                && reviews.iter().any(|review| {
                    is_own_verdict_publication(review) && review.commit_sha == head.object
                })
            {
                return Ok(());
            }
            let (completeness, occurrences) = match &findings {
                Ok(findings) => (
                    Completeness::Complete,
                    review_occurrences(&reviews, findings, &head.object),
                ),
                Err(error) => (
                    // The stream arrived but the findings surface did
                    // not: recorded `unavailable` evidence that can
                    // satisfy nothing — never an empty clean round.
                    Completeness::Unavailable {
                        reason: unavailable_reason("review findings read failed", error),
                    },
                    vec![],
                ),
            };
            self.record_stream_review_fact(
                store,
                config,
                change,
                work_id,
                execution_id,
                head,
                target_revision.clone(),
                completeness,
                occurrences,
                epoch,
                dedup_by_content,
                now_unix_seconds,
            )?;
            return Ok(());
        }
        for review in &reviews {
            if is_verdict_publication_artifact(review) {
                continue;
            }
            let review_head =
                CommitRevision::new(change.repository.clone(), review.commit_sha.clone())
                    .map_err(|detail| StoreError::Internal { detail })?;
            let (completeness, occurrences) = match &findings {
                Ok(findings) => (
                    Completeness::Complete,
                    review_occurrences(&reviews, findings, &review_head.object),
                ),
                Err(error) => (
                    // The reviews arrived but the findings surface did
                    // not: source availability is part of the fact, so
                    // this review is recorded `unavailable` evidence
                    // that can satisfy nothing.
                    Completeness::Unavailable {
                        reason: unavailable_reason("review findings read failed", error),
                    },
                    vec![],
                ),
            };
            // The content-derived identity: a re-read that observes
            // changed findings records the change (a new identity),
            // while an identical re-read deduplicates — the same rule
            // the check facts use for a changed conclusion.
            let token = review_fact_token(&completeness, &occurrences);
            let exec_label = execution_id
                .as_ref()
                .map(|id| id.0.clone())
                .unwrap_or_else(|| "none".into());
            let review_target = recorded_review_target(
                store,
                work_id,
                change,
                &review_head,
                &review.author,
                &review.review_id,
            )?
            .or_else(|| target_revision.clone());
            let observation = Observation {
                delivery: Some(DeliveryId {
                    scope: DeliveryScope::Host {
                        host: change.repository.host.clone(),
                    },
                    source: "github.poll".into(),
                    event_id: format!(
                        "review:{}:{exec_label}:{change}@{}#{token}#{epoch}",
                        work_id.0.as_str(),
                        review.review_id
                    ),
                }),
                subject_work_id: Some(work_id.clone()),
                subject_execution_id: execution_id.clone(),
                fact: ObservationFact::Review {
                    target: DiffTarget {
                        change: change.clone(),
                        head: review_head.clone(),
                        base: None,
                        target_revision: review_target,
                    },
                    source: review.author.clone(),
                    source_revision: Some(review.review_id.clone()),
                    completeness,
                    occurrences,
                },
                observed_unix_seconds: now_unix_seconds,
            };
            if dedup_by_content {
                self.poll_ingest(store, config, observation, now_unix_seconds)?;
            } else {
                self.ingest(store, config, observation, now_unix_seconds)?;
            }
        }
        // Replies on an own verdict-publication review whose head has no
        // independent review fact still become review evidence on that
        // head.
        for reply_head in &reply_heads_without_independent_review {
            let reply_commit = CommitRevision::new(change.repository.clone(), reply_head.clone())
                .map_err(|detail| StoreError::Internal { detail })?;
            let occurrences = match &findings {
                Ok(findings) => review_occurrences(&reviews, findings, reply_head),
                Err(_) => Vec::new(),
            };
            self.record_stream_review_fact(
                store,
                config,
                change,
                work_id,
                execution_id,
                reply_commit,
                target_revision.clone(),
                Completeness::Complete,
                occurrences,
                epoch,
                dedup_by_content,
                now_unix_seconds,
            )?;
        }
        Ok(())
    }

    /// Record one stream-level review fact (`github.reviews`, no
    /// reviewer): the complete-empty round for a head with no
    /// independent review, or the reply-only evidence preserved from
    /// an own verdict-publication review thread (#904).
    #[allow(clippy::too_many_arguments)]
    fn record_stream_review_fact(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        change: &ChangeRequestRef,
        work_id: &WorkId,
        execution_id: &Option<ExecutionId>,
        head: CommitRevision,
        target_revision: Option<CommitRevision>,
        completeness: Completeness,
        occurrences: Vec<OccurrenceInput>,
        epoch: &str,
        dedup_by_content: bool,
        now_unix_seconds: i64,
    ) -> Result<(), StoreError> {
        // The head joins the identity: the empty stream observed at a
        // superseded head is different evidence from the empty stream
        // at the current one, and an identical re-read still
        // deduplicates.
        let token = review_fact_token(&completeness, &occurrences);
        let exec_label = execution_id
            .as_ref()
            .map(|id| id.0.clone())
            .unwrap_or_else(|| "none".into());
        let observation = Observation {
            delivery: Some(DeliveryId {
                scope: DeliveryScope::Host {
                    host: change.repository.host.clone(),
                },
                source: "github.poll".into(),
                event_id: format!(
                    "review-empty:{}:{exec_label}:{change}@{}#{token}#{epoch}",
                    work_id.0.as_str(),
                    head.object
                ),
            }),
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: execution_id.clone(),
            fact: ObservationFact::Review {
                target: DiffTarget {
                    change: change.clone(),
                    head,
                    base: None,
                    target_revision,
                },
                // No reviewer: the stream itself is the source of this
                // fact.
                source: "github.reviews".into(),
                source_revision: None,
                completeness,
                occurrences,
            },
            observed_unix_seconds: now_unix_seconds,
        };
        if dedup_by_content {
            self.poll_ingest(store, config, observation, now_unix_seconds)
        } else {
            self.ingest(store, config, observation, now_unix_seconds)?;
            Ok(())
        }
    }

    /// Resolve every `unknown` intent against GitHub, keyed by action
    /// ID — never a blind retry. A decisive read records a fresh
    /// result Observation (which reconciles the row); an undecidable
    /// one leaves the intent `unknown` and outstanding. Returns the
    /// action IDs that reached a terminal result.
    pub fn reconcile_outstanding(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        now_unix_seconds: i64,
    ) -> Result<Vec<String>, StoreError> {
        let unknown: Vec<HostActionIntent> = store
            .transact(|tx| tx.action_intents())?
            .into_iter()
            .filter(|i| matches!(i.status, HostActionStatus::Unknown { .. }))
            .filter(|i| {
                self.bound_host
                    .as_ref()
                    .is_none_or(|bound| *bound == i.host)
            })
            .collect();
        let mut resolved = Vec::new();
        for intent in unknown {
            // The same adapter-boundary credential gate `attempt`
            // runs: the intent's recorded role binding resolves and
            // authenticates under the actor authorized at intent
            // time — a rotated credential that authenticates as
            // another actor never rebinds or settles the outstanding
            // action; a `credential.*` failure leaves it unknown and
            // outstanding for repair.
            if self.bind_intent_credential(store, &intent)?.is_some() {
                continue;
            }
            let execution = store.transact(|tx| {
                Ok(tx
                    .executions_for_work(&intent.work_id)?
                    .into_iter()
                    .max_by_key(|execution| execution.ordinal)
                    .map(|execution| execution.id))
            })?;
            let obs = |fact: ObservationFact| Observation {
                delivery: None,
                subject_work_id: Some(intent.work_id.clone()),
                subject_execution_id: execution.clone(),
                fact,
                observed_unix_seconds: now_unix_seconds,
            };
            let result = |status: HostActionStatus, effects: Vec<NormalizedEffectFact>| {
                ObservationFact::HostActionResult {
                    action_id: intent.action_id.clone(),
                    // The reconciliation read does not authenticate an
                    // actor; `None` records exactly that.
                    authenticated_actor: None,
                    status,
                    effects,
                }
            };
            let record = |adapter: &mut Self,
                          status: HostActionStatus,
                          effects: Vec<NormalizedEffectFact>|
             -> Result<bool, StoreError> {
                adapter.ingest(
                    store,
                    config,
                    obs(result(status, effects)),
                    now_unix_seconds,
                )?;
                Ok(true)
            };
            let mut terminal = false;
            match &intent.action {
                HostAction::PushRef {
                    branch, produced, ..
                } => {
                    if let Ok(head) = self.client.read_branch(&intent.repository, branch) {
                        match head {
                            Some(head) if head == produced.object => {
                                record(
                                    self,
                                    HostActionStatus::Applied,
                                    vec![NormalizedEffectFact::RefPublished {
                                        repository: intent.repository.clone(),
                                        branch: branch.clone(),
                                        produced: produced.clone(),
                                        observed: produced.clone(),
                                        relation: RefRelation::Equal,
                                    }],
                                )?;
                                terminal = true;
                            }
                            Some(head) => match self.client.contains_revision(
                                &intent.repository,
                                &produced.object,
                                &head,
                            ) {
                                Ok(true) => {
                                    let observed =
                                        CommitRevision::new(intent.repository.clone(), head)
                                            .map_err(|detail| StoreError::Internal { detail })?;
                                    record(
                                        self,
                                        HostActionStatus::Applied,
                                        vec![NormalizedEffectFact::RefPublished {
                                            repository: intent.repository.clone(),
                                            branch: branch.clone(),
                                            produced: produced.clone(),
                                            observed,
                                            relation: RefRelation::Ancestor,
                                        }],
                                    )?;
                                    terminal = true;
                                }
                                Ok(false) => {
                                    // The reconciliation's fresh read
                                    // lands before the settle: a
                                    // receipt-driven re-issue guards on
                                    // the observed position, never the
                                    // record's older one (#455).
                                    self.ingest(
                                        store,
                                        config,
                                        obs(ObservationFact::BranchState {
                                            repository: intent.repository.clone(),
                                            branch: branch.clone(),
                                            state: BranchState::At {
                                                revision: CommitRevision::new(
                                                    intent.repository.clone(),
                                                    head.clone(),
                                                )
                                                .map_err(|detail| StoreError::Internal {
                                                    detail,
                                                })?,
                                            },
                                        }),
                                        now_unix_seconds,
                                    )?;
                                    record(
                                        self,
                                        HostActionStatus::Failed {
                                            reason: "reconciled: the branch does not contain the \
                                                     produced revision"
                                                .into(),
                                        },
                                        vec![],
                                    )?;
                                    terminal = true;
                                }
                                // The ancestry read itself failed: the
                                // outcome stays undecidable — `unknown`
                                // and outstanding, never a guess.
                                Err(_) => {}
                            },
                            None => {
                                self.ingest(
                                    store,
                                    config,
                                    obs(ObservationFact::BranchState {
                                        repository: intent.repository.clone(),
                                        branch: branch.clone(),
                                        state: BranchState::Absent,
                                    }),
                                    now_unix_seconds,
                                )?;
                                record(
                                    self,
                                    HostActionStatus::Failed {
                                        reason: "reconciled: the branch is absent".into(),
                                    },
                                    vec![],
                                )?;
                                terminal = true;
                            }
                        }
                    }
                }
                HostAction::OpenChangeRequest { .. } => {
                    // The same read the bounded reconcile pass runs
                    // (#514): an unfiltered payload match adopts a
                    // landed create whose head followed the source
                    // branch past the recorded push, and a definite
                    // no-match settles `failed` — the receipt that arms
                    // the transport-bounded `retry` recovery intent —
                    // so the intent never stays `unknown` forever.
                    match self.observe_effect(store, &intent)? {
                        RemoteEffect::Present { fact, .. } => {
                            terminal = record(self, HostActionStatus::Applied, vec![*fact])?;
                        }
                        RemoteEffect::Absent { reason } => {
                            terminal = record(self, HostActionStatus::Failed { reason }, vec![])?;
                        }
                        // A refused read proves nothing about the prior
                        // write's outcome — the intent stays unknown.
                        // A local transport defect names itself in the
                        // durable unknown receipt instead of vanishing.
                        RemoteEffect::Refused { reason }
                            if reason.starts_with(TRANSPORT_UNSUPPORTED_PREFIX) =>
                        {
                            let reason = format!("read refused: {reason}");
                            let recorded = match &intent.status {
                                HostActionStatus::Unknown { reason } => Some(reason.as_str()),
                                _ => None,
                            };
                            if recorded != Some(reason.as_str())
                                && !recorded
                                    .is_some_and(|r| Self::protected_unknown_reason(&intent, r))
                            {
                                self.ingest(
                                    store,
                                    config,
                                    obs(ObservationFact::HostActionResult {
                                        action_id: intent.action_id.clone(),
                                        authenticated_actor: None,
                                        status: HostActionStatus::Unknown { reason },
                                        effects: vec![],
                                    }),
                                    now_unix_seconds,
                                )?;
                            }
                        }
                        RemoteEffect::Refused { .. } | RemoteEffect::Indeterminate { .. } => {}
                    }
                }
                HostAction::PostComment {
                    change,
                    marker,
                    body,
                    ..
                } => {
                    if let Ok(found) = self.client.find_comment(
                        &intent.repository,
                        &change.change_request,
                        marker,
                        None,
                    ) {
                        match found {
                            Some(comment)
                                if Self::logical_comment_body(&comment.body, marker)
                                    == body.as_str() =>
                            {
                                let body_digest = sha256_hex(
                                    "comment-v1",
                                    &canonical_json(&serde_json::json!({
                                        "body": Self::logical_comment_body(
                                            &comment.body,
                                            marker,
                                        ),
                                    })),
                                );
                                terminal = record(
                                    self,
                                    HostActionStatus::Applied,
                                    vec![NormalizedEffectFact::CommentPosted {
                                        change: change.clone(),
                                        comment_id: comment.comment_id,
                                        actor: intent.actor.clone(),
                                        marker: marker.clone(),
                                        body_digest,
                                        target: None,
                                    }],
                                )?;
                            }
                            None => {
                                // A full listing that finds no marker is
                                // a definite no-effect read.
                                terminal = record(
                                    self,
                                    HostActionStatus::Failed {
                                        reason: "reconciled: no comment with the marker".into(),
                                    },
                                    vec![],
                                )?;
                            }
                            // A comment carrying our marker but a
                            // different stored body cannot be told
                            // from a foreign post: like a payload
                            // mismatch on open, the intent stays
                            // `unknown` and outstanding rather than
                            // adopting somebody else's comment.
                            Some(_) => {}
                        }
                    }
                }
                HostAction::UpsertComment {
                    change,
                    marker,
                    body,
                    ..
                } => {
                    if let Ok(found) = self.client.find_comment(
                        &intent.repository,
                        &change.change_request,
                        marker,
                        Some(intent.actor.actor.as_str()),
                    ) {
                        match found {
                            Some(comment)
                                if Self::logical_comment_body(&comment.body, marker)
                                    == body.as_str() =>
                            {
                                let body_digest = sha256_hex(
                                    "comment-v1",
                                    &canonical_json(&serde_json::json!({
                                        "body": Self::logical_comment_body(
                                            &comment.body,
                                            marker,
                                        ),
                                    })),
                                );
                                terminal = record(
                                    self,
                                    HostActionStatus::Applied,
                                    vec![NormalizedEffectFact::CommentPosted {
                                        change: change.clone(),
                                        comment_id: comment.comment_id,
                                        actor: intent.actor.clone(),
                                        marker: marker.clone(),
                                        body_digest,
                                        target: None,
                                    }],
                                )?;
                            }
                            // The upserted marker names the one status
                            // comment (#334): a different stored body
                            // is an earlier artifact's text, not a
                            // foreign post — our recorded write is
                            // absent, so the intent settles `failed`
                            // and the obligation's re-issue patches it.
                            Some(_) => {
                                terminal = record(
                                    self,
                                    HostActionStatus::Failed {
                                        reason: "reconciled: the marker comment's stored body \
                                                 differs from the recorded payload"
                                            .into(),
                                    },
                                    vec![],
                                )?;
                            }
                            None => {
                                terminal = record(
                                    self,
                                    HostActionStatus::Failed {
                                        reason: "reconciled: no comment with the marker".into(),
                                    },
                                    vec![],
                                )?;
                            }
                        }
                    }
                }
                HostAction::UpdateChangeRequest {
                    change,
                    expected_head,
                    title,
                    body,
                } => {
                    if let Ok(pull) = self
                        .client
                        .read_pull(&intent.repository, &change.change_request)
                    {
                        let title_matches = title.as_ref().is_none_or(|t| &pull.title == t);
                        let body_matches = body.as_ref().is_none_or(|b| &pull.body == b);
                        // The remote head must still be the revision
                        // the intent bound — a moved head means the
                        // update ran against a different change than
                        // the receipt would attest, so the intent
                        // stays `unknown` and outstanding instead of
                        // settling `applied` on a fabricated match.
                        let head_matches = pull.head_sha == expected_head.object;
                        if title_matches && body_matches && head_matches {
                            let fields_digest = sha256_hex(
                                "change-meta-v1",
                                &canonical_json(&serde_json::json!({
                                    "title": pull.title,
                                    "body": pull.body,
                                })),
                            );
                            terminal = record(
                                self,
                                HostActionStatus::Applied,
                                vec![NormalizedEffectFact::MetadataUpdated {
                                    change: change.clone(),
                                    head: expected_head.clone(),
                                    fields_digest,
                                }],
                            )?;
                        }
                        // Fields that do not match the requested payload
                        // are undecidable (our write landing versus a
                        // racing overwrite): the intent stays `unknown`
                        // and outstanding.
                    }
                }
                // The review-lane operations reconcile through the
                // same read the pre-write check uses: presence settles
                // `applied` with the observed fact, a definitive
                // absence settles `failed`, and indeterminacy leaves
                // the intent outstanding.
                HostAction::PublishReviewFeedback { .. }
                | HostAction::ReplyToThread { .. }
                | HostAction::ResolveThread { .. }
                | HostAction::OutdateReviewFinding { .. }
                | HostAction::MarkReady { .. } => match self.observe_effect(store, &intent)? {
                    RemoteEffect::Present { actor, fact } => {
                        // The host-reported attribution authenticates
                        // the receipt: a foreign-attributed effect is
                        // recorded `unknown{<lane mismatch>}` by the
                        // durable ingest path, never `applied`, and
                        // stays outstanding — not a resolved intent.
                        // An unchanged mismatch is not re-ingested.
                        let attributed_to_intent =
                            actor.as_ref().is_none_or(|a| a == &intent.actor);
                        if !Self::already_recorded_mismatch(&intent, &actor, &fact) {
                            self.ingest(
                                store,
                                config,
                                obs(ObservationFact::HostActionResult {
                                    action_id: intent.action_id.clone(),
                                    authenticated_actor: actor,
                                    status: HostActionStatus::Applied,
                                    effects: vec![*fact],
                                }),
                                now_unix_seconds,
                            )?;
                        }
                        terminal = attributed_to_intent;
                    }
                    RemoteEffect::Absent { reason } => {
                        terminal = record(self, HostActionStatus::Failed { reason }, vec![])?;
                    }
                    RemoteEffect::Refused { reason }
                        if reason.starts_with(TRANSPORT_UNSUPPORTED_PREFIX) =>
                    {
                        let reason = format!("read refused: {reason}");
                        let recorded = match &intent.status {
                            HostActionStatus::Unknown { reason } => Some(reason.as_str()),
                            _ => None,
                        };
                        if recorded != Some(reason.as_str())
                            && !recorded.is_some_and(|r| Self::protected_unknown_reason(&intent, r))
                        {
                            self.ingest(
                                store,
                                config,
                                obs(ObservationFact::HostActionResult {
                                    action_id: intent.action_id.clone(),
                                    authenticated_actor: None,
                                    status: HostActionStatus::Unknown { reason },
                                    effects: vec![],
                                }),
                                now_unix_seconds,
                            )?;
                        }
                    }
                    // A refused read proves nothing about the prior
                    // write's outcome — the intent stays unknown.
                    RemoteEffect::Refused { .. } | RemoteEffect::Indeterminate { .. } => {}
                },
            }
            if terminal {
                resolved.push(intent.action_id.clone());
            }
        }
        Ok(resolved)
    }

    /// The observed head of `change` and its relation to `bound` —
    /// the shared read-back behind `thread_resolve`/`mark_ready`
    /// receipts and their reconciliation. `Indeterminate` covers every
    /// read that cannot establish `Equal`/`Ancestor`: an unreadable
    /// pull, a failed ancestry check, or an observed head that does
    /// not descend from the bound one.
    fn observed_head_relation(
        &mut self,
        intent: &HostActionIntent,
        change: &ChangeRequestRef,
        bound: &CommitRevision,
        not_on_ancestry: &str,
    ) -> Result<HeadRelation, StoreError> {
        let pull = match self
            .client
            .read_pull(&intent.repository, &change.change_request)
        {
            Ok(pull) => pull,
            Err(_) => {
                return Ok(HeadRelation::Indeterminate {
                    reason: "the change head is not readable".into(),
                });
            }
        };
        if pull.head_sha == bound.object {
            return Ok(HeadRelation::Equal(bound.clone()));
        }
        match self
            .client
            .contains_revision(&intent.repository, &bound.object, &pull.head_sha)
        {
            Ok(true) => Ok(HeadRelation::Ancestor(
                CommitRevision::new(intent.repository.clone(), pull.head_sha)
                    .map_err(|detail| StoreError::Internal { detail })?,
            )),
            Ok(false) => Ok(HeadRelation::Indeterminate {
                reason: not_on_ancestry.to_string(),
            }),
            Err(_) => Ok(HeadRelation::Indeterminate {
                reason: "ancestry read failed".into(),
            }),
        }
    }

    /// The read-only half of effect reconciliation and the pre-write
    /// check: compare `intent`'s recorded effect against the remote's
    /// current state and report presence, definitive absence, or
    /// indeterminacy. Performs no mutation; every `Present` carries
    /// the normalized fact a fresh read derives.
    ///
    /// Absence is status-aware: a `pending` intent may simply never
    /// have been attempted, so "not observed" is not evidence of
    /// failure — for `open_change_request` a pull whose head moved
    /// past the recorded source revision cannot be told apart from
    /// never-created, and for `update_change_request` fields that do
    /// not match cannot be told apart from a racing overwrite. Both
    /// stay `Indeterminate` for an `unknown` intent rather than
    /// authorizing a blind second write; a `pending` intent proceeds
    /// to the guarded write, whose own preconditions arbitrate.
    fn observe_effect(
        &mut self,
        store: &impl Store,
        intent: &HostActionIntent,
    ) -> Result<RemoteEffect, StoreError> {
        let pending = intent.status == HostActionStatus::Pending;
        match &intent.action {
            HostAction::PushRef {
                branch, produced, ..
            } => {
                let head = match self.client.read_branch(&intent.repository, branch) {
                    Ok(head) => head,
                    Err(ApiError::Refused { reason }) => {
                        return Ok(RemoteEffect::Refused { reason });
                    }
                    Err(ApiError::Unknown { .. }) => {
                        return Ok(RemoteEffect::Indeterminate {
                            reason: "branch read failed".into(),
                        });
                    }
                };
                let Some(head) = head else {
                    return Ok(RemoteEffect::Absent {
                        reason: "reconciled: the branch is absent".into(),
                    });
                };
                if head == produced.object {
                    return Ok(RemoteEffect::Present {
                        actor: None,
                        fact: Box::new(NormalizedEffectFact::RefPublished {
                            repository: intent.repository.clone(),
                            branch: branch.clone(),
                            produced: produced.clone(),
                            observed: produced.clone(),
                            relation: RefRelation::Equal,
                        }),
                    });
                }
                match self
                    .client
                    .contains_revision(&intent.repository, &produced.object, &head)
                {
                    Ok(true) => {
                        let observed = CommitRevision::new(intent.repository.clone(), head)
                            .map_err(|detail| StoreError::Internal { detail })?;
                        Ok(RemoteEffect::Present {
                            actor: None,
                            fact: Box::new(NormalizedEffectFact::RefPublished {
                                repository: intent.repository.clone(),
                                branch: branch.clone(),
                                produced: produced.clone(),
                                observed,
                                relation: RefRelation::Ancestor,
                            }),
                        })
                    }
                    Ok(false) => Ok(RemoteEffect::Absent {
                        reason: "reconciled: the branch does not contain the produced revision"
                            .into(),
                    }),
                    // The ancestry read failed: the outcome cannot be
                    // established — `unknown` and outstanding, never a
                    // guess.
                    Err(_) => Ok(RemoteEffect::Indeterminate {
                        reason: "ancestry read failed".into(),
                    }),
                }
            }
            HostAction::OpenChangeRequest {
                source_branch,
                target_branch,
                title,
                body,
            } => {
                // Identify the effect by what this Work recorded when
                // it issued the open — the source revision of its own
                // applied push plus the intent's own payload. Neither
                // the branch nor the revision alone identifies the
                // effect: a foreign change can sit at the recorded
                // revision, and a pull's head follows its source
                // branch, so our own open can move past it. With no
                // recorded push the intent stays indeterminate —
                // branch identity alone never adopts somebody else's
                // change.
                let Some(source_revision) = recorded_source_revision(store, intent, source_branch)?
                else {
                    return Ok(RemoteEffect::Indeterminate {
                        reason: "no recorded push identifies the source revision".into(),
                    });
                };
                // A `pending` intent binds the recorded revision — the
                // guarded create's own duplicate refusal arbitrates a
                // landed-then-moved-head residue. An `unknown` intent
                // lists the whole branch instead (#514): the create it
                // lost the response for may have landed and then
                // watched the pull's head follow the source branch, a
                // move the revision filter would never see — leaving
                // the intent outstanding forever with no re-drive
                // path. The payload still identifies the effect, and
                // only an `open` pull is a live change: a closed pull
                // with a matching payload is a stale record.
                let pulls = match self.client.list_pulls_on_branch(
                    &intent.repository,
                    source_branch,
                    if pending {
                        Some(source_revision.object.as_str())
                    } else {
                        None
                    },
                ) {
                    Ok(pulls) => pulls,
                    Err(ApiError::Refused { reason }) => {
                        return Ok(RemoteEffect::Refused { reason });
                    }
                    Err(ApiError::Unknown { .. }) => {
                        return Ok(RemoteEffect::Indeterminate {
                            reason: "change-request listing failed".into(),
                        });
                    }
                };
                match pulls.iter().find(|pull| {
                    pull.target_branch == *target_branch
                        && pull.title == *title
                        && pull.body == *body
                        && pull.state == PullState::Open
                }) {
                    Some(pull) => {
                        let change = ChangeRequestRef {
                            repository: intent.repository.clone(),
                            change_request: ChangeRequestId::trusted(pull.id.clone()),
                            display_number: Some(pull.display_number),
                        };
                        let head =
                            CommitRevision::new(intent.repository.clone(), pull.head_sha.clone())
                                .map_err(|detail| StoreError::Internal { detail })?;
                        Ok(RemoteEffect::Present {
                            actor: None,
                            fact: Box::new(NormalizedEffectFact::ChangeOpened {
                                change,
                                head,
                                source_branch: source_branch.clone(),
                                target_branch: target_branch.clone(),
                            }),
                        })
                    }
                    // A definite no-effect read. For `pending` the
                    // guarded create arbitrates — the host's own
                    // duplicate refusal covers the landed-then-moved-
                    // head residue. For `unknown` the `failed` settle
                    // is what arms the transport-bounded `retry`
                    // recovery intent, whose `maybe_publish` re-issue
                    // is the bounded re-drive #514 requires.
                    None => Ok(RemoteEffect::Absent {
                        reason: "reconciled: no matching change request".into(),
                    }),
                }
            }
            HostAction::UpdateChangeRequest {
                change,
                expected_head,
                title,
                body,
            } => {
                let pull = match self
                    .client
                    .read_pull(&intent.repository, &change.change_request)
                {
                    Ok(pull) => pull,
                    Err(ApiError::Refused { reason }) => {
                        return Ok(RemoteEffect::Refused { reason });
                    }
                    Err(ApiError::Unknown { .. }) => {
                        return Ok(RemoteEffect::Indeterminate {
                            reason: "change-request read failed".into(),
                        });
                    }
                };
                // The head guard is part of the effect's contract: a
                // moved head means the guarded write would abort, so
                // matching fields cannot confirm this intent's write —
                // a racing overwrite sets the same fields. A `pending`
                // intent proceeds to the guarded write, whose own
                // re-read records the honest `failed` verdict and the
                // fresh position; an `unknown` intent stays
                // outstanding rather than claim a success it cannot
                // prove.
                if pull.head_sha != expected_head.object {
                    return Ok(if pending {
                        RemoteEffect::Absent {
                            reason: "reconciled: the change head moved past the recorded guard"
                                .into(),
                        }
                    } else {
                        RemoteEffect::Indeterminate {
                            reason: "the change head moved; the guarded write's outcome cannot be confirmed"
                                .into(),
                        }
                    });
                }
                // The update's post-condition: every field the intent
                // carried is what the remote now stores. Omitted fields
                // are unconstrained — a PATCH never rewrites them.
                let applied = title.as_ref().is_none_or(|t| &pull.title == t)
                    && body.as_ref().is_none_or(|b| &pull.body == b);
                if !applied {
                    return Ok(if pending {
                        RemoteEffect::Absent {
                            reason: "reconciled: stored fields differ from the recorded payload"
                                .into(),
                        }
                    } else {
                        // Fields that do not match are undecidable (our
                        // write landing versus a racing overwrite): the
                        // intent stays `unknown` and outstanding.
                        RemoteEffect::Indeterminate {
                            reason: "stored fields differ from the recorded payload".into(),
                        }
                    });
                }
                let fields_digest = sha256_hex(
                    "change-meta-v1",
                    &canonical_json(&serde_json::json!({
                        "title": pull.title,
                        "body": pull.body,
                    })),
                );
                Ok(RemoteEffect::Present {
                    actor: None,
                    fact: Box::new(NormalizedEffectFact::MetadataUpdated {
                        change: change.clone(),
                        head: expected_head.clone(),
                        fields_digest,
                    }),
                })
            }
            HostAction::PostComment {
                change,
                marker,
                body,
                ..
            } => {
                match self.client.find_comment(
                    &intent.repository,
                    &change.change_request,
                    marker,
                    None,
                ) {
                    Err(ApiError::Refused { reason }) => Ok(RemoteEffect::Refused { reason }),
                    Err(ApiError::Unknown { .. }) => Ok(RemoteEffect::Indeterminate {
                        reason: "comment listing failed".into(),
                    }),
                    // The marker is the idempotence key; a stored body
                    // that differs from the recorded payload is the
                    // fixture's `Indeterminate` verdict — our write's
                    // landing cannot be told from a foreign comment
                    // carrying the marker.
                    Ok(Some(comment))
                        if Self::logical_comment_body(&comment.body, marker) != body.as_str() =>
                    {
                        Ok(RemoteEffect::Indeterminate {
                            reason: "the recorded marker carries a different stored body".into(),
                        })
                    }
                    Ok(Some(comment)) => {
                        let body_digest = sha256_hex(
                            "comment-v1",
                            &canonical_json(&serde_json::json!({
                                "body": Self::logical_comment_body(
                                    &comment.body,
                                    marker,
                                ),
                            })),
                        );
                        Ok(RemoteEffect::Present {
                            actor: None,
                            fact: Box::new(NormalizedEffectFact::CommentPosted {
                                change: change.clone(),
                                comment_id: comment.comment_id,
                                actor: intent.actor.clone(),
                                marker: marker.clone(),
                                body_digest,
                                target: None,
                            }),
                        })
                    }
                    // A full listing that finds no marker is a
                    // definite no-effect read — for `unknown` it
                    // settles `failed`; for `pending` the guarded
                    // write proceeds.
                    Ok(None) => Ok(RemoteEffect::Absent {
                        reason: "reconciled: no comment with the marker".into(),
                    }),
                }
            }
            HostAction::UpsertComment {
                change,
                marker,
                body,
                ..
            } => {
                match self.client.find_comment(
                    &intent.repository,
                    &change.change_request,
                    marker,
                    Some(intent.actor.actor.as_str()),
                ) {
                    Err(ApiError::Refused { reason }) => Ok(RemoteEffect::Refused { reason }),
                    Err(ApiError::Unknown { .. }) => Ok(RemoteEffect::Indeterminate {
                        reason: "comment listing failed".into(),
                    }),
                    Ok(Some(comment))
                        if Self::logical_comment_body(&comment.body, marker) == body.as_str() =>
                    {
                        let body_digest = sha256_hex(
                            "comment-v1",
                            &canonical_json(&serde_json::json!({
                                "body": Self::logical_comment_body(
                                    &comment.body,
                                    marker,
                                ),
                            })),
                        );
                        Ok(RemoteEffect::Present {
                            actor: None,
                            fact: Box::new(NormalizedEffectFact::CommentPosted {
                                change: change.clone(),
                                comment_id: comment.comment_id,
                                actor: intent.actor.clone(),
                                marker: marker.clone(),
                                body_digest,
                                target: None,
                            }),
                        })
                    }
                    // A stored body differing from the recorded
                    // payload is *not* foreign evidence under the
                    // upserted marker — the marker names the one
                    // status comment, which legitimately holds an
                    // earlier artifact's text until this intent's
                    // patch lands (#334). The recorded effect is
                    // absent: `pending` proceeds to the guarded write
                    // (which patches it), `unknown` settles `failed`
                    // for re-issue.
                    Ok(_) => Ok(RemoteEffect::Absent {
                        reason: "the recorded marker's stored body differs from the payload".into(),
                    }),
                }
            }
            HostAction::PublishReviewFeedback {
                change,
                head,
                body,
                inline_comments,
            } => {
                let degraded_body =
                    workloop_core::publication::degraded_review_body(body, inline_comments);
                match self
                    .client
                    .reviews(&intent.repository, &change.change_request)
                {
                    Err(ApiError::Refused { reason }) => Ok(RemoteEffect::Refused { reason }),
                    Err(ApiError::Unknown { .. }) => Ok(RemoteEffect::Indeterminate {
                        reason: "review listing failed".into(),
                    }),
                    // A review is bound to the revision it was posted
                    // against: a body-identical review on another head is
                    // not this intent's effect — only a record the remote
                    // binds to the intent's own head can settle it.
                    Ok(reviews) => {
                        let candidates: Vec<(&RemoteReview, bool)> = reviews
                            .iter()
                            .filter_map(|review| {
                                if review.commit_sha != head.object {
                                    return None;
                                }
                                if review.body == *body {
                                    Some((review, false))
                                } else if !inline_comments.is_empty()
                                    && review.body == degraded_body
                                {
                                    Some((review, true))
                                } else {
                                    None
                                }
                            })
                            .collect();
                        match candidates.as_slice() {
                            [] => Ok(RemoteEffect::Absent {
                                reason: "reconciled: no review carries the recorded body on the \
                                         bound head"
                                    .into(),
                            }),
                            [(review, degraded)] => {
                                // Bind the host-reported author: an effect
                                // the host attributes to somebody else (or
                                // cannot attribute) must never settle this
                                // intent — the receipt carries the observed
                                // actor so the durable ingest records the
                                // #321 `reviewer_actor_mismatch` class.
                                let Some(actor) = self.observed_actor(&review.author) else {
                                    return Ok(RemoteEffect::Indeterminate {
                                        reason: "the review's author is not attributable".into(),
                                    });
                                };
                                // Observe the inline comments the remote review
                                // actually carries — never assume the intent's
                                // payload landed. A lost or refused findings read
                                // stays indeterminate; a body-identical review
                                // with missing/mutated/extra comments never settles.
                                let findings = match self
                                    .client
                                    .review_findings(&intent.repository, &change.change_request)
                                {
                                    Ok(findings) => findings,
                                    Err(ApiError::Refused { reason }) => {
                                        return Ok(RemoteEffect::Indeterminate {
                                            reason: format!(
                                                "review findings read refused: {reason}"
                                            ),
                                        });
                                    }
                                    Err(ApiError::Unknown { reason, .. }) => {
                                        return Ok(RemoteEffect::Indeterminate {
                                            reason: format!(
                                                "review findings read failed: {reason}"
                                            ),
                                        });
                                    }
                                };
                                let observed = observed_review_comments(
                                    &findings,
                                    &review.review_id,
                                    &head.object,
                                );
                                let comments_match = if *degraded {
                                    observed.is_empty()
                                } else {
                                    workloop_core::publication::inline_comments_match(
                                        &observed,
                                        inline_comments,
                                    )
                                };
                                if !comments_match {
                                    return Ok(RemoteEffect::Indeterminate {
                                        reason: "the review's observed inline comments do not \
                                                 match the recorded payload"
                                            .into(),
                                    });
                                }
                                let body_digest = sha256_hex(
                                    "review-v1",
                                    &canonical_json(&serde_json::json!({
                                        "body": review.body,
                                    })),
                                );
                                let comments_digest = if observed.is_empty() {
                                    None
                                } else {
                                    Some(workloop_core::publication::review_comments_digest(
                                        &observed,
                                    ))
                                };
                                Ok(RemoteEffect::Present {
                                    actor: Some(actor),
                                    fact: Box::new(NormalizedEffectFact::ReviewPublished {
                                        change: change.clone(),
                                        review_id: review.review_id.clone(),
                                        head: head.clone(),
                                        body_digest,
                                        comments_digest,
                                        comments_degraded: *degraded,
                                    }),
                                })
                            }
                            _ => Ok(RemoteEffect::Indeterminate {
                                reason:
                                    "multiple reviews carry the recorded body on the bound head"
                                        .into(),
                            }),
                        }
                    }
                }
            }
            HostAction::ReplyToThread {
                change,
                thread_id,
                marker,
                body,
            } => match self.client.read_thread(&intent.repository, thread_id) {
                // A definite refusal of the thread read (invalid id,
                // NOT_FOUND, ...) is the same verdict the guarded
                // write's own thread check records: a failed receipt,
                // never an indeterminate read that skips the attempt.
                Err(ApiError::Refused { reason }) => Ok(RemoteEffect::Refused { reason }),
                Err(ApiError::Unknown { .. }) => Ok(RemoteEffect::Indeterminate {
                    reason: "thread read failed".into(),
                }),
                // A missing thread — or one belonging to another
                // change — is a definite absence: the recorded effect
                // cannot live there.
                Ok(None) => Ok(RemoteEffect::Absent {
                    reason: "reconciled: no such thread".into(),
                }),
                Ok(Some(thread)) if thread.change_id != change.change_request.as_str() => {
                    Ok(RemoteEffect::Absent {
                        reason: "reconciled: the thread does not belong to the change".into(),
                    })
                }
                Ok(Some(thread)) => {
                    let envelope = format!("<!-- {marker} -->");
                    let marked: Vec<_> = thread
                        .comments
                        .iter()
                        .filter(|comment| comment.body.contains(&envelope))
                        .collect();
                    match marked.as_slice() {
                        [] if !thread.comments_complete => {
                            if pending {
                                // `pending` means never attempted (the
                                // attempt mark is committed before any
                                // write), so a truncated listing cannot
                                // hide this intent's own reply; proceed
                                // to the guarded write.
                                Ok(RemoteEffect::Absent {
                                    reason: "reconciled: no reply in the fetched comment page \
                                             (pending; listing truncated)"
                                        .into(),
                                })
                            } else {
                                // An unknown intent's marker may lie
                                // beyond the first page — never treat a
                                // partial prefix as definitive absence.
                                Ok(RemoteEffect::Indeterminate {
                                    reason: "the thread comment listing is truncated".into(),
                                })
                            }
                        }
                        [] => Ok(RemoteEffect::Absent {
                            reason: "reconciled: no reply carries the recorded marker".into(),
                        }),
                        [reply]
                            if Self::logical_comment_body(&reply.body, marker) == body.as_str() =>
                        {
                            // Bind the host-reported author: a reply the
                            // host attributes to somebody else (or cannot
                            // attribute) must never settle this intent —
                            // the receipt carries the observed actor so
                            // the durable ingest records the #321
                            // `reviewer_actor_mismatch` class.
                            let Some(actor) = self.observed_actor(&reply.author) else {
                                return Ok(RemoteEffect::Indeterminate {
                                    reason: "the reply's author is not attributable".into(),
                                });
                            };
                            let body_digest = sha256_hex(
                                "reply-v1",
                                &canonical_json(&serde_json::json!({
                                    "body": Self::logical_comment_body(
                                        &reply.body,
                                        marker,
                                    ),
                                })),
                            );
                            Ok(RemoteEffect::Present {
                                actor: Some(actor),
                                fact: Box::new(NormalizedEffectFact::ReplyPosted {
                                    change: change.clone(),
                                    thread_id: thread_id.clone(),
                                    marker: marker.clone(),
                                    reply_id: reply.reply_id.clone(),
                                    body_digest,
                                }),
                            })
                        }
                        [_] => Ok(RemoteEffect::Indeterminate {
                            reason: "the recorded marker carries a different stored body".into(),
                        }),
                        _ => Ok(RemoteEffect::Indeterminate {
                            reason: "multiple replies carry the recorded marker".into(),
                        }),
                    }
                }
            },
            HostAction::ResolveThread {
                change,
                thread_id,
                head,
            } => match self.client.read_thread(&intent.repository, thread_id) {
                Err(ApiError::Refused { reason }) => Ok(RemoteEffect::Refused { reason }),
                Err(ApiError::Unknown { .. }) => Ok(RemoteEffect::Indeterminate {
                    reason: "thread read failed".into(),
                }),
                Ok(Some(thread))
                    if thread.change_id == change.change_request.as_str() && thread.resolved =>
                {
                    // Bind the host-reported resolver: a thread resolved
                    // by another actor (or with no attributable resolver)
                    // never settles this intent — the receipt carries the
                    // observed actor so the durable ingest records the
                    // #321 `reviewer_actor_mismatch` class.
                    let Some(actor) = thread
                        .resolved_by
                        .as_deref()
                        .and_then(|login| self.observed_actor(login))
                    else {
                        return Ok(RemoteEffect::Indeterminate {
                            reason: "the thread resolver is not attributable".into(),
                        });
                    };
                    match self.observed_head_relation(
                        intent,
                        change,
                        head,
                        "thread resolved but the bound head is not on the observed ancestry",
                    )? {
                        HeadRelation::Equal(observed) | HeadRelation::Ancestor(observed) => {
                            let relation = if observed.object == head.object {
                                RefRelation::Equal
                            } else {
                                RefRelation::Ancestor
                            };
                            Ok(RemoteEffect::Present {
                                actor: Some(actor),
                                fact: Box::new(NormalizedEffectFact::ThreadResolved {
                                    change: change.clone(),
                                    thread_id: thread_id.clone(),
                                    target: DiffTarget {
                                        change: change.clone(),
                                        head: head.clone(),
                                        base: None,
                                        target_revision: None,
                                    },
                                    observed,
                                    relation,
                                }),
                            })
                        }
                        HeadRelation::Indeterminate { reason } => {
                            Ok(RemoteEffect::Indeterminate { reason })
                        }
                    }
                }
                Ok(Some(thread)) if thread.change_id != change.change_request.as_str() => {
                    Ok(RemoteEffect::Absent {
                        reason: "reconciled: the thread does not belong to the change".into(),
                    })
                }
                Ok(None) => Ok(RemoteEffect::Absent {
                    reason: "reconciled: no such thread".into(),
                }),
                Ok(_) => Ok(RemoteEffect::Absent {
                    reason: "reconciled: the thread is not resolved".into(),
                }),
            },
            HostAction::OutdateReviewFinding {
                change,
                head: _,
                prior_head,
                finding_key,
                path,
                line,
                reply_marker,
                resolved_body,
                unresolved_body,
                ..
            } => {
                let thread = match self.locate_own_finding_thread(
                    intent,
                    change,
                    finding_key,
                    prior_head,
                    path.as_deref(),
                    *line,
                ) {
                    Ok(Some(thread)) => thread,
                    Ok(None) => {
                        return Ok(RemoteEffect::Refused {
                            reason: "no proven own-authored finding thread".into(),
                        });
                    }
                    Err(ApiError::Refused { reason }) => {
                        return Ok(RemoteEffect::Refused { reason });
                    }
                    Err(ApiError::Unknown { .. }) => {
                        return Ok(RemoteEffect::Indeterminate {
                            reason: "review thread listing failed".into(),
                        });
                    }
                };
                let reply = match self.own_tracking_reply(&thread, intent, reply_marker) {
                    Ok(reply) => reply,
                    Err(reason) => {
                        return Ok(RemoteEffect::Indeterminate {
                            reason: reason.into(),
                        });
                    }
                };
                if let Some(reply) = reply {
                    let Some(logical) = self.tracking_reply_body(
                        reply,
                        reply_marker,
                        resolved_body,
                        unresolved_body,
                    ) else {
                        return Ok(RemoteEffect::Indeterminate {
                            reason: "the verified-fixed reply carries a different stored body"
                                .into(),
                        });
                    };
                    if logical == resolved_body.as_str() && !thread.resolved {
                        return Ok(RemoteEffect::Indeterminate {
                            reason:
                                "the resolved reply claims a resolution the thread does not show"
                                    .into(),
                        });
                    }
                    let body_digest = sha256_hex(
                        "reply-v1",
                        &canonical_json(&serde_json::json!({ "body": logical })),
                    );
                    return Ok(RemoteEffect::Present {
                        actor: Some(intent.actor.clone()),
                        fact: Box::new(NormalizedEffectFact::ReplyPosted {
                            change: change.clone(),
                            thread_id: thread.thread_id.clone(),
                            marker: reply_marker.clone(),
                            reply_id: reply.reply_id.clone(),
                            body_digest,
                        }),
                    });
                }
                // Resolution alone is never the complete effect: the
                // required verified-fixed reply must land, so a
                // resolved thread with no reply stays absent (never
                // `applied` from `ThreadResolved` alone).
                Ok(RemoteEffect::Absent {
                    reason: "reconciled: no verified-fixed reply carries the tracking marker"
                        .into(),
                })
            }
            HostAction::MarkReady {
                change,
                expected_head,
            } => match self
                .client
                .read_pull(&intent.repository, &change.change_request)
            {
                Err(ApiError::Refused { reason }) => Ok(RemoteEffect::Refused { reason }),
                Err(ApiError::Unknown { .. }) => Ok(RemoteEffect::Indeterminate {
                    reason: "change-request read failed".into(),
                }),
                // Non-draft is the effect itself: a fresh read showing
                // it settles from the read — the contract's "already
                // ready" postcondition, no second write needed.
                Ok(pull) => match pull.draft {
                    Some(true) => Ok(RemoteEffect::Absent {
                        reason: "reconciled: the change is still a draft".into(),
                    }),
                    Some(false) => {
                        // Bind the host-reported ready attribution when
                        // the transport exposes one: a change marked ready
                        // by a foreign actor must not settle this intent
                        // `applied` with `authenticated_actor: None`.
                        let ready_actor = match self
                            .client
                            .pull_ready_actor(&intent.repository, &change.change_request)
                        {
                            Ok(ReadyAttribution::Actor(login)) => {
                                let Some(actor) = self.observed_actor(&login) else {
                                    return Ok(RemoteEffect::Indeterminate {
                                        reason: "the ready actor is not attributable".into(),
                                    });
                                };
                                Some(actor)
                            }
                            // No ready transition (pull created non-draft):
                            // the postcondition holds with no attributed
                            // actor, matching the existing already-ready
                            // reconcile contract.
                            Ok(ReadyAttribution::NoTransition) => None,
                            Ok(ReadyAttribution::Unattributable) => {
                                return Ok(RemoteEffect::Indeterminate {
                                    reason: "the ready actor is not attributable".into(),
                                });
                            }
                            Err(ApiError::Refused { reason }) => {
                                return Ok(RemoteEffect::Refused { reason });
                            }
                            Err(ApiError::Unknown { .. }) => {
                                return Ok(RemoteEffect::Indeterminate {
                                    reason: "ready attribution read failed".into(),
                                });
                            }
                        };
                        match self.observed_head_relation(
                            intent,
                            change,
                            expected_head,
                            "ready but the bound head is not on the observed ancestry",
                        )? {
                            HeadRelation::Equal(observed) | HeadRelation::Ancestor(observed) => {
                                let relation = if observed.object == expected_head.object {
                                    RefRelation::Equal
                                } else {
                                    RefRelation::Ancestor
                                };
                                Ok(RemoteEffect::Present {
                                    actor: ready_actor,
                                    fact: Box::new(NormalizedEffectFact::ReadyObserved {
                                        change: change.clone(),
                                        head: expected_head.clone(),
                                        observed,
                                        relation,
                                    }),
                                })
                            }
                            HeadRelation::Indeterminate { reason } => {
                                Ok(RemoteEffect::Indeterminate { reason })
                            }
                        }
                    }
                    None => Ok(RemoteEffect::Indeterminate {
                        reason: "the transport cannot report the draft state".into(),
                    }),
                },
            },
        }
    }

    fn attempt(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        intent: HostActionIntent,
        now: i64,
    ) -> Result<AttemptOutcome, StoreError> {
        // Not this instance's intent: leave it pending for the adapter
        // bound to the recorded host — an effect never migrates across
        // host instances. It is not a real attempt, so it never
        // reaches the host.
        if self
            .bound_host
            .as_ref()
            .is_some_and(|bound| *bound != intent.host)
        {
            return Ok(AttemptOutcome::Skipped("host_mismatch"));
        }
        let work_id = intent.work_id.clone();
        let execution = store.transact(|tx| {
            Ok(tx
                .executions_for_work(&work_id)?
                .into_iter()
                .max_by_key(|execution| execution.ordinal))
        })?;
        let Some(execution) = execution else {
            return Ok(AttemptOutcome::Skipped("missing_execution"));
        };
        // A `pending` intent whose owning Execution is `stopping` or
        // `uncertain` is stranded in the cancel→settle or repair-stop
        // window — the parent is non-live and can no longer stand
        // behind the write, so the pass records a skip and holds the
        // row `pending` rather than firing it (#453).
        if matches!(
            execution.state,
            ExecutionState::Stopping | ExecutionState::Uncertain
        ) {
            return Ok(AttemptOutcome::Skipped("execution_not_live"));
        }
        // A `pending` intent whose owning Execution is already terminal
        // is a dead letter: the drain's grant keys the Work's latest
        // Execution, so firing it would land a dead Execution's write
        // under whatever identity that row carries (#576). The gate
        // tombstones it inside a status-re-checked transaction instead
        // of skipping it — a stranded durable row stays dead forever,
        // the write is recorded, and a receipt that landed since the
        // snapshot read is never clobbered.
        if gate_intent_write(store, &work_id, &intent.action_id, false)? == IntentWriteGate::Resolve
        {
            return Ok(AttemptOutcome::Attempted);
        }
        if !execution.allowed_effects.host_write {
            return Ok(AttemptOutcome::Skipped("host_write_denied"));
        }
        let execution_id = Some(execution.id);
        let obs = |fact: ObservationFact| Observation {
            delivery: None,
            subject_work_id: Some(work_id.clone()),
            subject_execution_id: execution_id.clone(),
            fact,
            observed_unix_seconds: now,
        };
        // Support is validated distinctly from anything else: an
        // operation outside the declared set is an explicit
        // `unsupported` receipt, never a write and never a permission
        // verdict — and never waits on a credential slot it will not
        // use. The classification is a terminal settle, so the receipt
        // attests no actor.
        if !Self::supports(&intent.action) {
            self.ingest(
                store,
                config,
                obs(ObservationFact::HostActionResult {
                    action_id: intent.action_id.clone(),
                    authenticated_actor: None,
                    status: HostActionStatus::Unsupported {
                        reason: format!("unsupported operation: {}", intent.action.name()),
                    },
                    effects: vec![],
                }),
                now,
            )?;
            return Ok(AttemptOutcome::Attempted);
        }
        // The adapter-boundary credential gate — the declared
        // `credential_ref` for the intent's role resolves at use time
        // and authenticates as the intent's authorized actor before
        // any reconcile read or guarded write; a `credential.*`
        // failure blocks the intent pending repair rather than
        // writing under the ambient login.
        if let Some(error) = self.bind_intent_credential(store, &intent)? {
            return Ok(AttemptOutcome::CredentialBlocked(
                error.blocked_code(intent.role),
            ));
        }
        // The write receipt is authenticated by the transport's proven
        // identity — `gh api user` — never the intent's configured
        // actor: a credential acting as another account records that
        // account so the durable actor-mismatch and drift-rearm checks
        // see the truth. A transport that cannot prove an identity
        // records an unauthenticated receipt, never a fabricated one.
        // `Err` — the transport cannot answer who it acts as — is
        // distinct from `Ok(None)`, a transport without an identity
        // surface: only the outage fails the write closed below.
        let viewer = self.client.viewer();
        let authenticated_actor = viewer.as_ref().ok().and_then(|login| {
            login.as_ref().and_then(|login| {
                HostActorId::new(login).ok().map(|actor| HostActorRef {
                    host: self.client.configured_host_instance(),
                    actor,
                })
            })
        });
        let result_as = |authenticated_actor: Option<HostActorRef>,
                         action_id: String,
                         status: HostActionStatus,
                         effects: Vec<NormalizedEffectFact>| {
            ObservationFact::HostActionResult {
                action_id,
                authenticated_actor,
                status,
                effects,
            }
        };
        let result =
            |action_id: String, status: HostActionStatus, effects: Vec<NormalizedEffectFact>| {
                result_as(authenticated_actor.clone(), action_id, status, effects)
            };

        // Reconcile-before-write: an intent whose effect the remote
        // already shows settles from the read — the receipt a crash
        // dropped is recovered, and the write is never re-executed to
        // discover whether it happened. An indeterminate read keeps
        // the intent outstanding rather than authorizing a second
        // write; only a definitive absence proceeds to the guarded
        // write below. A read that exposes the effect's actor (the
        // review-lane author) authenticates the receipt with it: a
        // foreign-attributed effect is recorded as an actor mismatch
        // and never settles `applied`.
        match self.observe_effect(store, &intent)? {
            RemoteEffect::Present { actor, fact } => {
                self.ingest(
                    store,
                    config,
                    obs(ObservationFact::HostActionResult {
                        action_id: intent.action_id.clone(),
                        authenticated_actor: actor,
                        status: HostActionStatus::Applied,
                        effects: vec![*fact],
                    }),
                    now,
                )?;
                return Ok(AttemptOutcome::Attempted);
            }
            RemoteEffect::Refused { reason } => {
                if reason.starts_with(TRANSPORT_UNSUPPORTED_PREFIX) {
                    // The local CLI rejected its own flags before any
                    // request reached the host: a transport defect, not
                    // a host refusal. Keep the pending intent pending,
                    // hand the drain the distinct skip class and the
                    // full defect detail, and never issue a blind write.
                    return Ok(AttemptOutcome::TransportIncompatible(reason));
                }
                // A definite refusal of the precondition read is the
                // promised failed receipt, exactly like the lower
                // per-action `Err(ApiError::Refused)` branch — never an
                // indeterminate skip that hides it.
                self.ingest(
                    store,
                    config,
                    obs(result(
                        intent.action_id,
                        HostActionStatus::Failed { reason },
                        vec![],
                    )),
                    now,
                )?;
                return Ok(AttemptOutcome::Attempted);
            }
            RemoteEffect::Indeterminate { .. } => {
                // An unreadable pre-write read never fabricates an
                // `unknown` verdict on a `pending` intent — nothing was
                // attempted, and the next absent reconcile read would
                // otherwise settle the never-attempted write `failed`
                // and spend a transport retry on a read outage. The
                // intent stays pending for the next pass.
                return Ok(AttemptOutcome::Skipped("read_indeterminate"));
            }
            RemoteEffect::Absent { .. } => {}
        }

        // The credential gate before any write: the transport's proven
        // identity must be the actor the intent binds. A `gh` session
        // acting as another account never pushes, opens, or comments —
        // the write is refused and the receipt records the proven
        // actor, so the durable `actor_mismatch` verdict is evidence of
        // a prevented effect, never a landed one. An outage answering
        // `viewer` is fail-closed too — `unknown{actor_unverifiable}`
        // leaves the intent outstanding until the transport answers
        // again; a transport without an identity surface proceeds
        // unauthenticated exactly as before.
        let gate = match (&viewer, &authenticated_actor) {
            (Err(_), _) => Some("actor_unverifiable"),
            (Ok(_), Some(actor)) if *actor != intent.actor => {
                // A review-lane intent publishing under any identity
                // but the bound reviewer actor records the #321
                // `reviewer_actor_mismatch` class — the same class the
                // durable ingest stamps on a foreign-identity receipt.
                Some(
                    if matches!(intent.role, ActorRole::Review | ActorRole::Discussion) {
                        "reviewer_actor_mismatch"
                    } else {
                        "actor_mismatch"
                    },
                )
            }
            _ => None,
        };
        if let Some(reason) = gate {
            self.ingest(
                store,
                config,
                obs(result(
                    intent.action_id,
                    HostActionStatus::Unknown {
                        reason: reason.to_string(),
                    },
                    vec![],
                )),
                now,
            )?;
            return Ok(AttemptOutcome::Attempted);
        }

        match &intent.action {
            HostAction::PushRef {
                branch,
                produced,
                expected_prior,
            } => {
                // The attempt mark commits before the remote mutation:
                // a crash past this point leaves `unknown`, never a
                // `pending` intent a terminal decision could retire
                // while its write may have landed (#576).
                if gate_intent_write(store, &work_id, &intent.action_id, true)?
                    == IntentWriteGate::Resolve
                {
                    return Ok(AttemptOutcome::Attempted);
                }
                let expected = expected_prior.as_ref().map(|prior| prior.object.as_str());
                match self
                    .client
                    .write_ref(&intent.repository, branch, &produced.object, expected)
                {
                    Ok(_) => {
                        // Read-back: the receipt reports what a fresh
                        // read observes, never the attempted value.
                        let observed_object =
                            match self.client.read_branch(&intent.repository, branch) {
                                Ok(observed) => observed,
                                Err(_) => {
                                    // The write's response arrived but
                                    // the read-back did not: the
                                    // outcome cannot be established as
                                    // applied — `unknown`, reconciled
                                    // later by action ID.
                                    self.ingest(
                                        store,
                                        config,
                                        obs(result(
                                            intent.action_id,
                                            HostActionStatus::Unknown {
                                                reason: "read-back failed".into(),
                                            },
                                            vec![],
                                        )),
                                        now,
                                    )?;
                                    return Ok(AttemptOutcome::Attempted);
                                }
                            };
                        self.applied.push(format!(
                            "push_ref:{}:{}",
                            intent.repository, produced.object
                        ));
                        let (observed, relation) = match &observed_object {
                            Some(object) if object == &produced.object => {
                                (produced.clone(), RefRelation::Equal)
                            }
                            Some(object) => {
                                let relation = match self.client.contains_revision(
                                    &intent.repository,
                                    &produced.object,
                                    object,
                                ) {
                                    Ok(true) => RefRelation::Ancestor,
                                    Ok(false) => RefRelation::Diverged,
                                    // The ancestry read failed: the
                                    // outcome cannot be established —
                                    // `unknown`, reconciled by action ID.
                                    Err(_) => {
                                        self.ingest(
                                            store,
                                            config,
                                            obs(result(
                                                intent.action_id,
                                                HostActionStatus::Unknown {
                                                    reason: "ancestry read failed".into(),
                                                },
                                                vec![],
                                            )),
                                            now,
                                        )?;
                                        return Ok(AttemptOutcome::Attempted);
                                    }
                                };
                                (
                                    CommitRevision::new(intent.repository.clone(), object.clone())
                                        .map_err(|detail| StoreError::Internal { detail })?,
                                    relation,
                                )
                            }
                            // The ref vanished after our write: the
                            // outcome cannot be established as applied.
                            None => (produced.clone(), RefRelation::Diverged),
                        };
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Applied,
                                vec![NormalizedEffectFact::RefPublished {
                                    repository: intent.repository.clone(),
                                    branch: branch.clone(),
                                    produced: produced.clone(),
                                    observed,
                                    relation,
                                }],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Refused { reason }) => {
                        // The fresh position is recorded before every
                        // refusal receipt — a receipt-driven re-issue
                        // derives its guard from the observed remote,
                        // never the position the refused intent bound
                        // (#455).
                        match self.client.read_branch(&intent.repository, branch) {
                            Ok(actual) => {
                                let state = match &actual {
                                    Some(head) => BranchState::At {
                                        revision: CommitRevision::new(
                                            intent.repository.clone(),
                                            head.clone(),
                                        )
                                        .map_err(|detail| StoreError::Internal { detail })?,
                                    },
                                    None => BranchState::Absent,
                                };
                                self.ingest(
                                    store,
                                    config,
                                    obs(ObservationFact::BranchState {
                                        repository: intent.repository.clone(),
                                        branch: branch.clone(),
                                        state,
                                    }),
                                    now,
                                )?;
                                self.ingest(
                                    store,
                                    config,
                                    obs(result(
                                        intent.action_id,
                                        HostActionStatus::Failed { reason },
                                        vec![],
                                    )),
                                    now,
                                )?;
                            }
                            // A `stale_head` refusal with no fresh record
                            // must not mint the curable receipt — the free
                            // re-issue would bind the guard that just failed
                            // and buy the identical refusal forever. The
                            // read's own verdict is reported instead:
                            // `unknown` keeps the intent outstanding for
                            // reconcile (bounded re-reads, no charge); a
                            // definite read refusal stays `failed` under its
                            // deterministic reason (#717 review).
                            Err(read_error) if reason == "stale_head" => {
                                let status = match read_error {
                                    ApiError::Unknown {
                                        reason: read_reason,
                                        ..
                                    } => HostActionStatus::Unknown {
                                        reason: format!(
                                            "{read_reason} (stale_head: fresh position unobserved)"
                                        ),
                                    },
                                    ApiError::Refused {
                                        reason: read_reason,
                                    } => HostActionStatus::Failed {
                                        reason: format!(
                                            "{read_reason} (stale_head: fresh position unobserved)"
                                        ),
                                    },
                                };
                                self.ingest(
                                    store,
                                    config,
                                    obs(result(intent.action_id, status, vec![])),
                                    now,
                                )?;
                            }
                            Err(_) => {
                                self.ingest(
                                    store,
                                    config,
                                    obs(result(
                                        intent.action_id,
                                        HostActionStatus::Failed { reason },
                                        vec![],
                                    )),
                                    now,
                                )?;
                            }
                        }
                    }
                    Err(ApiError::Unknown { reason, .. }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                }
            }
            HostAction::OpenChangeRequest {
                source_branch,
                target_branch,
                title,
                body,
            } => {
                if gate_intent_write(store, &work_id, &intent.action_id, true)?
                    == IntentWriteGate::Resolve
                {
                    return Ok(AttemptOutcome::Attempted);
                }
                match self.client.open_pull(
                    &intent.repository,
                    source_branch,
                    target_branch,
                    title,
                    body,
                ) {
                    Ok(pull) => {
                        let change = ChangeRequestRef {
                            repository: intent.repository.clone(),
                            change_request: ChangeRequestId::trusted(pull.id.clone()),
                            display_number: Some(pull.display_number),
                        };
                        let head = CommitRevision::new(intent.repository.clone(), pull.head_sha)
                            .map_err(|detail| StoreError::Internal { detail })?;
                        self.applied.push(format!(
                            "open_change:{}:{}",
                            intent.repository, change.change_request
                        ));
                        // The host's stored state for the opened change —
                        // a fresh read of what the write created.
                        self.ingest(
                            store,
                            config,
                            obs(ObservationFact::ChangeHead {
                                change: change.clone(),
                                head: head.clone(),
                            }),
                            now,
                        )?;
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Applied,
                                vec![NormalizedEffectFact::ChangeOpened {
                                    change,
                                    head,
                                    source_branch: source_branch.clone(),
                                    target_branch: target_branch.clone(),
                                }],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Unknown { reason, .. }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                }
            }
            HostAction::UpdateChangeRequest {
                change,
                expected_head,
                title,
                body,
            } => {
                // The head re-read immediately before writing: the
                // guard point is the API call, not a cached value.
                let fresh = match self
                    .client
                    .read_pull(&intent.repository, &change.change_request)
                {
                    Ok(pull) => pull,
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Unknown { .. }) => {
                        // The guard read itself is indeterminate: no
                        // write ran, so the intent stays `pending` for
                        // the next pass — never a fabricated result.
                        return Ok(AttemptOutcome::Attempted);
                    }
                };
                if fresh.head_sha != expected_head.object {
                    // Head moved under the recorded intent: abort
                    // before writing, record the failure, and surface
                    // the fresh head. v0.1 never re-issues.
                    self.ingest(
                        store,
                        config,
                        obs(result(
                            intent.action_id,
                            HostActionStatus::Failed {
                                reason: "expected head moved".into(),
                            },
                            vec![],
                        )),
                        now,
                    )?;
                    let head =
                        CommitRevision::new(intent.repository.clone(), fresh.head_sha.clone())
                            .map_err(|detail| StoreError::Internal { detail })?;
                    self.ingest(
                        store,
                        config,
                        obs(ObservationFact::ChangeHead {
                            change: change.clone(),
                            head,
                        }),
                        now,
                    )?;
                    return Ok(AttemptOutcome::Attempted);
                }
                if gate_intent_write(store, &work_id, &intent.action_id, true)?
                    == IntentWriteGate::Resolve
                {
                    return Ok(AttemptOutcome::Attempted);
                }
                match self.client.update_pull(
                    &intent.repository,
                    &change.change_request,
                    title.as_deref(),
                    body.as_deref(),
                ) {
                    Ok(updated) => {
                        self.applied.push(format!(
                            "update_change:{}:{}",
                            intent.repository, change.change_request
                        ));
                        // The digest covers the fields the host stores
                        // after the write — the read-back, never the
                        // attempted payload.
                        let fields_digest = sha256_hex(
                            "change-meta-v1",
                            &canonical_json(&serde_json::json!({
                                "title": updated.title,
                                "body": updated.body,
                            })),
                        );
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Applied,
                                vec![NormalizedEffectFact::MetadataUpdated {
                                    change: change.clone(),
                                    head: expected_head.clone(),
                                    fields_digest,
                                }],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Unknown { reason, .. }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                }
            }
            HostAction::PostComment {
                change,
                expected_head,
                marker,
                body,
            } => {
                // Same immediate head re-read as the metadata write.
                let fresh = match self
                    .client
                    .read_pull(&intent.repository, &change.change_request)
                {
                    Ok(pull) => pull,
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Unknown { .. }) => return Ok(AttemptOutcome::Attempted),
                };
                if fresh.head_sha != expected_head.object {
                    // Abort before writing: failed receipt plus the
                    // fresh head, and no automatic re-issue.
                    self.ingest(
                        store,
                        config,
                        obs(result(
                            intent.action_id,
                            HostActionStatus::Failed {
                                reason: "expected head moved".into(),
                            },
                            vec![],
                        )),
                        now,
                    )?;
                    let head =
                        CommitRevision::new(intent.repository.clone(), fresh.head_sha.clone())
                            .map_err(|detail| StoreError::Internal { detail })?;
                    self.ingest(
                        store,
                        config,
                        obs(ObservationFact::ChangeHead {
                            change: change.clone(),
                            head,
                        }),
                        now,
                    )?;
                    return Ok(AttemptOutcome::Attempted);
                }
                if gate_intent_write(store, &work_id, &intent.action_id, true)?
                    == IntentWriteGate::Resolve
                {
                    return Ok(AttemptOutcome::Attempted);
                }
                match self.client.comment_on_pull(
                    &intent.repository,
                    &change.change_request,
                    marker,
                    body,
                ) {
                    Ok(comment) => {
                        self.applied.push(format!(
                            "post_comment:{}:{}",
                            intent.repository, change.change_request
                        ));
                        let body_digest = sha256_hex(
                            "comment-v1",
                            &canonical_json(&serde_json::json!({
                                "body": Self::logical_comment_body(
                                    &comment.body,
                                    marker,
                                ),
                            })),
                        );
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Applied,
                                vec![NormalizedEffectFact::CommentPosted {
                                    change: change.clone(),
                                    comment_id: comment.comment_id,
                                    actor: intent.actor.clone(),
                                    marker: marker.clone(),
                                    body_digest,
                                    target: None,
                                }],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Unknown { reason, .. }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                }
            }
            HostAction::UpsertComment {
                change,
                expected_head,
                marker,
                body,
            } => {
                // Same immediate head re-read as `post_comment`: the
                // upsert is bound to the exact head the obligation
                // recorded.
                let fresh = match self
                    .client
                    .read_pull(&intent.repository, &change.change_request)
                {
                    Ok(pull) => pull,
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Unknown { .. }) => return Ok(AttemptOutcome::Attempted),
                };
                if fresh.head_sha != expected_head.object {
                    // Abort before writing: failed receipt plus the
                    // fresh head, and no automatic re-issue.
                    self.ingest(
                        store,
                        config,
                        obs(result(
                            intent.action_id,
                            HostActionStatus::Failed {
                                reason: "expected head moved".into(),
                            },
                            vec![],
                        )),
                        now,
                    )?;
                    let head =
                        CommitRevision::new(intent.repository.clone(), fresh.head_sha.clone())
                            .map_err(|detail| StoreError::Internal { detail })?;
                    self.ingest(
                        store,
                        config,
                        obs(ObservationFact::ChangeHead {
                            change: change.clone(),
                            head,
                        }),
                        now,
                    )?;
                    return Ok(AttemptOutcome::Attempted);
                }
                if gate_intent_write(store, &work_id, &intent.action_id, true)?
                    == IntentWriteGate::Resolve
                {
                    return Ok(AttemptOutcome::Attempted);
                }
                // The upsert key: the marker comment names the one
                // status comment per change (#334) — absent → create;
                // already carrying the recorded body → applied no-op;
                // anything else → patch it in place.
                enum UpsertStep {
                    Create,
                    Patch { comment_id: String },
                    Current { comment_id: String },
                }
                let step = match self.client.find_comment(
                    &intent.repository,
                    &change.change_request,
                    marker,
                    Some(intent.actor.actor.as_str()),
                ) {
                    Ok(None) => UpsertStep::Create,
                    Ok(Some(comment))
                        if Self::logical_comment_body(&comment.body, marker) == body.as_str() =>
                    {
                        UpsertStep::Current {
                            comment_id: comment.comment_id,
                        }
                    }
                    Ok(Some(comment)) => UpsertStep::Patch {
                        comment_id: comment.comment_id,
                    },
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Unknown { reason, .. }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                };
                let written = match step {
                    UpsertStep::Create => Some(self.client.comment_on_pull(
                        &intent.repository,
                        &change.change_request,
                        marker,
                        body,
                    )),
                    UpsertStep::Patch { comment_id } => Some(self.client.update_comment(
                        &intent.repository,
                        &comment_id,
                        marker,
                        body,
                    )),
                    // Already current: no write — `applied` records
                    // host writes only; the read-back the receipt
                    // cites is the listing's own comment.
                    UpsertStep::Current { comment_id } => {
                        let body_digest = sha256_hex(
                            "comment-v1",
                            &canonical_json(&serde_json::json!({
                                "body": body,
                            })),
                        );
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Applied,
                                vec![NormalizedEffectFact::CommentPosted {
                                    change: change.clone(),
                                    comment_id,
                                    actor: intent.actor.clone(),
                                    marker: marker.clone(),
                                    body_digest,
                                    target: None,
                                }],
                            )),
                            now,
                        )?;
                        None
                    }
                };
                let Some(written) = written else {
                    return Ok(AttemptOutcome::Attempted);
                };
                match written {
                    Ok(comment) => {
                        self.applied.push(format!(
                            "upsert_comment:{}:{}",
                            intent.repository, change.change_request
                        ));
                        let body_digest = sha256_hex(
                            "comment-v1",
                            &canonical_json(&serde_json::json!({
                                "body": Self::logical_comment_body(
                                    &comment.body,
                                    marker,
                                ),
                            })),
                        );
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Applied,
                                vec![NormalizedEffectFact::CommentPosted {
                                    change: change.clone(),
                                    comment_id: comment.comment_id,
                                    actor: intent.actor.clone(),
                                    marker: marker.clone(),
                                    body_digest,
                                    target: None,
                                }],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Unknown { reason, .. }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                }
            }
            HostAction::PublishReviewFeedback {
                change,
                head,
                body,
                inline_comments,
            } => {
                // Same immediate head re-read as the comment write:
                // the review binds the revision it was posted against,
                // so a moved head aborts before the write lands on a
                // different revision than the receipt attests.
                let fresh = match self
                    .client
                    .read_pull(&intent.repository, &change.change_request)
                {
                    Ok(pull) => pull,
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Unknown { .. }) => return Ok(AttemptOutcome::Attempted),
                };
                if fresh.head_sha != head.object {
                    self.ingest(
                        store,
                        config,
                        obs(result(
                            intent.action_id,
                            HostActionStatus::Failed {
                                reason: "expected head moved".into(),
                            },
                            vec![],
                        )),
                        now,
                    )?;
                    let observed =
                        CommitRevision::new(intent.repository.clone(), fresh.head_sha.clone())
                            .map_err(|detail| StoreError::Internal { detail })?;
                    self.ingest(
                        store,
                        config,
                        obs(ObservationFact::ChangeHead {
                            change: change.clone(),
                            head: observed,
                        }),
                        now,
                    )?;
                    return Ok(AttemptOutcome::Attempted);
                }
                if gate_intent_write(store, &work_id, &intent.action_id, true)?
                    == IntentWriteGate::Resolve
                {
                    return Ok(AttemptOutcome::Attempted);
                }
                let degraded_body =
                    workloop_core::publication::degraded_review_body(body, inline_comments);
                let mut degraded = false;
                let published = match self.client.publish_review(
                    &intent.repository,
                    &change.change_request,
                    &head.object,
                    body,
                    inline_comments,
                ) {
                    Ok(review) => Ok(review),
                    // The host refused the inline anchors (for example a
                    // line outside the reviewed diff): the refused call had
                    // no effect, so degrade once to a body-only review whose
                    // body folds the intended inline entries. A lost response
                    // is never retried blindly — only a definite refusal.
                    Err(ApiError::Refused { reason }) if !inline_comments.is_empty() => {
                        // The refused first call consumed a round trip:
                        // re-read the head before the degraded retry so a
                        // move across that window still aborts rather than
                        // landing on a superseded revision.
                        let fresh = match self
                            .client
                            .read_pull(&intent.repository, &change.change_request)
                        {
                            Ok(pull) => pull,
                            Err(ApiError::Refused { reason }) => {
                                self.ingest(
                                    store,
                                    config,
                                    obs(result(
                                        intent.action_id.clone(),
                                        HostActionStatus::Failed { reason },
                                        vec![],
                                    )),
                                    now,
                                )?;
                                return Ok(AttemptOutcome::Attempted);
                            }
                            Err(ApiError::Unknown { .. }) => return Ok(AttemptOutcome::Attempted),
                        };
                        if fresh.head_sha != head.object {
                            self.ingest(
                                store,
                                config,
                                obs(result(
                                    intent.action_id.clone(),
                                    HostActionStatus::Failed {
                                        reason: "expected head moved".into(),
                                    },
                                    vec![],
                                )),
                                now,
                            )?;
                            let observed = CommitRevision::new(
                                intent.repository.clone(),
                                fresh.head_sha.clone(),
                            )
                            .map_err(|detail| StoreError::Internal { detail })?;
                            self.ingest(
                                store,
                                config,
                                obs(ObservationFact::ChangeHead {
                                    change: change.clone(),
                                    head: observed,
                                }),
                                now,
                            )?;
                            return Ok(AttemptOutcome::Attempted);
                        }
                        if gate_intent_write(store, &work_id, &intent.action_id, true)?
                            == IntentWriteGate::Resolve
                        {
                            return Ok(AttemptOutcome::Attempted);
                        }
                        degraded = true;
                        match self.client.publish_review(
                            &intent.repository,
                            &change.change_request,
                            &head.object,
                            &degraded_body,
                            &[],
                        ) {
                            Ok(review) => Ok(review),
                            Err(ApiError::Refused {
                                reason: retry_reason,
                            }) => Err(ApiError::Refused {
                                reason: format!(
                                    "{reason}; degraded body-only retry refused: {retry_reason}"
                                ),
                            }),
                            Err(error) => Err(error),
                        }
                    }
                    Err(error) => Err(error),
                };
                let expected_body = if degraded {
                    degraded_body.as_str()
                } else {
                    body.as_str()
                };
                match published {
                    Ok(review) if review.commit_sha != head.object => {
                        // The host bound the review to a different
                        // revision than the guarded head — the effect
                        // cannot be claimed as this intent's.
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown {
                                    reason: "the host bound the review to a different revision"
                                        .into(),
                                },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Ok(review) if review.body != expected_body => {
                        // A normalized, mutated or missing response
                        // body is not this intent's recorded payload —
                        // never settle `applied` from it.
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown {
                                    reason: "the review response body does not match the recorded payload"
                                        .into(),
                                },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Ok(review) => {
                        let Some(actor) = self.observed_actor(&review.author) else {
                            self.ingest(
                                store,
                                config,
                                obs(result(
                                    intent.action_id,
                                    HostActionStatus::Unknown {
                                        reason: "the review author is not attributable".into(),
                                    },
                                    vec![],
                                )),
                                now,
                            )?;
                            return Ok(AttemptOutcome::Attempted);
                        };
                        // Observe the inline comments the posted review
                        // actually carries — including an empty-payload
                        // intent, where any observed comment is an unbound
                        // partial effect. A review whose comments differ from
                        // the payload is never `applied`.
                        let observed = match self
                            .client
                            .review_findings(&intent.repository, &change.change_request)
                        {
                            Ok(findings) => {
                                observed_review_comments(&findings, &review.review_id, &head.object)
                            }
                            Err(ApiError::Refused { reason }) => {
                                self.ingest(
                                    store,
                                    config,
                                    obs(result(
                                        intent.action_id,
                                        HostActionStatus::Unknown {
                                            reason: format!(
                                                "review posted but inline comments read was refused: {reason}"
                                            ),
                                        },
                                        vec![],
                                    )),
                                    now,
                                )?;
                                return Ok(AttemptOutcome::Attempted);
                            }
                            Err(ApiError::Unknown { reason, .. }) => {
                                self.ingest(
                                    store,
                                    config,
                                    obs(result(
                                        intent.action_id,
                                        HostActionStatus::Unknown {
                                            reason: format!(
                                                "review posted but inline comments read failed: {reason}"
                                            ),
                                        },
                                        vec![],
                                    )),
                                    now,
                                )?;
                                return Ok(AttemptOutcome::Attempted);
                            }
                        };
                        let comments_match = if degraded {
                            observed.is_empty()
                        } else {
                            workloop_core::publication::inline_comments_match(
                                &observed,
                                inline_comments,
                            )
                        };
                        if !comments_match {
                            self.ingest(
                                store,
                                config,
                                obs(result(
                                    intent.action_id,
                                    HostActionStatus::Unknown {
                                        reason: "the posted review's observed inline comments do not match the recorded payload"
                                            .into(),
                                    },
                                    vec![],
                                )),
                                now,
                            )?;
                            return Ok(AttemptOutcome::Attempted);
                        }
                        self.applied.push(format!(
                            "publish_review_feedback:{}:{}",
                            intent.repository, change.change_request
                        ));
                        // The digest covers the stored body and the inline
                        // comments observed on the remote review.
                        let body_digest = sha256_hex(
                            "review-v1",
                            &canonical_json(&serde_json::json!({
                                "body": review.body,
                            })),
                        );
                        let comments_digest = if observed.is_empty() {
                            None
                        } else {
                            Some(workloop_core::publication::review_comments_digest(
                                &observed,
                            ))
                        };
                        self.ingest(
                            store,
                            config,
                            obs(result_as(
                                Some(actor),
                                intent.action_id,
                                HostActionStatus::Applied,
                                vec![NormalizedEffectFact::ReviewPublished {
                                    change: change.clone(),
                                    review_id: review.review_id,
                                    head: head.clone(),
                                    body_digest,
                                    comments_digest,
                                    comments_degraded: degraded,
                                }],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Unknown { reason, .. }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                }
            }
            HostAction::ReplyToThread {
                change,
                thread_id,
                marker,
                body,
            } => {
                // The thread must exist and belong to the recorded
                // change — replying on a foreign or absent thread is a
                // definite refusal, never a misplaced write. The
                // ownership read carries no comment page, so a long
                // thread's truncated listing never blocks the reply.
                match self.client.read_thread_owner(&intent.repository, thread_id) {
                    Ok(Some(owner)) if owner.change_id == change.change_request.as_str() => {}
                    Ok(_) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Failed {
                                    reason: "unknown thread".into(),
                                },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Unknown { .. }) => return Ok(AttemptOutcome::Attempted),
                }
                if gate_intent_write(store, &work_id, &intent.action_id, true)?
                    == IntentWriteGate::Resolve
                {
                    return Ok(AttemptOutcome::Attempted);
                }
                match self
                    .client
                    .reply_on_thread(&intent.repository, thread_id, marker, body)
                {
                    Ok(reply)
                        if !reply.body.ends_with(&format!("\n\n<!-- {marker} -->"))
                            || Self::logical_comment_body(&reply.body, marker) != body.as_str() =>
                    {
                        // A normalized, mutated or missing stored body
                        // (or a reply without the marker envelope) is
                        // not this intent's recorded payload.
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown {
                                    reason: "the reply response body does not match the recorded payload"
                                        .into(),
                                },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Ok(reply) => {
                        let Some(actor) = self.observed_actor(&reply.author) else {
                            self.ingest(
                                store,
                                config,
                                obs(result(
                                    intent.action_id,
                                    HostActionStatus::Unknown {
                                        reason: "the reply author is not attributable".into(),
                                    },
                                    vec![],
                                )),
                                now,
                            )?;
                            return Ok(AttemptOutcome::Attempted);
                        };
                        self.applied
                            .push(format!("thread_reply:{}:{}", intent.repository, thread_id));
                        // The receipt cites the remote-issued reply
                        // identity on the exact thread; the digest
                        // covers the logical body the marker envelope
                        // decorates.
                        let body_digest = sha256_hex(
                            "reply-v1",
                            &canonical_json(&serde_json::json!({
                                "body": Self::logical_comment_body(&reply.body, marker),
                            })),
                        );
                        self.ingest(
                            store,
                            config,
                            obs(result_as(
                                Some(actor),
                                intent.action_id,
                                HostActionStatus::Applied,
                                vec![NormalizedEffectFact::ReplyPosted {
                                    change: change.clone(),
                                    thread_id: thread_id.clone(),
                                    marker: marker.clone(),
                                    reply_id: reply.reply_id,
                                    body_digest,
                                }],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Unknown { reason, .. }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                }
            }
            HostAction::ResolveThread {
                change,
                thread_id,
                head,
            } => {
                // Same belongs check as `thread_reply` — resolving a
                // foreign or absent thread is a definite refusal. Uses
                // the comment-free ownership read so a long thread's
                // truncated comment page never blocks the resolve.
                match self.client.read_thread_owner(&intent.repository, thread_id) {
                    Ok(Some(owner)) if owner.change_id == change.change_request.as_str() => {}
                    Ok(_) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Failed {
                                    reason: "unknown thread".into(),
                                },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Unknown { .. }) => return Ok(AttemptOutcome::Attempted),
                }
                // The resolution is bound to the head the thread's
                // findings were examined at: a moved head aborts
                // before the write.
                let fresh = match self
                    .client
                    .read_pull(&intent.repository, &change.change_request)
                {
                    Ok(pull) => pull,
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Unknown { .. }) => return Ok(AttemptOutcome::Attempted),
                };
                if fresh.head_sha != head.object {
                    self.ingest(
                        store,
                        config,
                        obs(result(
                            intent.action_id,
                            HostActionStatus::Failed {
                                reason: "expected head moved".into(),
                            },
                            vec![],
                        )),
                        now,
                    )?;
                    let observed =
                        CommitRevision::new(intent.repository.clone(), fresh.head_sha.clone())
                            .map_err(|detail| StoreError::Internal { detail })?;
                    self.ingest(
                        store,
                        config,
                        obs(ObservationFact::ChangeHead {
                            change: change.clone(),
                            head: observed,
                        }),
                        now,
                    )?;
                    return Ok(AttemptOutcome::Attempted);
                }
                if gate_intent_write(store, &work_id, &intent.action_id, true)?
                    == IntentWriteGate::Resolve
                {
                    return Ok(AttemptOutcome::Attempted);
                }
                match self.client.resolve_thread(&intent.repository, thread_id) {
                    Ok(()) => {
                        // Read-back: the receipt reports the thread
                        // state and head a fresh read observes — a
                        // racing actor may move the change across the
                        // write/read gap. The resolver attribution
                        // comes from the host-reported `resolvedBy`,
                        // never the local viewer credential.
                        let thread = self
                            .client
                            .read_thread(&intent.repository, thread_id)
                            .ok()
                            .flatten();
                        let resolved = thread.as_ref().is_some_and(|thread| thread.resolved);
                        let resolved_by = thread
                            .as_ref()
                            .and_then(|thread| thread.resolved_by.as_deref())
                            .and_then(|login| self.observed_actor(login));
                        let had_resolver = resolved_by.is_some();
                        let observed_head = self
                            .client
                            .read_pull(&intent.repository, &change.change_request)
                            .ok()
                            .map(|pull| pull.head_sha);
                        match (resolved, resolved_by, observed_head) {
                            (true, Some(actor), Some(object)) => {
                                self.applied.push(format!(
                                    "resolve_thread:{}:{}",
                                    intent.repository, thread_id
                                ));
                                let observed =
                                    CommitRevision::new(intent.repository.clone(), object.clone())
                                        .map_err(|detail| StoreError::Internal { detail })?;
                                let relation = if object == head.object {
                                    RefRelation::Equal
                                } else {
                                    match self.client.contains_revision(
                                        &intent.repository,
                                        &head.object,
                                        &object,
                                    ) {
                                        Ok(true) => RefRelation::Ancestor,
                                        Ok(false) => RefRelation::Diverged,
                                        Err(_) => {
                                            self.ingest(
                                                store,
                                                config,
                                                obs(result(
                                                    intent.action_id,
                                                    HostActionStatus::Unknown {
                                                        reason: "ancestry read failed".into(),
                                                    },
                                                    vec![],
                                                )),
                                                now,
                                            )?;
                                            return Ok(AttemptOutcome::Attempted);
                                        }
                                    }
                                };
                                self.ingest(
                                    store,
                                    config,
                                    obs(result_as(
                                        Some(actor),
                                        intent.action_id,
                                        HostActionStatus::Applied,
                                        vec![NormalizedEffectFact::ThreadResolved {
                                            change: change.clone(),
                                            thread_id: thread_id.clone(),
                                            target: DiffTarget {
                                                change: change.clone(),
                                                head: head.clone(),
                                                base: None,
                                                target_revision: None,
                                            },
                                            observed,
                                            relation,
                                        }],
                                    )),
                                    now,
                                )?;
                            }
                            // The write may have been undone by a
                            // racing actor, or the resolver is not
                            // host-attributed: unknown, never a
                            // fabricated resolve.
                            _ => {
                                let reason = if resolved && !had_resolver {
                                    "the thread resolver is not attributable"
                                } else {
                                    "thread not resolved at read-back"
                                };
                                self.ingest(
                                    store,
                                    config,
                                    obs(result(
                                        intent.action_id,
                                        HostActionStatus::Unknown {
                                            reason: reason.into(),
                                        },
                                        vec![],
                                    )),
                                    now,
                                )?;
                            }
                        }
                    }
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Unknown { reason, .. }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                }
            }
            HostAction::OutdateReviewFinding {
                change,
                publication_id: _,
                head,
                prior_head,
                finding_key,
                path,
                line,
                evidence: _,
                reply_marker,
                resolved_body,
                unresolved_body,
            } => {
                // The immediate pre-write head guard: a moved head
                // aborts the lifecycle write before any reply or
                // resolution lands, exactly like the review post.
                let fresh = match self
                    .client
                    .read_pull(&intent.repository, &change.change_request)
                {
                    Ok(pull) => pull,
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Unknown { .. }) => return Ok(AttemptOutcome::Attempted),
                };
                if fresh.head_sha != head.object {
                    self.ingest(
                        store,
                        config,
                        obs(result(
                            intent.action_id.clone(),
                            HostActionStatus::Failed {
                                reason: "expected head moved".into(),
                            },
                            vec![],
                        )),
                        now,
                    )?;
                    let observed =
                        CommitRevision::new(intent.repository.clone(), fresh.head_sha.clone())
                            .map_err(|detail| StoreError::Internal { detail })?;
                    self.ingest(
                        store,
                        config,
                        obs(ObservationFact::ChangeHead {
                            change: change.clone(),
                            head: observed,
                        }),
                        now,
                    )?;
                    return Ok(AttemptOutcome::Attempted);
                }
                if gate_intent_write(store, &work_id, &intent.action_id, true)?
                    == IntentWriteGate::Resolve
                {
                    return Ok(AttemptOutcome::Attempted);
                }
                let thread = match self.locate_own_finding_thread(
                    &intent,
                    change,
                    finding_key,
                    prior_head,
                    path.as_deref(),
                    *line,
                ) {
                    Ok(Some(thread)) => thread,
                    Ok(None) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed {
                                    reason: "no proven own-authored finding thread".into(),
                                },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Unknown { .. }) => return Ok(AttemptOutcome::Attempted),
                };
                let thread_id = thread.thread_id.clone();
                let resolver_is_own = |this: &Self, resolved_by: Option<&str>| {
                    resolved_by
                        .and_then(|login| this.observed_actor(login))
                        .is_some_and(|actor| actor == intent.actor)
                };
                let mut resolved_by_own =
                    thread.resolved && resolver_is_own(self, thread.resolved_by.as_deref());
                if !thread.resolved {
                    match self.client.resolve_thread(&intent.repository, &thread_id) {
                        Ok(()) => {
                            // Read-back confirms the resolution before
                            // choosing the resolved reply text; an
                            // unconfirmed outcome always uses the
                            // unresolved body, never overstating.
                            match self.client.read_thread(&intent.repository, &thread_id) {
                                Ok(Some(updated))
                                    if updated.resolved
                                        && resolver_is_own(
                                            self,
                                            updated.resolved_by.as_deref(),
                                        ) =>
                                {
                                    resolved_by_own = true;
                                }
                                Ok(_) => {}
                                Err(ApiError::Unknown { .. }) => {
                                    return Ok(AttemptOutcome::Attempted);
                                }
                                Err(ApiError::Refused { .. }) => {}
                            }
                        }
                        // A definite resolution refusal degrades
                        // boundedly to the unresolved reply: the
                        // finding closure is still recorded, and the
                        // reply never claims a resolution that did not
                        // happen.
                        Err(ApiError::Refused { .. }) => {}
                        Err(ApiError::Unknown { .. }) => {
                            // A lost resolution response: read the
                            // thread back rather than blind-retrying
                            // the resolution mutation.
                            match self.client.read_thread(&intent.repository, &thread_id) {
                                Ok(Some(updated))
                                    if updated.resolved
                                        && resolver_is_own(
                                            self,
                                            updated.resolved_by.as_deref(),
                                        ) =>
                                {
                                    resolved_by_own = true;
                                }
                                Ok(Some(_)) | Ok(None) => {}
                                Err(ApiError::Unknown { .. }) => {
                                    return Ok(AttemptOutcome::Attempted);
                                }
                                Err(ApiError::Refused { .. }) => {}
                            }
                        }
                    }
                }
                let chosen_body = if resolved_by_own {
                    resolved_body
                } else {
                    unresolved_body
                };
                let resolved_effect =
                    (resolved_by_own && fresh.head_sha == head.object).then(|| {
                        NormalizedEffectFact::ThreadResolved {
                            change: change.clone(),
                            thread_id: thread_id.clone(),
                            target: DiffTarget {
                                change: change.clone(),
                                head: head.clone(),
                                base: None,
                                target_revision: None,
                            },
                            observed: head.clone(),
                            relation: RefRelation::Equal,
                        }
                    });
                match self.client.reply_on_thread(
                    &intent.repository,
                    &thread_id,
                    reply_marker,
                    chosen_body,
                ) {
                    Ok(reply)
                        if !reply
                            .body
                            .ends_with(&format!("\n\n<!-- {reply_marker} -->"))
                            || Self::logical_comment_body(&reply.body, reply_marker)
                                != chosen_body.as_str() =>
                    {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown {
                                    reason: "the verified-fixed reply body does not match the recorded payload"
                                        .into(),
                                },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Ok(reply) => {
                        let Some(actor) = self.observed_actor(&reply.author) else {
                            self.ingest(
                                store,
                                config,
                                obs(result(
                                    intent.action_id,
                                    HostActionStatus::Unknown {
                                        reason:
                                            "the verified-fixed reply author is not attributable"
                                                .into(),
                                    },
                                    vec![],
                                )),
                                now,
                            )?;
                            return Ok(AttemptOutcome::Attempted);
                        };
                        self.applied.push(format!(
                            "outdate_review_finding:{}:{}",
                            intent.repository, thread_id
                        ));
                        let body_digest = sha256_hex(
                            "reply-v1",
                            &canonical_json(&serde_json::json!({
                                "body": Self::logical_comment_body(&reply.body, reply_marker),
                            })),
                        );
                        let mut effects = vec![NormalizedEffectFact::ReplyPosted {
                            change: change.clone(),
                            thread_id: thread_id.clone(),
                            marker: reply_marker.clone(),
                            reply_id: reply.reply_id.clone(),
                            body_digest,
                        }];
                        if let Some(effect) = resolved_effect.clone() {
                            effects.push(effect);
                        }
                        self.ingest(
                            store,
                            config,
                            obs(result_as(
                                Some(actor),
                                intent.action_id,
                                HostActionStatus::Applied,
                                effects,
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Refused { reason }) => {
                        // A definite reply refusal after a confirmed
                        // resolution records the already-applied
                        // resolution effect on the failed receipt: the
                        // remote side effect happened and must stay
                        // auditable, never misstated as absent.
                        let effects = resolved_effect.into_iter().collect();
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed { reason },
                                effects,
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Unknown { reason, .. }) => {
                        let effects = resolved_effect.into_iter().collect();
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown { reason },
                                effects,
                            )),
                            now,
                        )?;
                    }
                }
            }
            HostAction::MarkReady {
                change,
                expected_head,
            } => {
                // The ready write is bound to the exact head the
                // intent recorded — a moved head aborts before the
                // write.
                let fresh = match self
                    .client
                    .read_pull(&intent.repository, &change.change_request)
                {
                    Ok(pull) => pull,
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id.clone(),
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                        return Ok(AttemptOutcome::Attempted);
                    }
                    Err(ApiError::Unknown { .. }) => return Ok(AttemptOutcome::Attempted),
                };
                if fresh.head_sha != expected_head.object {
                    self.ingest(
                        store,
                        config,
                        obs(result(
                            intent.action_id,
                            HostActionStatus::Failed {
                                reason: "expected head moved".into(),
                            },
                            vec![],
                        )),
                        now,
                    )?;
                    let observed =
                        CommitRevision::new(intent.repository.clone(), fresh.head_sha.clone())
                            .map_err(|detail| StoreError::Internal { detail })?;
                    self.ingest(
                        store,
                        config,
                        obs(ObservationFact::ChangeHead {
                            change: change.clone(),
                            head: observed,
                        }),
                        now,
                    )?;
                    return Ok(AttemptOutcome::Attempted);
                }
                if gate_intent_write(store, &work_id, &intent.action_id, true)?
                    == IntentWriteGate::Resolve
                {
                    return Ok(AttemptOutcome::Attempted);
                }
                match self
                    .client
                    .mark_pull_ready(&intent.repository, &change.change_request)
                {
                    Ok(()) => {
                        // Read-back: the ready state and head a fresh
                        // read observes — not the attempted values.
                        let observed = self
                            .client
                            .read_pull(&intent.repository, &change.change_request)
                            .ok();
                        match observed {
                            Some(pull) if pull.draft == Some(false) => {
                                // The ready attribution comes from the
                                // host-reported ready transition, never
                                // the local viewer credential.
                                let ready_actor = match self
                                    .client
                                    .pull_ready_actor(&intent.repository, &change.change_request)
                                {
                                    Ok(ReadyAttribution::Actor(login)) => {
                                        self.observed_actor(&login)
                                    }
                                    Ok(
                                        ReadyAttribution::NoTransition
                                        | ReadyAttribution::Unattributable,
                                    )
                                    | Err(_) => None,
                                };
                                let Some(actor) = ready_actor else {
                                    self.ingest(
                                        store,
                                        config,
                                        obs(result(
                                            intent.action_id,
                                            HostActionStatus::Unknown {
                                                reason: "the ready actor is not attributable"
                                                    .into(),
                                            },
                                            vec![],
                                        )),
                                        now,
                                    )?;
                                    return Ok(AttemptOutcome::Attempted);
                                };
                                self.applied.push(format!(
                                    "mark_ready:{}:{}",
                                    intent.repository, change.change_request
                                ));
                                let observed_revision = CommitRevision::new(
                                    intent.repository.clone(),
                                    pull.head_sha.clone(),
                                )
                                .map_err(|detail| StoreError::Internal { detail })?;
                                let relation = if pull.head_sha == expected_head.object {
                                    RefRelation::Equal
                                } else {
                                    match self.client.contains_revision(
                                        &intent.repository,
                                        &expected_head.object,
                                        &pull.head_sha,
                                    ) {
                                        Ok(true) => RefRelation::Ancestor,
                                        Ok(false) => RefRelation::Diverged,
                                        Err(_) => {
                                            self.ingest(
                                                store,
                                                config,
                                                obs(result(
                                                    intent.action_id,
                                                    HostActionStatus::Unknown {
                                                        reason: "ancestry read failed".into(),
                                                    },
                                                    vec![],
                                                )),
                                                now,
                                            )?;
                                            return Ok(AttemptOutcome::Attempted);
                                        }
                                    }
                                };
                                self.ingest(
                                    store,
                                    config,
                                    obs(result_as(
                                        Some(actor),
                                        intent.action_id,
                                        HostActionStatus::Applied,
                                        vec![NormalizedEffectFact::ReadyObserved {
                                            change: change.clone(),
                                            head: expected_head.clone(),
                                            observed: observed_revision,
                                            relation,
                                        }],
                                    )),
                                    now,
                                )?;
                            }
                            // The write may have been undone by a
                            // racing actor, or the transport cannot
                            // report the draft bit — unknown, never a
                            // fabricated ready verdict.
                            _ => {
                                self.ingest(
                                    store,
                                    config,
                                    obs(result(
                                        intent.action_id,
                                        HostActionStatus::Unknown {
                                            reason: "ready state not observed at read-back".into(),
                                        },
                                        vec![],
                                    )),
                                    now,
                                )?;
                            }
                        }
                    }
                    Err(ApiError::Refused { reason }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Failed { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                    Err(ApiError::Unknown { reason, .. }) => {
                        self.ingest(
                            store,
                            config,
                            obs(result(
                                intent.action_id,
                                HostActionStatus::Unknown { reason },
                                vec![],
                            )),
                            now,
                        )?;
                    }
                }
            }
        }
        Ok(AttemptOutcome::Attempted)
    }
}

/// The inline comments a remote review actually carries, ordered as the
/// host reports them (#904): observed through the findings surface so a
/// receipt's `comments_digest` binds the landed payload, never a
/// recomputation from the intent.
fn observed_review_comments(
    findings: &[RemoteReviewFinding],
    review_id: &str,
    head_object: &str,
) -> Vec<workloop_core::publication::InlineReviewComment> {
    findings
        .iter()
        .filter(|finding| {
            !finding.is_reply && finding.review_id == review_id && finding.commit_sha == head_object
        })
        .map(|finding| workloop_core::publication::InlineReviewComment {
            path: finding.path.clone().unwrap_or_default(),
            line: finding.line.unwrap_or(0),
            body: finding.body.clone(),
        })
        .collect()
}

/// The occurrence set one target's review facts carry: every review
/// finding examined at `commit`, plus one synthetic occurrence for
/// each change-requesting review examined there. Every review fact for
/// the same head carries the same set — sorted, so the sealed round
/// and the fact's delivery identity never depend on transport order,
/// and a later clean review never masks an earlier reviewer's findings.
fn review_occurrences(
    reviews: &[RemoteReview],
    findings: &[RemoteReviewFinding],
    commit: &str,
) -> Vec<OccurrenceInput> {
    let mut occurrences: Vec<OccurrenceInput> = findings
        .iter()
        .filter(|finding| finding.commit_sha == commit)
        .map(|finding| OccurrenceInput {
            source_key: finding.finding_id.clone(),
            content_digest: Some(sha256_hex(
                "review-finding-v1",
                &canonical_json(&serde_json::json!({ "body": finding.body })),
            )),
            severity: None,
            position: None,
            thread_id: None,
            summary: Some(finding.body.clone()),
            disposition: None,
        })
        .chain(
            reviews
                .iter()
                .filter(|review| review.changes_requested && review.commit_sha == commit)
                .map(|review| OccurrenceInput {
                    source_key: format!("changes-requested:{}", review.review_id),
                    content_digest: Some(sha256_hex(
                        "review-change-request-v1",
                        &canonical_json(&serde_json::json!({ "body": review.body })),
                    )),
                    severity: None,
                    position: None,
                    thread_id: None,
                    summary: Some(review.body.clone()),
                    disposition: None,
                }),
        )
        .collect();
    occurrences.sort_by(|a, b| {
        (a.source_key.as_str(), a.content_digest.as_deref())
            .cmp(&(b.source_key.as_str(), b.content_digest.as_deref()))
    });
    occurrences
}

/// The content identity of one review fact: completeness plus the
/// occurrence set, digested. Changed review state (a new finding, a
/// changed availability) records under a new delivery identity instead
/// of colliding with the recorded row, while an identical re-read
/// deduplicates — the same rule the check facts use for a changed
/// conclusion.
fn review_fact_token(completeness: &Completeness, occurrences: &[OccurrenceInput]) -> String {
    let completeness = match completeness {
        Completeness::Complete => "complete".to_string(),
        Completeness::Partial { reason } => format!("partial:{reason}"),
        Completeness::Unavailable { reason } => format!("unavailable:{reason}"),
    };
    let mut material: Vec<(String, String)> = occurrences
        .iter()
        .map(|o| {
            (
                o.source_key.clone(),
                o.content_digest.clone().unwrap_or_default(),
            )
        })
        .collect();
    material.sort();
    sha256_hex(
        "review-fact-v1",
        &canonical_json(&serde_json::json!({
            "completeness": completeness,
            "occurrences": material,
        })),
    )
}

/// What one read-only comparison of an intent's recorded effect
/// against the remote establishes — the tri-state every reconcile
/// verdict and every pre-write check reduces to. `Present` carries
/// the host-reported attribution when the remote exposes one (the
/// review-lane author), so a receipt built from the read authenticates
/// the observed actor and the durable ingest can record an actor
/// mismatch instead of adopting a foreign effect.
enum RemoteEffect {
    /// The remote shows the effect the intent recorded, with the
    /// normalized fact a receipt reports and the host-reported actor
    /// when the remote exposes an attribution for the effect.
    Present {
        actor: Option<HostActorRef>,
        fact: Box<NormalizedEffectFact>,
    },
    /// The remote definitively shows the effect did not land;
    /// `reason` is the `failed` receipt text an `unknown` intent
    /// settles with. A `pending` intent treats absence as
    /// "possibly never attempted" and proceeds to the guarded
    /// write instead.
    Absent { reason: String },
    /// The read itself was definitively refused by the host (a typed
    /// `ApiError::Refused`: invalid/unknown thread, NOT_FOUND, ...).
    /// That is a terminal `failed` verdict, not an outage: the lower
    /// per-action refusal branches would record exactly this receipt,
    /// so the pre-write check must not swallow it as indeterminate.
    Refused { reason: String },
    /// The read establishes neither presence nor absence — the
    /// intent stays outstanding rather than authorizing a blind
    /// second write.
    Indeterminate { reason: String },
}

/// The relation one observed change head carries to an intent's
/// bound head — the fact-side answer `ThreadResolved` and
/// `ReadyObserved` receipts report.
enum HeadRelation {
    /// The observed head is the bound head.
    Equal(CommitRevision),
    /// The observed head descends from the bound head.
    Ancestor(CommitRevision),
    /// The reads cannot establish a relation the receipt may report.
    Indeterminate { reason: String },
}

/// The source revision an `open_change_request` was issued against:
/// the revision of the latest applied `push_ref` on the same branch for
/// the same Work and repository. Returns `None` when no applied push is
/// recorded; the caller then leaves the intent `unknown` — without a
/// recorded source revision, no read can tell this Work's open apart
/// from a change request somebody else opened on the same branch.
fn recorded_source_revision(
    store: &impl Store,
    intent: &HostActionIntent,
    source_branch: &str,
) -> Result<Option<CommitRevision>, StoreError> {
    store.transact(|tx| {
        Ok(tx
            .action_intents()?
            .into_iter()
            .filter(|candidate| {
                candidate.work_id == intent.work_id
                    && candidate.repository == intent.repository
                    && candidate.status == HostActionStatus::Applied
                    && matches!(
                        &candidate.action,
                        HostAction::PushRef { branch, .. } if branch == source_branch
                    )
            })
            .max_by_key(|candidate| candidate.created_seq)
            .and_then(|candidate| match candidate.action {
                HostAction::PushRef { produced, .. } => Some(produced),
                _ => None,
            }))
    })
}

/// Render a transport failure without exposing credential material.
fn api_reason(error: &ApiError) -> &str {
    match error {
        ApiError::Refused { reason } | ApiError::Unknown { reason, .. } => reason,
    }
}

/// The recorded `unavailable` reason: the endpoint label plus the
/// failure the transport actually reported — a read deadline, a
/// refused status, or a transport loss — never a bare label that
/// drops the cause (#794). The text is bounded at construction with
/// the same normalization the ingest boundary applies: the fact the
/// adapter deduplicates against the stored row must carry the bytes
/// the store retains, or a steady failure mints a row per pass. The
/// detail is bounded before formatting so a maximally hostile capture
/// costs one bounded allocation, not a full copy of the transport
/// output — flattening is one-to-one on characters and the bound
/// keeps only leading characters, so the produced bytes are identical
/// to bounding the whole rendered string once.
fn unavailable_reason(label: &str, error: &ApiError) -> String {
    bound_reason_text(&format!(
        "{label}: {}",
        bound_reason_text(api_reason(error))
    ))
}

/// The Work (and its latest Execution) a change request belongs to in
/// this installation: recorded intents first — the change ids they
/// carry or the `ChangeOpened` receipts they produced — then an
/// already-attributed `change_head` Observation. An unattributable
/// change is never read into this installation's facts.
fn attribute_change(
    store: &impl Store,
    change: &ChangeRequestRef,
) -> Result<Option<(WorkId, Option<ExecutionId>)>, StoreError> {
    store.transact(|tx| {
        // An adoption binding is the coordinator-authorized attribution:
        // recorded before any intent or observation exists (#382). The
        // same change can carry several bindings — admission refuses
        // re-adoption only while a *live* Work owns the change, so a
        // terminal Work's binding survives beside a later adopter's.
        // The live owner wins; with no live owner the newest binding
        // is the freshest authority.
        let live: Vec<WorkId> = tx
            .nonterminal_executions()?
            .iter()
            .map(|execution| execution.work_id.clone())
            .collect();
        if let Some(work) = tx
            .works()?
            .into_iter()
            .filter(
                |work| matches!(&work.change_binding, Some(binding) if binding.change == *change),
            )
            .max_by_key(|work| (live.contains(&work.id), work.created_seq))
        {
            let execution = tx
                .executions_for_work(&work.id)?
                .into_iter()
                .max_by_key(|execution| execution.ordinal)
                .map(|execution| execution.id);
            return Ok(Some((work.id.clone(), execution)));
        }
        for intent in tx.action_intents()? {
            let carried = matches!(
                &intent.action,
                HostAction::UpdateChangeRequest { change: c, .. }
                    | HostAction::PostComment { change: c, .. }
                    | HostAction::UpsertComment { change: c, .. }
                    | HostAction::PublishReviewFeedback { change: c, .. }
                    | HostAction::ReplyToThread { change: c, .. }
                    | HostAction::ResolveThread { change: c, .. }
                    | HostAction::OutdateReviewFinding { change: c, .. }
                    | HostAction::MarkReady { change: c, .. }
                    if c == change
            );
            let receipt = intent.effects.iter().any(|effect| match effect {
                NormalizedEffectFact::ChangeOpened { change: c, .. }
                | NormalizedEffectFact::MetadataUpdated { change: c, .. }
                | NormalizedEffectFact::CommentPosted { change: c, .. }
                | NormalizedEffectFact::ReviewPublished { change: c, .. }
                | NormalizedEffectFact::ReplyPosted { change: c, .. }
                | NormalizedEffectFact::ThreadResolved { change: c, .. }
                | NormalizedEffectFact::ReadyObserved { change: c, .. } => c == change,
                NormalizedEffectFact::RefPublished { .. } => false,
            });
            if carried || receipt {
                let execution = tx
                    .executions_for_work(&intent.work_id)?
                    .into_iter()
                    .max_by_key(|execution| execution.ordinal)
                    .map(|execution| execution.id);
                return Ok(Some((intent.work_id.clone(), execution)));
            }
        }
        for observation in tx.observations_for_change(change)? {
            if let ObservationFact::ChangeHead { change: c, .. } = &observation.fact
                && c == change
                && let Some(work_id) = observation.subject_work_id
            {
                let execution = observation.subject_execution_id.or_else(|| {
                    tx.executions_for_work(&work_id)
                        .ok()?
                        .into_iter()
                        .max_by_key(|execution| execution.ordinal)
                        .map(|execution| execution.id)
                });
                return Ok(Some((work_id, execution)));
            }
        }
        Ok(None)
    })
}

/// The permission bit a capability's `authorization` reads: the
/// write-class capabilities need `push`, the read-class need `pull` —
/// the repository permission model's coarse split. The class is
/// derived from [`capability_permission_requirement`] so the two
/// vocabularies can never drift: a capability whose App-permission
/// requirement is `Write` or above is write-class.
pub(crate) fn capability_needs_write(capability: &HostCapability) -> bool {
    capability_permission_requirement(capability).1 >= AccessLevel::Write
}

/// The GitHub App permission domain and level an installation token
/// must hold to grant `capability` (#836). The collaborator
/// permission model collapses writes into `push`; the App model is
/// per-domain, so every capability names the domain its operations
/// need. `metadata` is never a requirement — the repository read that
/// establishes scope already proves it, and GitHub grants it to every
/// installation.
pub(crate) fn capability_permission_requirement(
    capability: &HostCapability,
) -> (&'static str, AccessLevel) {
    match capability {
        HostCapability::RepositoryRead => ("contents", AccessLevel::Read),
        HostCapability::RepositoryReadMetadata => ("metadata", AccessLevel::Read),
        HostCapability::PullRead => ("pull_requests", AccessLevel::Read),
        HostCapability::BranchRead => ("contents", AccessLevel::Read),
        HostCapability::PushRef => ("contents", AccessLevel::Write),
        HostCapability::ChangeRequestCreate => ("pull_requests", AccessLevel::Write),
        HostCapability::ChangeRequestUpdate => ("pull_requests", AccessLevel::Write),
        HostCapability::ChangeRequestRead => ("pull_requests", AccessLevel::Read),
        HostCapability::ChangeRequestList => ("pull_requests", AccessLevel::Read),
        HostCapability::ReviewRead => ("pull_requests", AccessLevel::Read),
        HostCapability::ReviewFindingsRead => ("pull_requests", AccessLevel::Read),
        // Pull-request conversation comments live on the issues API;
        // review threads and review verdicts live on pull_requests.
        HostCapability::CommentWrite => ("issues", AccessLevel::Write),
        HostCapability::CommentRead => ("issues", AccessLevel::Read),
        HostCapability::ThreadResolve => ("pull_requests", AccessLevel::Write),
        HostCapability::IssueRead => ("issues", AccessLevel::Read),
        HostCapability::IssueList => ("issues", AccessLevel::Read),
        HostCapability::ChecksRead => ("checks", AccessLevel::Read),
        HostCapability::ChecksWrite => ("checks", AccessLevel::Write),
        HostCapability::InlineComment => ("pull_requests", AccessLevel::Write),
        HostCapability::ReviewFeedback => ("pull_requests", AccessLevel::Write),
        HostCapability::Approve => ("pull_requests", AccessLevel::Write),
        HostCapability::RequestChanges => ("pull_requests", AccessLevel::Write),
        HostCapability::ThreadReply => ("pull_requests", AccessLevel::Write),
        HostCapability::MarkReady => ("pull_requests", AccessLevel::Write),
    }
}

/// Whether the permission read grants `capability`: `Some(bool)` is a
/// definitive answer, `None` is unproven — an installation credential
/// with no grant assertion, or a capability the evidence cannot map.
/// Callers report `None` as `unknown`, never as a guessed grant.
pub(crate) fn capability_grant(
    capability: &HostCapability,
    permissions: &RepositoryPermissions,
) -> Option<bool> {
    match &permissions.evidence {
        PermissionEvidence::Collaborator => Some(if capability_needs_write(capability) {
            permissions.push
        } else {
            permissions.pull
        }),
        PermissionEvidence::InstallationUnproven => None,
        PermissionEvidence::Installation(domains) => {
            let (domain, level) = capability_permission_requirement(capability);
            // `metadata` is implicit: GitHub grants it to every
            // installation and the repository read that produced this
            // evidence already proved it live.
            if domain == "metadata" {
                return Some(true);
            }
            // A domain the assertion does not name is a definitive
            // absence — the mint's map is the token's whole grant
            // set, so missing means denied, never unknown.
            Some(domains.get(domain).is_some_and(|held| *held >= level))
        }
    }
}

/// Every review-lane capability: the effects the review lane's
/// dedicated reviewer identities perform rather than the publication
/// role. Used by scoped capability refresh to keep these rows in
/// scope even when an accepted Work's frozen `required_capabilities`
/// set predates them.
const REVIEW_LANE_CAPABILITIES: [HostCapability; 3] = [
    HostCapability::ReviewFeedback,
    HostCapability::ThreadReply,
    HostCapability::ThreadResolve,
];

/// Capabilities a Work's frozen `required_capabilities` omits yet
/// Work-driven effects depend on: every review-lane capability plus
/// `CommentWrite`, which the publication-role signal comments and
/// review-role shadow-status comment require. A scoped capability refresh must re-probe and
/// refresh these rows rather than carry a stale Authorized row
/// verbatim under a downgraded credential.
const SCOPED_IMPLICIT_CAPABILITIES: [HostCapability; 4] = [
    HostCapability::CommentWrite,
    HostCapability::ReviewFeedback,
    HostCapability::ThreadReply,
    HostCapability::ThreadResolve,
];

/// Whether a capability's operation is performed under a dedicated
/// reviewer identity (review-lane effects: verdict feedback and
/// thread reply/resolve) rather than the publication role.
fn capability_is_review_lane(capability: &HostCapability) -> bool {
    REVIEW_LANE_CAPABILITIES.contains(capability)
}

/// Whether a review-lane capability's write is also executable under
/// the `discussion` role binding (thread reply/resolve), so its
/// authorization must hold on the discussion credential too — never
/// borrowed from the `review` credential that actually performed it.
fn capability_is_discussion_thread_write(capability: &HostCapability) -> bool {
    matches!(
        capability,
        HostCapability::ThreadReply | HostCapability::ThreadResolve
    )
}

/// One entry's authorization state: `unknown` when the permission
/// read could not confirm the grant — unconfirmed is never granted.
/// When a capability is executable under more than one bound role
/// (thread writes under `review` and `discussion`), every role's
/// probe must grant it: a definite denial on any role is `denied`,
/// an unproven or unconfirmable role leaves it `unknown`, and only
/// all-granted is `authorized`.
fn capability_authorization(
    capability: HostCapability,
    probes: &[Option<&RepositoryPermissions>],
) -> CapabilityState {
    if probes.is_empty() {
        return CapabilityState::Unknown;
    }
    let mut state = CapabilityState::Authorized;
    for permissions in probes {
        match permissions {
            None => {
                if state != CapabilityState::Denied {
                    state = CapabilityState::Unknown;
                }
            }
            Some(permissions) => match capability_grant(&capability, permissions) {
                Some(true) => {}
                Some(false) => state = CapabilityState::Denied,
                None => {
                    if state != CapabilityState::Denied {
                        state = CapabilityState::Unknown;
                    }
                }
            },
        }
    }
    state
}

/// The latest capability report recorded for `host`, on canonical
/// host-instance identity — the same recency rule Core's
/// `capability_state` applies.
fn latest_capability_entries(
    store: &impl Store,
    host: &HostInstanceId,
) -> Result<Option<Vec<CapabilityEntry>>, StoreError> {
    store.transact(|tx| {
        let mut latest: Option<(i64, usize, Vec<CapabilityEntry>)> = None;
        for (index, o) in tx
            .observations_of_kind("capability_report")?
            .iter()
            .enumerate()
        {
            if let ObservationFact::CapabilityReport {
                host: report_host,
                capabilities,
            } = &o.fact
                && canonical_host_instance(report_host.as_str())
                    == canonical_host_instance(host.as_str())
            {
                let key = (o.observed_unix_seconds, index, capabilities.clone());
                latest = Some(match latest {
                    Some(old)
                        if old.0 > o.observed_unix_seconds
                            || (old.0 == o.observed_unix_seconds && old.1 > index) =>
                    {
                        old
                    }
                    _ => key,
                });
            }
        }
        Ok(latest.map(|(_, _, entries)| entries))
    })
}

/// Order-insensitive report comparison: identical when every
/// capability carries the same support and authorization, whatever
/// order the producer listed them in.
fn same_capability_set(a: &[CapabilityEntry], b: &[CapabilityEntry]) -> bool {
    a.len() == b.len()
        && a.iter().all(|entry| {
            b.iter().any(|other| {
                other.capability == entry.capability
                    && other.support == entry.support
                    && other.authorization == entry.authorization
            })
        })
}

pub(crate) fn work_bound_to_config(
    store: &impl Store,
    config: &WorkloopConfig,
    bound_host: Option<&HostInstanceId>,
    work_id: &WorkId,
) -> Result<bool, StoreError> {
    store.transact(|tx| {
        Ok(tx.work(work_id)?.is_some_and(|work| {
            work.binding.adapter == config.host.adapter
                && work.binding.repository == config.host.repository
                && work.binding.contract_version == config.host.contract_version
                && bound_host.is_none_or(|bound| *bound == work.binding.repository.host)
        }))
    })
}

pub(crate) fn poll_fact_is_new(
    store: &impl Store,
    work_id: &WorkId,
    execution_id: &Option<ExecutionId>,
    fact: &ObservationFact,
) -> Result<bool, StoreError> {
    let observations = store.transact(|tx| {
        Ok(tx
            .observations_for_work(work_id)?
            .into_iter()
            .filter(|o| &o.subject_execution_id == execution_id)
            .collect::<Vec<_>>())
    })?;
    let bytes = serde_json::to_vec(fact).unwrap_or_default();
    let same = |o: &Observation| serde_json::to_vec(&o.fact).unwrap_or_default() == bytes;
    match fact {
        ObservationFact::ChangeHead { change, .. } => {
            let latest = observations.iter().rev().find(
                |o| matches!(&o.fact, ObservationFact::ChangeHead { change: c, .. } if c == change),
            );
            Ok(!latest.is_some_and(same))
        }
        ObservationFact::Check {
            change,
            head,
            check_id,
            producer,
            ..
        } => {
            let latest = observations.iter().rev().find(|o| {
                matches!(&o.fact,
                    ObservationFact::Check { change: c, head: h, check_id: i, producer: pr, .. }
                    if c == change && h == head && i == check_id && pr == producer)
            });
            Ok(!latest.is_some_and(same))
        }
        ObservationFact::BranchState {
            repository, branch, ..
        } => {
            let latest = observations.iter().rev().find(|o| {
                matches!(&o.fact,
                    ObservationFact::BranchState { repository: r, branch: b, .. }
                    if r == repository && b == branch)
            });
            Ok(!latest.is_some_and(same))
        }
        // Lifecycle dedupe is work-scoped, never execution-scoped: a
        // close re-reported after a reopen is new evidence, while a
        // steady closed pull emits once. The live-head reads the
        // reopen carries may ride another execution's refresh, so the
        // check scans every observation for the work (#578).
        ObservationFact::ChangeClosed { change } => {
            Ok(!change_currently_closed(store, work_id, change)?)
        }
        ObservationFact::HostRead { subject, .. } => {
            let latest = observations.iter().rev().find(
                |o| matches!(&o.fact, ObservationFact::HostRead { subject: s, .. } if s == subject),
            );
            Ok(!latest.is_some_and(same))
        }
        ObservationFact::Review {
            target,
            source,
            source_revision,
            completeness,
            ..
        } => {
            if !completeness.is_complete() {
                let latest_any = observations.iter().rev().find(
                    |o| matches!(&o.fact, ObservationFact::Review { target: t, .. } if t == target),
                );
                return Ok(!latest_any.is_some_and(same));
            }
            let idx_same = observations.iter().rposition(|o| {
                matches!(&o.fact,
                    ObservationFact::Review {
                        target: t, source: s, source_revision: sr, ..
                    } if t == target && s == source && sr == source_revision)
            });
            let Some(idx) = idx_same else { return Ok(true) };
            if !same(&observations[idx]) {
                return Ok(true);
            }
            Ok(observations[idx + 1..].iter().any(|o| {
                matches!(&o.fact,
                    ObservationFact::Review {
                        target: t,
                        completeness: Completeness::Unavailable { .. } | Completeness::Partial { .. },
                        ..
                    } if t == target)
            }))
        }
        _ => Ok(true),
    }
}

fn recorded_review_target(
    store: &impl Store,
    work_id: &WorkId,
    change: &ChangeRequestRef,
    head: &CommitRevision,
    source: &str,
    source_revision: &str,
) -> Result<Option<CommitRevision>, StoreError> {
    store.transact(|tx| {
        Ok(tx
            .observations_for_work(work_id)?
            .iter()
            .find_map(|o| match &o.fact {
                ObservationFact::Review {
                    target,
                    source: s,
                    source_revision: sr,
                    ..
                } if &target.change == change
                    && &target.head == head
                    && s == source
                    && sr.as_deref() == Some(source_revision) =>
                {
                    target.target_revision.clone()
                }
                _ => None,
            }))
    })
}

fn latest_recorded_target_revision(
    store: &impl Store,
    work_id: &WorkId,
    repository: &RepositoryRef,
    branch: &str,
) -> Result<Option<CommitRevision>, StoreError> {
    store.transact(|tx| {
        Ok(tx
            .observations_for_work(work_id)?
            .iter()
            .enumerate()
            .filter_map(|(index, o)| match &o.fact {
                ObservationFact::BranchState {
                    repository: r,
                    branch: b,
                    state,
                } if r == repository && b == branch => {
                    Some((o.observed_unix_seconds, index, state))
                }
                _ => None,
            })
            .max_by_key(|(t, i, _)| (*t, *i))
            .and_then(|(_, _, state)| match state {
                BranchState::At { revision } => Some(revision.clone()),
                BranchState::Absent => None,
            }))
    })
}

fn change_pair_key(
    work_id: &WorkId,
    change: &ChangeRequestRef,
) -> (String, RepositoryRef, ChangeRequestId) {
    (
        work_id.0.as_str().to_string(),
        change.repository.clone(),
        change.change_request.clone(),
    )
}

pub(crate) fn attributed_change_pairs(
    store: &impl Store,
    scope: Option<&WorkId>,
) -> Result<Vec<(WorkId, ChangeRequestRef)>, StoreError> {
    let mut pairs: std::collections::BTreeMap<
        (String, RepositoryRef, ChangeRequestId),
        (WorkId, ChangeRequestRef),
    > = std::collections::BTreeMap::new();
    let mut note = |work_id: &WorkId, change: &ChangeRequestRef| {
        pairs.insert(
            change_pair_key(work_id, change),
            (work_id.clone(), change.clone()),
        );
    };
    // An adoption binding is the coordinator-authorized attribution:
    // it exists before any intent or observation does (#382).
    for work in store.transact(|tx| tx.works())? {
        if let Some(binding) = &work.change_binding
            && scope.is_none_or(|scoped| scoped == &work.id)
        {
            note(&work.id, &binding.change);
        }
    }
    for intent in store.transact(|tx| tx.action_intents())? {
        if let Some(work_id) = scope
            && intent.work_id != *work_id
        {
            continue;
        }
        match &intent.action {
            HostAction::UpdateChangeRequest { change, .. }
            | HostAction::PostComment { change, .. }
            | HostAction::UpsertComment { change, .. }
            | HostAction::PublishReviewFeedback { change, .. }
            | HostAction::ReplyToThread { change, .. }
            | HostAction::ResolveThread { change, .. }
            | HostAction::OutdateReviewFinding { change, .. }
            | HostAction::MarkReady { change, .. } => note(&intent.work_id, change),
            _ => {}
        }
        for effect in &intent.effects {
            match effect {
                NormalizedEffectFact::ChangeOpened { change, .. }
                | NormalizedEffectFact::MetadataUpdated { change, .. }
                | NormalizedEffectFact::CommentPosted { change, .. }
                | NormalizedEffectFact::ReviewPublished { change, .. }
                | NormalizedEffectFact::ReplyPosted { change, .. }
                | NormalizedEffectFact::ThreadResolved { change, .. }
                | NormalizedEffectFact::ReadyObserved { change, .. } => {
                    note(&intent.work_id, change)
                }
                _ => {}
            }
        }
    }
    for observation in store.transact(|tx| tx.all_observations())? {
        if let ObservationFact::ChangeHead { change, .. } = &observation.fact
            && let Some(work_id) = &observation.subject_work_id
            && scope.is_none_or(|scoped| scoped == work_id)
        {
            note(work_id, change);
        }
    }
    Ok(pairs.into_values().collect())
}

/// The real adapter on the shared integration port — the same two
/// calls the fixture implements, so the contract tests exercise one
/// port against both.
impl<C: GitHubApi> crate::port::IntegrationPort for GitHubAdapter<C> {
    fn ingest(
        &self,
        store: &impl Store,
        config: &WorkloopConfig,
        observation: Observation,
        now_unix_seconds: i64,
    ) -> Result<IngestReceipt, StoreError> {
        GitHubAdapter::ingest(self, store, config, observation, now_unix_seconds)
    }

    fn apply_outbox(
        &mut self,
        store: &impl Store,
        config: &WorkloopConfig,
        now_unix_seconds: i64,
    ) -> Result<(), StoreError> {
        GitHubAdapter::apply_outbox(self, store, config, now_unix_seconds)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use workloop_core::identity::{HostInstanceId, RepositoryId};

    #[test]
    fn pair_keys_never_collapse_display_equal_tuples() {
        let work = WorkId("w-1".into());
        let a = change_pair_key(
            &work,
            &ChangeRequestRef {
                repository: RepositoryRef::new(
                    HostInstanceId::trusted("github.com"),
                    RepositoryId::trusted("owner/name"),
                ),
                change_request: ChangeRequestId::trusted("7"),
                display_number: None,
            },
        );
        let b = change_pair_key(
            &work,
            &ChangeRequestRef {
                repository: RepositoryRef::new(
                    HostInstanceId::trusted("github.com/owner"),
                    RepositoryId::trusted("name"),
                ),
                change_request: ChangeRequestId::trusted("7"),
                display_number: None,
            },
        );
        assert_eq!(
            format!("{}", a.1),
            format!("{}", b.1),
            "the crafted repos share a Display string"
        );
        assert_ne!(a, b, "the typed key keeps them distinct");
    }
}
