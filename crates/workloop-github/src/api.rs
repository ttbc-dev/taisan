//! The GitHub transport seam: the API surfaces the real adapter calls.
//! Nothing here decides receipts or Observations — that is the
//! adapter's job — so a live implementation (HTTPS against the REST
//! surfaces named in `docs/github-adapter-mapping.md`) and a test
//! implementation satisfy the same trait and run the same adapter
//! code. The in-memory double used by the contract tests lives in the
//! test tree, never in this library surface:
//!
//! ```compile_fail
//! use workloop_github::api::InMemoryGitHub;
//! ```
//!
//! Every operation reports one of two failure classes:
//! - [`ApiError::Refused`] — a definite no-effect refusal (guard
//!   mismatch, validation error). The intent records `failed`.
//! - [`ApiError::Unknown`] — the response was lost; the effect may or
//!   may not have landed. The adapter records `unknown`, which stays
//!   outstanding until reconciled by action ID, and never retries it
//!   blindly.

use std::time::Instant;
use workloop_core::identity::{
    ChangeRequestId, HostActorRef, HostInstanceId, IssueRef, RepositoryRef,
};
use workloop_core::mergeability::MergeabilityState;
use workloop_core::observation::{CheckConclusion, IssueState};
use workloop_core::publication::InlineReviewComment;

use crate::credential::{AccessLevel, CredentialError, ResolvedCredential};

/// The deadline anchor that cut a bounded transport call (#881).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeadlineCut {
    /// The shared read deadline installed on the transport ran out.
    /// Remaining reads share the spent window.
    SharedReadDeadline,
    /// The per-call timeout ceiling ran out while no shared read
    /// deadline was installed, or while the shared deadline still had
    /// budget. Only this call was cut; remaining reads may continue.
    PerCallTimeout,
}

/// Prefix every transport-level capability / CLI-usage refusal reason
/// carries. A `GhCliApi` call whose CLI rejected its flags never left
/// this process, so it is a definite no-effect [`ApiError::Refused`],
/// but the adapter distinguishes it from a host refusal: a transport
/// defect holds the intent pending/unknown for operator repair rather
/// than settling it `failed` or re-issuing a write.
pub const TRANSPORT_UNSUPPORTED_PREFIX: &str = "transport.unsupported:";

/// One transport-level failure of a GitHub API call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiError {
    /// The host definitely refused the operation before any effect
    /// landed — a definite no-effect failure, safe to record `failed`.
    Refused { reason: String },
    /// The response was lost after the request was issued: the effect
    /// may or may not have landed. Never a `failed` claim and never a
    /// silent replay. `deadline_cut` is `Some` only when the transport
    /// itself stopped the call on a deadline anchor rather than the
    /// host answering or the output capture hitting a cap.
    Unknown {
        reason: String,
        deadline_cut: Option<DeadlineCut>,
    },
}

impl ApiError {
    /// Whether the call was cut by a transport deadline — the shared
    /// read deadline or the per-call timeout ceiling — rather than
    /// answered by the host. Such a failure is not a host answer
    /// about the source — a read caller defers it to the next pass
    /// instead of recording the source unavailable (#881). Host
    /// errors whose detail text merely ends with a timeout-like
    /// phrase, and output-capture overflow, are never deadline cuts.
    pub fn is_deadline_cut(&self) -> bool {
        matches!(
            self,
            ApiError::Unknown {
                deadline_cut: Some(_),
                ..
            }
        )
    }

    /// Whether the cut spent the shared read deadline, so the caller's
    /// remaining reads share an exhausted window. A per-call timeout
    /// that merely hit the transport's own ceiling leaves the shared
    /// window open and does not exhaust it (#881).
    pub fn exhausts_read_deadline(&self) -> bool {
        matches!(
            self,
            ApiError::Unknown {
                deadline_cut: Some(DeadlineCut::SharedReadDeadline),
                ..
            }
        )
    }

    /// The reason when this refusal is a local transport capability /
    /// usage defect, never a host answer.
    pub fn transport_unsupported_reason(&self) -> Option<&str> {
        match self {
            ApiError::Refused { reason } => reason.strip_prefix(TRANSPORT_UNSUPPORTED_PREFIX),
            ApiError::Unknown { .. } => None,
        }
    }

    /// Build an `Unknown` failure with no deadline-cut classification.
    pub fn unknown(reason: impl Into<String>) -> Self {
        ApiError::Unknown {
            reason: reason.into(),
            deadline_cut: None,
        }
    }

    /// Build an `Unknown` failure cut by one of the transport's
    /// deadline anchors.
    pub fn deadline_cut(reason: impl Into<String>, cut: DeadlineCut) -> Self {
        ApiError::Unknown {
            reason: reason.into(),
            deadline_cut: Some(cut),
        }
    }
}

/// The credential's repository permission bits — the read behind a
/// capability report's `authorization` axis. A transport that cannot
/// answer reports the read as failed; the adapter records
/// `unknown`, never a guessed grant.
/// `Default` is no access: a transport that cannot answer must
/// never default to a grant.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RepositoryPermissions {
    /// Write-level access: ref updates, change-request writes,
    /// comments, and review/thread mutations.
    pub push: bool,
    /// Read-level access: repository, branch, change-request, review,
    /// check, and issue reads.
    pub pull: bool,
    /// Which permission vocabulary the bits came from (#836).
    /// `Collaborator` — the repository `permissions` object a
    /// user-class credential's read reports; the coarse `push`/`pull`
    /// split is authoritative.
    /// `Installation(domains)` — a minted App installation token's
    /// verified per-domain grants; `push`/`pull` carry the coarse
    /// projection (`pull` = the repository read succeeded,
    /// `push` = `contents:write|admin`), and the per-capability grant
    /// consults the domain map.
    /// `InstallationUnproven` — an installation credential without a
    /// minted grant assertion: the host offers no no-side-effect read
    /// of the token's own permissions, so every capability grant is
    /// `unknown` — never a guessed allow and never a guessed deny.
    pub evidence: PermissionEvidence,
}

/// Where a [`RepositoryPermissions`] answer's grant evidence comes
/// from — the collaborator permission bits a user-class credential's
/// repository read reports, or the verified domain map of an
/// App-installation credential.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub enum PermissionEvidence {
    /// The repository `permissions` object — `push`/`pull` are the
    /// whole answer.
    #[default]
    Collaborator,
    /// The installation token's effective permission domains,
    /// verified at read time.
    Installation(std::collections::BTreeMap<String, AccessLevel>),
    /// The credential is installation-class but carried no grant
    /// assertion — nothing about its grant set is provable.
    InstallationUnproven,
}

/// Whether the host lists the pull request as open. A closed pull is
/// history, never a live change: reconciliation only ever adopts an
/// `Open` pull as the present effect of `open_change_request` — a
/// matching payload on a closed pull is a stale record (#514).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PullState {
    Open,
    Closed,
}

/// A pull request as GitHub reports it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemotePull {
    /// The PR's stable node/database id — the change-request identity.
    /// The display number is metadata, never an equality key.
    pub id: String,
    /// The display number (`#N`) — presentation only.
    pub display_number: u64,
    /// The exact head revision the PR currently points at.
    pub head_sha: String,
    pub source_branch: String,
    pub target_branch: String,
    pub title: String,
    pub body: String,
    /// Whether the host lists the PR open.
    pub state: PullState,
    /// Whether GitHub reports the PR merged. Nothing in this adapter
    /// can set it: merge is a human/policy action outside the port.
    pub merged: bool,
    /// The host's draft bit — the state `mark_ready` flips. `None`
    /// means the transport cannot report it, an unknown answer, never
    /// a guessed draft or ready verdict.
    pub draft: Option<bool>,
    /// GitHub's `mergeable` tri-state. `None` means the host has not
    /// computed it yet (or the transport could not report it) — an
    /// unknown answer, never a clean or conflicted verdict.
    pub mergeable: Option<bool>,
    /// GitHub's `mergeable_state` string (`clean`, `dirty`,
    /// `unknown`, `blocked`, ...). Empty when the transport cannot
    /// report it.
    pub mergeable_state: String,
    /// The exact target revision the pull request currently targets
    /// (`base.sha`); empty when the host did not report it.
    pub base_sha: String,
    /// Paths the host reported as conflicting for this pair. A host
    /// that reports only a verdict leaves this empty; the bounded
    /// trigger still binds both revisions.
    pub conflicting_paths: Vec<String>,
}

impl RemotePull {
    /// The normalized mergeability verdict. `Conflicting` requires an
    /// explicit conflict report: the `mergeable` tri-state also goes
    /// false for non-conflict blocks (required reviews, checks, a
    /// stale head), so the state string — not the bare tri-state — is
    /// what names a conflict. `Mergeable` requires a positive host
    /// answer; an absent or unrecognized state is `Unknown`, never a
    /// conflict and never a clean pass.
    pub fn mergeability_state(&self) -> MergeabilityState {
        if matches!(self.mergeable_state.as_str(), "dirty" | "conflicting") {
            return MergeabilityState::Conflicting;
        }
        if self.mergeable != Some(false)
            && (self.mergeable == Some(true)
                || matches!(
                    self.mergeable_state.as_str(),
                    "clean" | "has_hooks" | "unstable"
                ))
        {
            return MergeabilityState::Mergeable;
        }
        MergeabilityState::Unknown
    }
}

/// One host mergeability read bound to the exact revisions it judged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteMergeability {
    pub change_id: String,
    pub head_sha: String,
    /// The target revision the verdict was computed against.
    pub base_sha: Option<String>,
    pub target_branch: String,
    pub state: MergeabilityState,
    pub conflicting_paths: Vec<String>,
    /// Why the state is `Unknown`, when the transport knows.
    pub reason: Option<String>,
}

/// One check run as GitHub reports it. `head_sha` is the exact
/// revision the run examined — a run is never re-labeled onto a newer
/// head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteCheckRun {
    pub check_run_id: String,
    pub name: String,
    pub head_sha: String,
    pub conclusion: CheckConclusion,
    /// The app identity that produced the run (display metadata for
    /// the `producer` field of a Check Observation).
    pub producer: String,
}

/// One review as GitHub reports it. `commit_sha` is the `commit_id`
/// GitHub stamped on the review — the exact revision it examined.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteReview {
    pub review_id: String,
    pub commit_sha: String,
    /// The reviewing identity GitHub attributes the review to.
    pub author: String,
    pub body: String,
    /// Whether GitHub reports the review as requesting changes. The
    /// decision itself is a blocking finding even when the review
    /// carries no inline comments.
    pub changes_requested: bool,
}

/// One review finding — an inline review comment — as GitHub reports
/// it. `commit_sha` is the exact revision the finding's review
/// examined, so a finding never migrates onto a newer head.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteReviewFinding {
    /// The host's stable comment id — the finding's identity.
    pub finding_id: String,
    /// The review the finding was submitted under.
    pub review_id: String,
    /// The exact revision the finding's review examined.
    pub commit_sha: String,
    /// The inline anchor path when the host reports one (#904) — used
    /// to observe the inline comment payload a review actually carries.
    pub path: Option<String>,
    /// The inline anchor line when the host reports one (#904).
    pub line: Option<u64>,
    /// Whether this comment is a reply on an existing review thread
    /// (`in_reply_to_id` present) rather than a top-level finding (#904).
    pub is_reply: bool,
    /// The finding text — the content the occurrence digest covers.
    pub body: String,
}

/// One issue comment on a pull request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteComment {
    pub comment_id: String,
    pub body: String,
    /// The host-reported author login — the upsert's ownership check
    /// binds the marker match to the intent's own actor (#334): any
    /// PR participant can copy the public marker into a foreign
    /// comment, but they cannot author as our credential.
    pub author: String,
    /// The workloop marker tag the posting intent carried, echoed by
    /// the host so a lost response can be reconciled by marker.
    pub marker: String,
}

/// One comment in a review thread as the host reports it. `body` is
/// the stored text verbatim — a workloop reply's marker rides inside
/// it as an HTML-comment envelope, never in a dedicated field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteThreadComment {
    /// The host's stable comment identity.
    pub reply_id: String,
    /// The stored body, marker envelope included.
    pub body: String,
    /// The host-reported author login.
    pub author: String,
}

/// Who the host attributes a pull's ready (non-draft) state to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadyAttribution {
    /// The latest ready-for-review transition was performed by this login.
    Actor(String),
    /// No ready transition is recorded (e.g. the pull was created non-draft).
    NoTransition,
    /// The host reports a ready state without an attributable actor.
    Unattributable,
}

/// One review thread as the host reports it: its stable identity, the
/// change request it belongs to, its resolution state, and its
/// comments — the read-back surface behind `thread_reply` and
/// `thread_resolve`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteReviewThread {
    /// The host's stable thread identity — GraphQL node id on GitHub.
    pub thread_id: String,
    /// The stable change-request identity the thread belongs to.
    pub change_id: String,
    /// Whether the host reports the thread resolved.
    pub resolved: bool,
    /// The host-reported login that resolved the thread, when the
    /// transport reports one. `None` is an unattributable resolution —
    /// never a fabricated actor.
    pub resolved_by: Option<String>,
    /// The thread's comments in the host's order — the marker scan a
    /// lost reply response reconciles against.
    pub comments: Vec<RemoteThreadComment>,
    /// Whether `comments` is the thread's complete comment listing.
    /// `false` means the host truncated the page: a marker scan must
    /// not treat a missing marker as a definite absence.
    pub comments_complete: bool,
}

/// The ownership identity of one review thread — the lightweight read
/// an existence/ownership pre-check needs without fetching the comment
/// page (a long thread's truncated comments must not block a reply or
/// resolve).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteThreadOwner {
    /// The host's stable thread identity — GraphQL node id on GitHub.
    pub thread_id: String,
    /// The stable change-request identity the thread belongs to.
    pub change_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteIssue {
    pub source_revision: String,
    pub content_digest: String,
    pub state: IssueState,
    /// The issue title exactly as the host reported it — retained into
    /// the immutable snapshot body a dispatch request binds; never
    /// re-fetched by a Worker.
    pub title: String,
    /// The issue body exactly as the host reported it (empty when the
    /// host reports none).
    pub body: String,
}

/// One issue comment as the host reports it — the typed read-model
/// row behind `comment_read`. `comment_id` is the host's stable comment
/// identity, `body` the stored text verbatim, and `author` the
/// host-reported login (display metadata, never an equality key).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteIssueComment {
    pub comment_id: String,
    pub body: String,
    pub author: String,
}

/// One successfully-read issue source carried out of a refresh pass:
/// the full content a retained snapshot body is built from. The
/// composition root persists these as immutable bodies; the refresh
/// itself never writes them — it reports what it read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssueSnapshotRead {
    pub issue: IssueRef,
    pub source_revision: String,
    pub content_digest: String,
    pub title: String,
    pub body: String,
}

/// The transport seam. A live implementation issues HTTPS calls; the
/// contract tests supply their own in-memory implementation. The
/// adapter performs no write that does not go through this trait, and
/// every read it uses for a guard or a receipt comes back through it —
/// the guard point is the API call itself, immediately before the
/// write.
pub trait GitHubApi {
    /// The repository's recorded default-branch head — the
    /// repository-level read that establishes the configured
    /// repository is reachable before any subject read.
    fn read_repository(&mut self, repository: &RepositoryRef) -> Result<Option<String>, ApiError>;

    /// The credential's permission bits on `repository` — the
    /// authoritative read behind a capability report's
    /// `authorization` axis. Every transport must answer honestly:
    /// `Err` means the bits could not be confirmed, and the caller
    /// records `unknown`, never a guessed grant.
    fn read_permissions(
        &mut self,
        repository: &RepositoryRef,
    ) -> Result<RepositoryPermissions, ApiError>;

    /// The current head of `branch`, or `None` when the ref is absent.
    fn read_branch(
        &mut self,
        repository: &RepositoryRef,
        branch: &str,
    ) -> Result<Option<String>, ApiError>;

    /// Move `branch` to `new_head` under an exact prior-ref guard:
    /// `expected_prior` (`None` = absent) must still hold when the
    /// write is issued, or the call refuses with no effect. Returns
    /// the head the write set; the adapter re-reads the ref afterward
    /// for the receipt's read-back.
    fn write_ref(
        &mut self,
        repository: &RepositoryRef,
        branch: &str,
        new_head: &str,
        expected_prior: Option<&str>,
    ) -> Result<String, ApiError>;

    /// Read one pull request by its stable id.
    fn read_pull(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<RemotePull, ApiError>;

    /// Open a pull request from `source_branch` into `target_branch`.
    fn open_pull(
        &mut self,
        repository: &RepositoryRef,
        source_branch: &str,
        target_branch: &str,
        title: &str,
        body: &str,
    ) -> Result<RemotePull, ApiError>;

    /// Update the stored metadata fields; omitted fields are never
    /// rewritten. The head is not part of this call — the adapter
    /// re-reads it immediately before calling.
    fn update_pull(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
        title: Option<&str>,
        body: Option<&str>,
    ) -> Result<RemotePull, ApiError>;

    /// Post one comment carrying `marker` and `body`; the returned
    /// comment is the host's stored read-back.
    fn comment_on_pull(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
        marker: &str,
        body: &str,
    ) -> Result<RemoteComment, ApiError>;

    /// Find a comment by its marker on one pull request — the
    /// reconciliation read for a comment whose response was lost.
    /// `author: Some(..)` binds the match to the intent's own actor — a
    /// foreign comment carrying the public marker is not ours to adopt
    /// or patch (the upserted status comment's rule, #334); `None`
    /// matches any author (the posted comment's marker scan).
    fn find_comment(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
        marker: &str,
        author: Option<&str>,
    ) -> Result<Option<RemoteComment>, ApiError>;

    /// Rewrite the stored body of the identified comment, preserving
    /// `marker` in the stored form — the upserted status comment's
    /// write (#334). Returns the host's stored read-back.
    fn update_comment(
        &mut self,
        repository: &RepositoryRef,
        comment_id: &str,
        marker: &str,
        body: &str,
    ) -> Result<RemoteComment, ApiError>;

    /// List the pull requests opened from `source_branch` — the
    /// reconciliation read for an `open_change_request` whose response
    /// was lost. `Some` binds the listing to the recorded source
    /// revision: the head filter, not merely the branch, prevents
    /// adopting a change request this Work never opened. `None` lists
    /// every pull on the branch — the `unknown` intent's read, where
    /// the create may have landed and then watched the pull's head
    /// follow the source branch past the recorded revision (#514).
    fn list_pulls_on_branch(
        &mut self,
        repository: &RepositoryRef,
        source_branch: &str,
        head_sha: Option<&str>,
    ) -> Result<Vec<RemotePull>, ApiError>;

    /// The check runs GitHub reports for the exact `head_sha`.
    fn check_runs(
        &mut self,
        repository: &RepositoryRef,
        head_sha: &str,
    ) -> Result<Vec<RemoteCheckRun>, ApiError>;

    /// The review stream of one pull request; each review keeps the
    /// commit it examined.
    fn reviews(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<Vec<RemoteReview>, ApiError>;

    /// The review findings (inline review comments) GitHub reports for
    /// one pull request; each finding keeps the commit its review
    /// examined. This is the surface behind `review_findings_read`:
    /// when it cannot be read, the adapter records reviews with an
    /// unavailable completeness — an empty finding set is never
    /// claimed without this source answering.
    fn review_findings(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<Vec<RemoteReviewFinding>, ApiError>;

    /// List every review thread of one pull request with its comments
    /// and resolution state (#936) — the surface the verified-fixed
    /// lifecycle uses to prove an own-authored finding marker before a
    /// reply/resolution. The default answers unsupported rather than
    /// guessing; a transport without it degrades the lifecycle without
    /// touching any thread.
    fn review_threads(
        &mut self,
        _repository: &RepositoryRef,
        _change_id: &ChangeRequestId,
    ) -> Result<Vec<RemoteReviewThread>, ApiError> {
        Err(ApiError::Refused {
            reason: "review thread listing is not supported by this transport".into(),
        })
    }

    /// The bounded head-to-head diff files between `from_head` and
    /// `to_head` (#936) — the positive-evidence input for cross-round
    /// verified-fixed matching. The default answers unsupported; a
    /// missing diff never closes a finding.
    fn compare_files(
        &mut self,
        _repository: &RepositoryRef,
        _from_head: &str,
        _to_head: &str,
    ) -> Result<Vec<workloop_core::publication::ReviewDiffFile>, ApiError> {
        Err(ApiError::Refused {
            reason: "diff comparison is not supported by this transport".into(),
        })
    }

    /// Publish one review feedback record bound to `head` — the
    /// review-lane `COMMENT` event, never an approval or a
    /// change-request decision — with optional inline review comments
    /// attached to the same review POST (#904). The adapter re-reads the
    /// change's head immediately before calling; the returned review is
    /// the host's stored read-back, `commit_sha` carrying the revision
    /// GitHub bound the review to.
    fn publish_review(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
        head: &str,
        body: &str,
        comments: &[InlineReviewComment],
    ) -> Result<RemoteReview, ApiError>;

    /// Read one review thread by its stable thread identity — the
    /// reconcile/read-back surface behind `thread_reply` and
    /// `thread_resolve`. `Ok(None)` is a definite absence: the host
    /// reports no such thread.
    fn read_thread(
        &mut self,
        repository: &RepositoryRef,
        thread_id: &str,
    ) -> Result<Option<RemoteReviewThread>, ApiError>;

    /// Read only the thread's ownership identity — its stable thread id
    /// and owning change request, bound to `repository` — without
    /// fetching the comment page. Existence/ownership pre-checks use
    /// this so a long thread's truncated comment listing never blocks a
    /// reply or resolve. `Ok(None)` is definite absence.
    fn read_thread_owner(
        &mut self,
        repository: &RepositoryRef,
        thread_id: &str,
    ) -> Result<Option<RemoteThreadOwner>, ApiError> {
        Ok(self
            .read_thread(repository, thread_id)?
            .map(|thread| RemoteThreadOwner {
                thread_id: thread.thread_id,
                change_id: thread.change_id,
            }))
    }

    /// Post one reply carrying `marker` on the identified thread —
    /// the write half of `thread_reply`. The returned comment is the
    /// host's stored read-back, `body` verbatim as stored (marker
    /// envelope included).
    fn reply_on_thread(
        &mut self,
        repository: &RepositoryRef,
        thread_id: &str,
        marker: &str,
        body: &str,
    ) -> Result<RemoteThreadComment, ApiError>;

    /// Resolve the identified thread — the write half of
    /// `thread_resolve`. The read-back observes the state through
    /// `read_thread`; this call carries no receipt data.
    fn resolve_thread(
        &mut self,
        repository: &RepositoryRef,
        thread_id: &str,
    ) -> Result<(), ApiError>;

    /// Mark the change request non-draft — the write half of
    /// `mark_ready`. The read-back observes `draft` and the head
    /// through `read_pull`; this call carries no receipt data.
    fn mark_pull_ready(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<(), ApiError>;

    /// The attribution the host reports for the pull's ready state:
    /// the latest ready-for-review transition's actor, no transition
    /// (the pull was created non-draft), or an unreported actor. A
    /// transport that does not implement attribution answers
    /// `Unattributable` — never a silent `None` that would bypass the
    /// reviewer-actor check.
    fn pull_ready_actor(
        &mut self,
        _repository: &RepositoryRef,
        _change_id: &ChangeRequestId,
    ) -> Result<ReadyAttribution, ApiError> {
        Ok(ReadyAttribution::Unattributable)
    }

    /// Whether `descendant`'s recorded ancestry contains `ancestor` —
    /// used to classify a push read-back (`Equal`/`Ancestor`/
    /// `Diverged`). A revision the remote does not know (a produced
    /// commit not yet pushed) is a definite `false`, never an error —
    /// the guarded write's lease is what makes the ensuing force
    /// update safe. `Err` is reserved for the read itself failing.
    fn contains_revision(
        &mut self,
        repository: &RepositoryRef,
        ancestor: &str,
        descendant: &str,
    ) -> Result<bool, ApiError>;

    /// List every open pull request whose base is `target_branch` — the
    /// sibling scan a recorded merge triggers. The default answers
    /// unsupported rather than guessing; an adapter that cannot list
    /// open changes fails the re-check closed.
    fn list_open_pulls_on_base(
        &mut self,
        _repository: &RepositoryRef,
        _target_branch: &str,
    ) -> Result<Vec<RemotePull>, ApiError> {
        Err(ApiError::Refused {
            reason: "open pull listing is not supported by this transport".into(),
        })
    }

    /// Alias used by callers naming the filter rather than the state.
    fn list_open_pulls(
        &mut self,
        repository: &RepositoryRef,
        target_branch: &str,
    ) -> Result<Vec<RemotePull>, ApiError> {
        self.list_open_pulls_on_base(repository, target_branch)
    }

    /// List every open pull request in the repository across all base
    /// branches — the coverage reconciler's enumeration primitive
    /// (`docs/review-arming.md` §6). The default answers unsupported
    /// rather than guessing; an adapter that cannot enumerate open
    /// changes holds the repository for a later pass instead of
    /// scanning a partial list.
    fn list_open_pull_requests(
        &mut self,
        _repository: &RepositoryRef,
    ) -> Result<Vec<RemotePull>, ApiError> {
        Err(ApiError::Refused {
            reason: "open pull enumeration is not supported by this transport".into(),
        })
    }

    /// Alias used by callers naming the pull-request list.
    fn list_pulls_by_base(
        &mut self,
        repository: &RepositoryRef,
        target_branch: &str,
    ) -> Result<Vec<RemotePull>, ApiError> {
        self.list_open_pulls_on_base(repository, target_branch)
    }

    /// Read one change's mergeability verdict. The default derives it
    /// from the pull read (whose fields already carry the host's
    /// tri-state), so a transport that reports mergeability on the PR
    /// needs no extra call.
    fn read_mergeability(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<RemoteMergeability, ApiError> {
        let pull = self.read_pull(repository, change_id)?;
        let state = pull.mergeability_state();
        Ok(RemoteMergeability {
            change_id: change_id.as_str().to_string(),
            head_sha: pull.head_sha.clone(),
            base_sha: (!pull.base_sha.is_empty()).then_some(pull.base_sha.clone()),
            target_branch: pull.target_branch.clone(),
            state,
            conflicting_paths: pull.conflicting_paths.clone(),
            reason: (state == MergeabilityState::Unknown).then(|| {
                format!(
                    "host mergeable state {:?} is not a verdict",
                    pull.mergeable_state
                )
            }),
        })
    }

    /// Alias used by callers naming the pull-request mergeability read.
    fn read_pull_mergeability(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<RemoteMergeability, ApiError> {
        self.read_mergeability(repository, change_id)
    }

    fn read_issue(&mut self, _issue: &IssueRef) -> Result<RemoteIssue, ApiError> {
        Err(ApiError::Refused {
            reason: "issue reads are not supported by this transport".into(),
        })
    }

    /// Every issue comment on the change request behind `change_id` —
    /// the typed read-model row behind `comment_read`. Scoped to
    /// `repository` and the stable change-request identity, returning
    /// the host's stored comment identities, bodies, and authors in
    /// host order. A transport that cannot answer refuses rather than
    /// returning an empty stream.
    fn issue_comments(
        &mut self,
        _repository: &RepositoryRef,
        _change_id: &ChangeRequestId,
    ) -> Result<Vec<RemoteIssueComment>, ApiError> {
        Err(ApiError::Refused {
            reason: "issue comment reads are not supported by this transport".into(),
        })
    }

    /// The canonical host instance this transport answers for — the
    /// transport's own configured identity, independent of whatever
    /// host instance a caller pins a read to. A read whose pinned host
    /// differs is a foreign context the transport must never confirm.
    fn configured_host_instance(&self) -> HostInstanceId;

    /// The host-side login the transport's ambient credential acts
    /// as — `None` when the transport cannot prove an identity. A
    /// write receipt is only ever stamped with this proven identity,
    /// never the intent's configured actor. The login alone is never
    /// the full actor: pair it with
    /// [`configured_host_instance`](Self::configured_host_instance)
    /// for the proven `HostActorRef`.
    fn viewer(&mut self) -> Result<Option<String>, ApiError> {
        Ok(None)
    }

    /// Install the credential the transport's calls authenticate
    /// under — the value the adapter resolved for the current intent's
    /// role binding. `None` returns to the ambient identity.
    fn set_credential(&mut self, _credential: Option<ResolvedCredential>) {}

    /// Which host actor a resolved credential authenticates as — the
    /// adapter's authentication step for `credential_ref` binding. A
    /// transport without a credential surface never authenticates.
    fn authenticate(
        &mut self,
        _credential: &ResolvedCredential,
    ) -> Result<HostActorRef, CredentialError> {
        Err(CredentialError::unresolvable(
            "this transport cannot authenticate a resolved credential",
        ))
    }

    fn set_read_deadline(&mut self, _deadline: Option<Instant>) {}
}
