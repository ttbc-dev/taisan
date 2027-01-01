//! Test-only in-memory transport double for the GitHub adapter
//! contract tests. It lives outside the library so a production
//! composition root cannot select it as a transport.
#![allow(dead_code)]

use std::collections::BTreeMap;

use workloop_core::identity::{
    ChangeRequestId, HostActorRef, HostInstanceId, IssueRef, RepositoryRef,
};
use workloop_core::observation::{CheckConclusion, IssueState};
use workloop_github::api::{
    ApiError, DeadlineCut, GitHubApi, PermissionEvidence, PullState, ReadyAttribution,
    RemoteCheckRun, RemoteComment, RemoteIssue, RemoteIssueComment, RemotePull, RemoteReview,
    RemoteReviewFinding, RemoteReviewThread, RemoteThreadComment, RepositoryPermissions,
};
use workloop_github::credential::{AccessLevel, CredentialError, ResolvedCredential};

/// One pull request the in-memory remote stores.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PullRecord {
    id: String,
    display_number: u64,
    head_sha: String,
    source_branch: String,
    target_branch: String,
    title: String,
    body: String,
    base_sha: String,
    state: PullState,
    merged: bool,
    draft: bool,
    mergeable: Option<bool>,
    mergeable_state: String,
    conflicting_paths: Vec<String>,
    /// The login credited with the latest ready transition, when one
    /// was observed.
    ready_actor: Option<String>,
    /// Whether a ready transition was observed with no attributable
    /// actor (e.g. a deleted-user actor).
    ready_unattributable: bool,
}

impl PullRecord {
    fn remote(&self) -> RemotePull {
        RemotePull {
            id: self.id.clone(),
            display_number: self.display_number,
            head_sha: self.head_sha.clone(),
            source_branch: self.source_branch.clone(),
            target_branch: self.target_branch.clone(),
            title: self.title.clone(),
            body: self.body.clone(),
            state: self.state,
            // Merge is not an adapter write; tests may seed the
            // remote's merged state to exercise read-side detection.
            merged: self.merged,
            draft: Some(self.draft),
            mergeable: self.mergeable,
            mergeable_state: self.mergeable_state.clone(),
            base_sha: self.base_sha.clone(),
            conflicting_paths: self.conflicting_paths.clone(),
        }
    }
}

/// A GitHub-shaped in-memory remote behind [`GitHubApi`]. Its model
/// follows the REST surfaces (branches, pull requests, comments, check
/// runs per exact SHA, reviews with their `commit_id`) rather than any
/// fixture's internal maps, so adapter code cannot lean on fixture
/// internals.
#[derive(Debug, Default)]
pub struct InMemoryGitHub {
    /// `(repository, branch)` → head object id.
    branches: BTreeMap<(String, String), String>,
    /// `(repository, child)` → parent object id — ancestry for the
    /// read-back relation of a push. Test-declared fact — racer-move
    /// controls record edges; a guarded ref write never implies one.
    parents: BTreeMap<(String, String), String>,
    /// `(repository, change id)` → stored pull request.
    pulls: BTreeMap<(String, String), PullRecord>,
    /// Next stable PR node id — a host-global identity counter.
    next_pull: u64,
    /// `repository` → next display number: a per-repository namespace.
    next_number: BTreeMap<String, u64>,
    /// Posted comments in post order: `(repository, change id)`.
    comments: Vec<(String, String, RemoteComment)>,
    /// Posted check runs; a run is bound to the SHA it examined.
    checks: Vec<(String, RemoteCheckRun)>,
    /// `(repository, change id)` → reviews, oldest first.
    reviews: BTreeMap<(String, String), Vec<RemoteReview>>,
    /// `review id` → the inline review comments attached to that review
    /// on the same POST (#904).
    review_comments: BTreeMap<String, Vec<workloop_core::publication::InlineReviewComment>>,
    /// Test control: override the inline comments stored as review
    /// findings for the next published review — models a host that
    /// drops/mutates comments although the POST succeeded (#904).
    tamper_next_published_review_comments:
        Option<Vec<workloop_core::publication::InlineReviewComment>>,
    /// Test control: move the pull head to this revision right after
    /// the next `publish_review` refusal — models a head move between
    /// the refused inline POST and the degraded retry (#904).
    move_head_after_publish_refusal: Option<String>,
    /// `thread id` → the stored review thread: identity, owning
    /// change, resolution state, and its comments (marker envelope
    /// included in `body`, as the wire stores it). Thread identities
    /// are host-global, like pull node ids.
    threads: BTreeMap<String, RemoteReviewThread>,
    /// `(repository, issue id)` → the issue's current read — scoped
    /// identity, so a shared display number elsewhere is a different
    /// issue.
    issues: BTreeMap<(String, String), RemoteIssue>,
    /// Posted review findings in submission order: `(repository, change id)`.
    findings: Vec<(String, String, RemoteReviewFinding)>,
    /// `repository|from|to` → bounded compare files the transport reports.
    compare_files: BTreeMap<String, Vec<workloop_core::publication::ReviewDiffFile>>,
    /// Every mutation, in order — the write history assertions use.
    writes: Vec<String>,
    /// `operation` → refusal consumed before the next matching call
    /// (no effect lands). One-shot per arming.
    refusals: BTreeMap<String, ApiError>,
    /// `operation` → lost response returned *after* the effect landed
    /// (or, for a read, instead of answering). One-shot per arming.
    lost: BTreeMap<String, ApiError>,
    /// `operation` → `(successes left, error)` — an error armed for
    /// the call after `successes` successful calls, staged behind the
    /// leading calls a flow performs before the one under test.
    later: BTreeMap<String, (usize, ApiError)>,
    /// The permission bits `read_permissions` reports — the fake
    /// credential's repository access.
    permissions: RepositoryPermissions,
    /// The login `viewer` reports — the ambient credential's proven
    /// identity. `None` means the transport cannot prove one.
    viewer_login: Option<String>,
    /// `credential value` → the actor the host reports for it — the
    /// `authenticate` surface the adapter-boundary binding checks.
    credential_seats: BTreeMap<String, HostActorRef>,
    /// Test control: override the author/actor the host reports for
    /// write responses/read-backs without changing the viewer gate.
    write_author_override: Option<String>,
    /// Test control: override the stored body a write response reports.
    write_body_override: Option<String>,
    /// The credential the adapter bound for the current intent —
    /// `viewer` answers its actor when set.
    active_credential: Option<ResolvedCredential>,
    /// The canonical host instance `configured_host_instance`
    /// reports — github.com unless a test serves another endpoint.
    host_instance: Option<HostInstanceId>,
    /// `set_credential(None)` calls since construction — the ambient-
    /// identity reset an ambient read performs before listing.
    credential_resets: usize,
    /// `set_read_deadline` calls since construction — the read bound
    /// an ambient scan installs so its listing cannot outlast the
    /// pass's tick deadline.
    read_deadline_calls: usize,
    /// `read_pull` calls since construction — the remote-read volume
    /// the bounded loops must keep inside their per-pass budgets.
    pull_reads: usize,
    next_comment: u64,
    next_review: u64,
    next_reply: u64,
}

/// Current unix time in seconds — the asserted-expiry floor the
/// minted-envelope check applies, matching the real transport.
fn unix_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|since| since.as_secs() as i64)
        .unwrap_or(0)
}

impl InMemoryGitHub {
    pub fn new() -> Self {
        Self {
            // The fake credential holds full access unless a test
            // narrows it — the same standing every other fake read
            // assumes.
            permissions: RepositoryPermissions {
                push: true,
                pull: true,
                evidence: PermissionEvidence::Collaborator,
            },
            ..Default::default()
        }
    }

    /// Test control: the login the ambient credential authenticates as.
    pub fn set_viewer(&mut self, login: &str) {
        self.viewer_login = Some(login.to_string());
    }

    /// Test control: the transport can no longer prove an identity.
    pub fn clear_viewer(&mut self) {
        self.viewer_login = None;
    }

    /// The login the current credential/viewer acts as, if any — the
    /// attribution the in-memory remote records on writes.
    fn current_login(&self) -> Option<String> {
        self.active_credential
            .as_ref()
            .and_then(|credential| self.credential_seats.get(credential.expose()))
            .map(|actor| actor.actor.as_str().to_string())
            .or_else(|| self.viewer_login.clone())
            .filter(|login| !login.is_empty())
    }

    /// The login attributed to writes/read-backs: a test override when
    /// armed, else the current credential/viewer actor.
    fn write_login(&self) -> Option<String> {
        match &self.write_author_override {
            Some(login) => Some(login.clone()).filter(|login| !login.is_empty()),
            None => self.current_login(),
        }
    }

    /// Test control: override the host-reported write author/actor for
    /// post-write responses and read-backs.
    pub fn set_write_author_override(&mut self, login: Option<&str>) {
        self.write_author_override = login.map(str::to_string);
    }

    /// Test control: override the stored body the write response
    /// reports (the remote still stores the posted body).
    pub fn set_write_body_override(&mut self, body: Option<&str>) {
        self.write_body_override = body.map(str::to_string);
    }

    /// Test control: credit `actor` with the change's ready transition
    /// without issuing a write (models a racing foreign actor).
    pub fn set_ready_actor(
        &mut self,
        repository: &RepositoryRef,
        change_id: &str,
        actor: Option<&str>,
    ) {
        if let Some(pull) = self
            .pulls
            .get_mut(&(repository.to_string(), change_id.to_string()))
        {
            pull.ready_actor = actor.map(str::to_string);
            pull.ready_unattributable = actor.is_none();
        }
    }

    /// Test control: model a ready transition whose actor the host
    /// reports as absent (e.g. a deleted user).
    pub fn set_ready_unattributable(&mut self, repository: &RepositoryRef, change_id: &str) {
        if let Some(pull) = self
            .pulls
            .get_mut(&(repository.to_string(), change_id.to_string()))
        {
            pull.ready_actor = None;
            pull.ready_unattributable = true;
        }
    }

    /// Test control: the host recognizes `value` and reports `actor`
    /// for it — the `authenticate` outcome the adapter-boundary
    /// credential binding verifies against the intent's actor.
    pub fn seat_credential(&mut self, value: &str, actor: HostActorRef) {
        self.credential_seats.insert(value.to_string(), actor);
    }

    /// Test control: narrow or widen the permission bits the
    /// capability report's authorization axis reads.
    pub fn set_permissions(&mut self, push: bool, pull: bool) {
        self.permissions = RepositoryPermissions {
            push,
            pull,
            evidence: PermissionEvidence::Collaborator,
        };
    }

    /// Test control: the canonical host instance this remote serves —
    /// a GitHub Enterprise endpoint instead of github.com.
    pub fn set_host_instance(&mut self, canonical: &str) {
        self.host_instance = Some(HostInstanceId::trusted(canonical));
    }

    /// The mutation history, in order — what the adapter's receipts
    /// drove on this remote.
    pub fn writes(&self) -> &[String] {
        &self.writes
    }

    /// The head the remote records for `(repository, branch)`.
    pub fn branch_head(&self, repository: &RepositoryRef, branch: &str) -> Option<String> {
        self.branches
            .get(&(repository.to_string(), branch.to_string()))
            .cloned()
    }

    /// `read_pull` calls since construction — assertions on remote
    /// read volume for the bounded merge-detection and scan loops.
    pub fn pull_reads(&self) -> usize {
        self.pull_reads
    }

    /// `set_credential(None)` calls since construction — the ambient
    /// reset an unscoped read performs.
    pub fn credential_resets(&self) -> usize {
        self.credential_resets
    }

    /// `set_read_deadline` calls since construction — the pass read
    /// bound an ambient scan installs.
    pub fn read_deadline_calls(&self) -> usize {
        self.read_deadline_calls
    }

    /// The stored pull request, for assertions on post-effect state.
    pub fn pull(&self, repository: &RepositoryRef, change_id: &str) -> Option<RemotePull> {
        self.pulls
            .get(&(repository.to_string(), change_id.to_string()))
            .map(|p| p.remote())
    }

    /// Test control: seed a branch head (a branch GitHub already has).
    pub fn seed_branch(&mut self, repository: &RepositoryRef, branch: &str, head: &str) {
        self.note_object(repository, head);
        self.branches.insert(
            (repository.to_string(), branch.to_string()),
            head.to_string(),
        );
    }

    /// Test control: a comment the remote already stores — what a
    /// reconciliation read returns for the marker without this
    /// adapter having written it.
    pub fn seed_comment(
        &mut self,
        repository: &RepositoryRef,
        change_id: &str,
        marker: &str,
        body: &str,
        author: &str,
    ) {
        self.comments.push((
            repository.to_string(),
            change_id.to_string(),
            RemoteComment {
                comment_id: format!("c-seeded-{}", self.comments.len()),
                body: body.to_string(),
                author: author.to_string(),
                marker: marker.to_string(),
            },
        ));
    }

    /// Test control: seed one issue comment with an explicit stable id
    /// and author — the stored row the typed `comment_read` returns.
    pub fn seed_issue_comment(
        &mut self,
        repository: &RepositoryRef,
        change_id: &str,
        comment_id: &str,
        body: &str,
        author: &str,
    ) {
        self.comments.push((
            repository.to_string(),
            change_id.to_string(),
            RemoteComment {
                comment_id: comment_id.to_string(),
                body: body.to_string(),
                author: author.to_string(),
                marker: String::new(),
            },
        ));
    }

    /// Test control: a racing actor moved a pull request's head —
    /// the stale-head condition a head-bound write must catch.
    pub fn set_pull_head(&mut self, repository: &RepositoryRef, change_id: &str, head: &str) {
        let key = (repository.to_string(), change_id.to_string());
        if let Some(existing) = self.pulls.get(&key) {
            let prior = existing.head_sha.clone();
            self.parents
                .insert((repository.to_string(), head.to_string()), prior);
        }
        self.note_object(repository, head);
        if let Some(pull) = self.pulls.get_mut(&key) {
            pull.head_sha = head.to_string();
        }
    }

    /// Test control: the remote reports the pull merged.
    pub fn set_pull_merged(&mut self, repository: &RepositoryRef, change_id: &str) {
        if let Some(pull) = self
            .pulls
            .get_mut(&(repository.to_string(), change_id.to_string()))
        {
            pull.merged = true;
            pull.state = PullState::Closed;
        }
    }

    /// Test control: the remote lists the pull closed without merging —
    /// a stale record with the same payload, never a live change.
    pub fn set_pull_closed(&mut self, repository: &RepositoryRef, change_id: &str) {
        if let Some(pull) = self
            .pulls
            .get_mut(&(repository.to_string(), change_id.to_string()))
        {
            pull.state = PullState::Closed;
        }
    }

    /// Test control: the mergeability verdict for one pull.
    pub fn set_pull_mergeability(
        &mut self,
        repository: &RepositoryRef,
        change_id: &str,
        mergeable: Option<bool>,
        state: &str,
        base_sha: &str,
        paths: &[&str],
    ) {
        if let Some(pull) = self
            .pulls
            .get_mut(&(repository.to_string(), change_id.to_string()))
        {
            pull.mergeable = mergeable;
            pull.mergeable_state = state.to_string();
            pull.base_sha = base_sha.to_string();
            pull.conflicting_paths = paths.iter().map(|p| (*p).to_string()).collect();
        }
    }

    /// Test control: the authoritative read the remote reports for one
    /// source issue, keyed by scoped `(repository, issue id)` identity.
    pub fn set_issue(
        &mut self,
        issue: &IssueRef,
        source_revision: &str,
        content_digest: &str,
        state: IssueState,
    ) {
        self.issues.insert(
            (
                issue.repository.to_string(),
                issue.issue.as_str().to_string(),
            ),
            RemoteIssue {
                source_revision: source_revision.to_string(),
                content_digest: content_digest.to_string(),
                state,
                title: String::new(),
                body: String::new(),
            },
        );
    }

    /// The stored issue read, for assertions on post-effect state.
    pub fn issue_read(&self, issue: &IssueRef) -> Option<RemoteIssue> {
        self.issues
            .get(&(
                issue.repository.to_string(),
                issue.issue.as_str().to_string(),
            ))
            .cloned()
    }

    /// Test control: seed a check run bound to the exact SHA it
    /// examined — a run on a superseded head stays on that head.
    pub fn seed_check(
        &mut self,
        repository: &RepositoryRef,
        head_sha: &str,
        name: &str,
        run_id: &str,
        conclusion: CheckConclusion,
        producer: &str,
    ) {
        self.checks.push((
            repository.to_string(),
            RemoteCheckRun {
                check_run_id: run_id.to_string(),
                name: name.to_string(),
                head_sha: head_sha.to_string(),
                conclusion,
                producer: producer.to_string(),
            },
        ));
    }

    /// Test control: a review thread the remote already holds —
    /// identity bound to the owning change. The conformance suite's
    /// `seed_thread` reaches here.
    pub fn add_thread(&mut self, _repository: &RepositoryRef, change_id: &str, thread_id: &str) {
        self.threads.insert(
            thread_id.to_string(),
            RemoteReviewThread {
                thread_id: thread_id.to_string(),
                change_id: change_id.to_string(),
                resolved: false,
                resolved_by: None,
                comments: vec![],
                comments_complete: true,
            },
        );
    }

    /// Test control: append one comment to a review thread — the
    /// original finding or a marker-bearing reply.
    pub fn add_thread_comment(
        &mut self,
        thread_id: &str,
        reply_id: &str,
        author: &str,
        body: &str,
    ) {
        if let Some(thread) = self.threads.get_mut(thread_id) {
            thread.comments.push(RemoteThreadComment {
                reply_id: reply_id.to_string(),
                body: body.to_string(),
                author: author.to_string(),
            });
        }
    }

    /// Test control: the bounded compare files reported for one head
    /// pair.
    pub fn set_compare_files(
        &mut self,
        repository: &RepositoryRef,
        from_head: &str,
        to_head: &str,
        files: Vec<workloop_core::publication::ReviewDiffFile>,
    ) {
        self.compare_files
            .insert(format!("{repository}|{from_head}|{to_head}"), files);
    }

    /// Test control: model a thread whose comment page the host
    /// truncated (more than one page of comments).
    pub fn set_thread_comments_truncated(&mut self, thread_id: &str) {
        if let Some(thread) = self.threads.get_mut(thread_id) {
            thread.comments_complete = false;
        }
    }

    /// Test control: the remote's draft bit for one pull — a PR
    /// already marked ready reads `Some(false)`.
    pub fn set_pull_draft(&mut self, repository: &RepositoryRef, change_id: &str, draft: bool) {
        if let Some(pull) = self
            .pulls
            .get_mut(&(repository.to_string(), change_id.to_string()))
        {
            pull.draft = draft;
        }
    }

    /// The stored review thread, for assertions on post-effect state.
    pub fn thread(&self, thread_id: &str) -> Option<RemoteReviewThread> {
        self.threads.get(thread_id).cloned()
    }

    /// Test control: seed a review whose `commit_id` is the exact
    /// revision it examined.
    pub fn seed_review(
        &mut self,
        repository: &RepositoryRef,
        change_id: &str,
        review_id: &str,
        commit_sha: &str,
        author: &str,
    ) {
        self.seed_review_with_body(repository, change_id, review_id, commit_sha, author, "");
    }

    /// Test control: seed a non-blocking review carrying `body` — e.g.
    /// an own verdict-publication review the poll must not ingest as
    /// independent review evidence.
    pub fn seed_review_with_body(
        &mut self,
        repository: &RepositoryRef,
        change_id: &str,
        review_id: &str,
        commit_sha: &str,
        author: &str,
        body: &str,
    ) {
        self.reviews
            .entry((repository.to_string(), change_id.to_string()))
            .or_default()
            .push(RemoteReview {
                review_id: review_id.to_string(),
                commit_sha: commit_sha.to_string(),
                author: author.to_string(),
                body: body.to_string(),
                changes_requested: false,
            });
    }

    /// Test control: seed a review that requests changes — the
    /// host-native blocking decision, with its review body as the
    /// finding text.
    pub fn seed_changes_requested_review(
        &mut self,
        repository: &RepositoryRef,
        change_id: &str,
        review_id: &str,
        commit_sha: &str,
        author: &str,
        body: &str,
    ) {
        self.reviews
            .entry((repository.to_string(), change_id.to_string()))
            .or_default()
            .push(RemoteReview {
                review_id: review_id.to_string(),
                commit_sha: commit_sha.to_string(),
                author: author.to_string(),
                body: body.to_string(),
                changes_requested: true,
            });
    }

    /// Test control: seed one review finding (an inline review comment)
    /// on the revision its review examined.
    pub fn seed_review_finding(
        &mut self,
        repository: &RepositoryRef,
        change_id: &str,
        review_id: &str,
        commit_sha: &str,
        body: &str,
    ) {
        let finding_id = format!(
            "rf-{}-{}",
            review_id,
            self.findings
                .iter()
                .filter(|(_, change, _)| change == change_id)
                .count()
                + 1
        );
        self.findings.push((
            repository.to_string(),
            change_id.to_string(),
            RemoteReviewFinding {
                finding_id,
                review_id: review_id.to_string(),
                commit_sha: commit_sha.to_string(),
                path: None,
                line: None,
                is_reply: false,
                body: body.to_string(),
            },
        ));
    }

    /// Test control: store `comments` as the review findings for the
    /// next published review instead of the POSTed comments — models a
    /// host that drops or mutates attached inline comments (#904).
    pub fn tamper_next_published_review_comments(
        &mut self,
        comments: Vec<workloop_core::publication::InlineReviewComment>,
    ) {
        self.tamper_next_published_review_comments = Some(comments);
    }

    /// Test control: seed one inline review finding with its anchor
    /// path/line — the observed inline comment payload a review carries
    /// (#904).
    #[allow(clippy::too_many_arguments)]
    pub fn seed_review_finding_at(
        &mut self,
        repository: &RepositoryRef,
        change_id: &str,
        review_id: &str,
        commit_sha: &str,
        path: &str,
        line: u64,
        body: &str,
    ) {
        self.seed_review_finding(repository, change_id, review_id, commit_sha, body);
        if let Some((_, _, finding)) = self.findings.iter_mut().rev().find(|(_, change, f)| {
            change == change_id && f.review_id == review_id && f.body == body
        }) {
            finding.path = Some(path.to_string());
            finding.line = Some(line);
        }
    }

    /// Test control: seed one review-thread reply (`is_reply = true`)
    /// attached to `review_id` — observed inline comments must ignore it.
    #[allow(clippy::too_many_arguments)]
    pub fn seed_review_reply_at(
        &mut self,
        repository: &RepositoryRef,
        change_id: &str,
        review_id: &str,
        commit_sha: &str,
        path: &str,
        line: u64,
        body: &str,
    ) {
        self.seed_review_finding_at(
            repository, change_id, review_id, commit_sha, path, line, body,
        );
        if let Some((_, _, finding)) = self.findings.iter_mut().rev().find(|(_, change, f)| {
            change == change_id && f.review_id == review_id && f.body == body
        }) {
            finding.is_reply = true;
        }
    }

    /// Test control: move the pull head right after the next
    /// `publish_review` refusal (between inline POST refusal and the
    /// degraded body-only retry).
    pub fn move_head_after_next_publish_refusal(&mut self, new_head: &str) {
        self.move_head_after_publish_refusal = Some(new_head.to_string());
    }

    /// Test control: the next call of `operation` is refused before
    /// any effect lands (definite no-effect failure). One-shot.
    pub fn refuse_next(&mut self, operation: &str, reason: &str) {
        self.refusals.insert(
            operation.to_string(),
            ApiError::Refused {
                reason: reason.to_string(),
            },
        );
    }

    /// Test control: the next call of `operation` applies its effect
    /// (when it has one) and then loses the response — the ambiguous
    /// result an adapter must record `unknown` for. One-shot.
    pub fn lose_response(&mut self, operation: &str) {
        self.lost.insert(
            operation.to_string(),
            ApiError::Unknown {
                reason: "response lost".into(),
                deadline_cut: None,
            },
        );
    }

    /// Test control: like `lose_response` but the lost call reports a
    /// caller-supplied reason — for failures whose transport detail
    /// exceeds the recorded-text bound. One-shot.
    pub fn lose_response_with(&mut self, operation: &str, reason: &str) {
        self.lost.insert(
            operation.to_string(),
            ApiError::Unknown {
                reason: reason.to_string(),
                deadline_cut: None,
            },
        );
    }

    /// Test control: like `lose_response_with` but the lost call is
    /// classified as a transport deadline cut under `cut` — the
    /// structured cause the real transport reports (#881). One-shot.
    pub fn lose_response_with_deadline_cut(
        &mut self,
        operation: &str,
        reason: &str,
        cut: DeadlineCut,
    ) {
        self.lost.insert(
            operation.to_string(),
            ApiError::deadline_cut(reason.to_string(), cut),
        );
    }

    /// Test control: the next call of `operation` fails `unknown`
    /// *before* its effect lands — the request died on the wire, never
    /// the landed write `lose_response` models. One-shot.
    pub fn fail_next(&mut self, operation: &str) {
        self.refusals.insert(
            operation.to_string(),
            ApiError::Unknown {
                reason: "request lost before the effect".into(),
                deadline_cut: None,
            },
        );
    }

    fn note_object(&mut self, repository: &RepositoryRef, object: &str) {
        self.parents
            .entry((repository.to_string(), object.to_string()))
            .or_default();
    }

    fn take_refusal(&mut self, operation: &str) -> Option<ApiError> {
        self.refusals.remove(operation)
    }

    fn take_lost(&mut self, operation: &str) -> Option<ApiError> {
        self.lost.remove(operation)
    }

    /// Test control: after `successes` successful calls of
    /// `operation`, the next call fails with `err` — one-shot. Stages
    /// the failure behind leading reads a flow performs before the
    /// call under test (e.g. a reconcile read ahead of a post-refusal
    /// read on the same operation). An armed `lose_response` on the
    /// same operation wins over this control — do not arm both.
    pub fn fail_after(&mut self, operation: &str, successes: usize, err: ApiError) {
        self.later.insert(operation.to_string(), (successes, err));
    }

    fn take_later(&mut self, operation: &str) -> Option<ApiError> {
        match self.later.get_mut(operation) {
            Some((remaining, _)) if *remaining > 0 => {
                *remaining -= 1;
                None
            }
            Some(_) => self.later.remove(operation).map(|(_, err)| err),
            None => None,
        }
    }

    fn pull_key(repository: &RepositoryRef, change_id: &ChangeRequestId) -> (String, String) {
        (repository.to_string(), change_id.as_str().to_string())
    }

    /// Test control: the inline review comments stored with `review_id`.
    pub fn stored_review_comments(
        &self,
        review_id: &str,
    ) -> Option<&[workloop_core::publication::InlineReviewComment]> {
        self.review_comments.get(review_id).map(Vec::as_slice)
    }
}

impl GitHubApi for InMemoryGitHub {
    fn configured_host_instance(&self) -> HostInstanceId {
        self.host_instance
            .clone()
            .unwrap_or_else(|| HostInstanceId::trusted("github.com"))
    }

    fn viewer(&mut self) -> Result<Option<String>, ApiError> {
        if let Some(err) = self.take_refusal("viewer") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("viewer") {
            return Err(err);
        }
        if let Some(credential) = &self.active_credential {
            return match self.credential_seats.get(credential.expose()) {
                // A credential is only provable on the host its seat
                // names — the real transport's `api user` call hits
                // the configured host, so a foreign-host seat is a
                // denial here, not an identity.
                Some(actor) if actor.host == self.configured_host_instance() => {
                    Ok(Some(actor.actor.as_str().to_string()))
                }
                Some(_) => Err(ApiError::Refused {
                    reason: "the host denies the credential".into(),
                }),
                None => Ok(None),
            };
        }
        Ok(self.viewer_login.clone())
    }

    fn set_credential(&mut self, credential: Option<ResolvedCredential>) {
        if credential.is_none() {
            self.credential_resets += 1;
        }
        self.active_credential = credential;
    }

    fn set_read_deadline(&mut self, _deadline: Option<std::time::Instant>) {
        self.read_deadline_calls += 1;
    }

    fn authenticate(
        &mut self,
        credential: &ResolvedCredential,
    ) -> Result<HostActorRef, CredentialError> {
        match self.credential_seats.get(credential.expose()) {
            // The transport proves identity only on the host it
            // serves: a seat pinned to another host models a token
            // this host does not recognize — unresolvable, the same
            // outcome `GhCliApi::authenticate` produces when the
            // configured host's `api user` rejects the value.
            Some(actor) if actor.host == self.configured_host_instance() => {
                if let Some(assertion) = credential.installation_assertion() {
                    // The real transport applies the asserted expiry
                    // as a floor before spending a host call.
                    if assertion
                        .expires_at_unix
                        .is_some_and(|expires_at| expires_at <= unix_now())
                    {
                        return Err(CredentialError::expired(
                            "the minted token's asserted expiry has passed",
                        ));
                    }
                    // And it checks a minted envelope's claimed actor
                    // against the proven login — a mint that
                    // disagrees with the token's identity is a
                    // malformed credential.
                    if assertion.actor != actor.actor.as_str() {
                        return Err(CredentialError::unresolvable(
                            "the mint's claimed actor disagrees with the credential's proven actor",
                        ));
                    }
                }
                Ok(actor.clone())
            }
            _ => Err(CredentialError::unresolvable(
                "the host does not recognize the credential",
            )),
        }
    }

    fn read_repository(&mut self, repository: &RepositoryRef) -> Result<Option<String>, ApiError> {
        if let Some(err) = self.take_lost("read_repository") {
            return Err(err);
        }
        Ok(self.branch_head(repository, "main"))
    }

    fn read_permissions(
        &mut self,
        repository: &RepositoryRef,
    ) -> Result<RepositoryPermissions, ApiError> {
        if let Some(err) = self.take_refusal("read_permissions") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("read_permissions") {
            return Err(err);
        }
        // The installation-token path the real transport takes when
        // the bound credential is installation-class (#836): the
        // repository must be reachable under the token — a seeded
        // `main` is the fake's scope evidence — and the mint's
        // asserted domains are the grant answer. No assertion means
        // no provable grants.
        let installation = self
            .active_credential
            .as_ref()
            .filter(|credential| credential.is_installation_credential())
            .map(|credential| credential.installation_assertion());
        if let Some(assertion) = installation {
            if self.branch_head(repository, "main").is_none() {
                return Err(ApiError::Refused {
                    reason: "the repository is outside the installation's scope".into(),
                });
            }
            return Ok(match assertion {
                Some(assertion) => {
                    let domains = assertion.permissions.clone();
                    RepositoryPermissions {
                        push: domains
                            .get("contents")
                            .is_some_and(|level| *level >= AccessLevel::Write),
                        pull: true,
                        evidence: PermissionEvidence::Installation(domains),
                    }
                }
                None => RepositoryPermissions {
                    evidence: PermissionEvidence::InstallationUnproven,
                    ..RepositoryPermissions::default()
                },
            });
        }
        Ok(self.permissions.clone())
    }

    fn read_branch(
        &mut self,
        repository: &RepositoryRef,
        branch: &str,
    ) -> Result<Option<String>, ApiError> {
        if let Some(err) = self.take_refusal("read_branch") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("read_branch") {
            return Err(err);
        }
        if let Some(err) = self.take_later("read_branch") {
            return Err(err);
        }
        Ok(self.branch_head(repository, branch))
    }

    fn write_ref(
        &mut self,
        repository: &RepositoryRef,
        branch: &str,
        new_head: &str,
        expected_prior: Option<&str>,
    ) -> Result<String, ApiError> {
        if let Some(err) = self.take_refusal("write_ref") {
            return Err(err);
        }
        let actual = self.branch_head(repository, branch);
        if actual.as_deref() != expected_prior {
            // The exact prior-ref guard refuses before any effect —
            // the protocol precondition a live push enforces.
            return Err(ApiError::Refused {
                reason: "stale_head".into(),
            });
        }
        // The write moves the ref only — it never records a
        // `new_head → prior` ancestry edge: under the lease-only
        // policy the produced head need not descend, so the remote's
        // commit ancestry stays test-declared fact, never implied by
        // the push.
        self.note_object(repository, new_head);
        self.branches.insert(
            (repository.to_string(), branch.to_string()),
            new_head.to_string(),
        );
        // GitHub keeps every open pull request on its source branch's
        // current head: pushing the branch moves the pull's head too.
        for ((repo, _), pull) in self.pulls.iter_mut() {
            if *repo == repository.to_string() && pull.source_branch == branch {
                pull.head_sha = new_head.to_string();
            }
        }
        self.writes
            .push(format!("push_ref:{repository}:{new_head}"));
        if let Some(err) = self.take_lost("write_ref") {
            return Err(err);
        }
        Ok(new_head.to_string())
    }

    fn read_pull(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<RemotePull, ApiError> {
        self.pull_reads += 1;
        if let Some(err) = self.take_refusal("read_pull") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("read_pull") {
            return Err(err);
        }
        self.pulls
            .get(&Self::pull_key(repository, change_id))
            .map(|p| p.remote())
            .ok_or_else(|| ApiError::Refused {
                reason: "pull request not found".into(),
            })
    }

    fn open_pull(
        &mut self,
        repository: &RepositoryRef,
        source_branch: &str,
        target_branch: &str,
        title: &str,
        body: &str,
    ) -> Result<RemotePull, ApiError> {
        if let Some(err) = self.take_refusal("open_pull") {
            return Err(err);
        }
        let head_sha =
            self.branch_head(repository, source_branch)
                .ok_or_else(|| ApiError::Refused {
                    reason: "source branch not found".into(),
                })?;
        self.next_pull += 1;
        let id = format!("pr-{}", self.next_pull);
        let display_number = {
            let counter = self.next_number.entry(repository.to_string()).or_insert(0);
            *counter += 1;
            *counter
        };
        let record = PullRecord {
            id: id.clone(),
            display_number,
            head_sha,
            source_branch: source_branch.to_string(),
            target_branch: target_branch.to_string(),
            title: title.to_string(),
            body: body.to_string(),
            base_sha: self
                .branches
                .get(&(repository.to_string(), target_branch.to_string()))
                .cloned()
                .unwrap_or_default(),
            state: PullState::Open,
            merged: false,
            // `POST /pulls` omits `draft`, which GitHub creates
            // non-draft — mirror production; tests exercising the
            // mark_ready write path set draft explicitly.
            draft: false,
            mergeable: Some(true),
            mergeable_state: "clean".into(),
            ready_actor: None,
            ready_unattributable: false,
            conflicting_paths: vec![],
        };
        let remote = record.remote();
        self.pulls
            .insert((repository.to_string(), id.clone()), record);
        self.writes.push(format!("open_change:{repository}:{id}"));
        if let Some(err) = self.take_lost("open_pull") {
            return Err(err);
        }
        Ok(remote)
    }

    fn update_pull(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
        title: Option<&str>,
        body: Option<&str>,
    ) -> Result<RemotePull, ApiError> {
        if let Some(err) = self.take_refusal("update_pull") {
            return Err(err);
        }
        let key = Self::pull_key(repository, change_id);
        let Some(pull) = self.pulls.get_mut(&key) else {
            return Err(ApiError::Refused {
                reason: "pull request not found".into(),
            });
        };
        if let Some(title) = title {
            pull.title = title.to_string();
        }
        if let Some(body) = body {
            pull.body = body.to_string();
        }
        let remote = pull.remote();
        self.writes
            .push(format!("update_change:{repository}:{change_id}"));
        if let Some(err) = self.take_lost("update_pull") {
            return Err(err);
        }
        Ok(remote)
    }

    fn comment_on_pull(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
        marker: &str,
        body: &str,
    ) -> Result<RemoteComment, ApiError> {
        if let Some(err) = self.take_refusal("comment_on_pull") {
            return Err(err);
        }
        let key = Self::pull_key(repository, change_id);
        if !self.pulls.contains_key(&key) {
            return Err(ApiError::Refused {
                reason: "pull request not found".into(),
            });
        }
        self.next_comment += 1;
        let comment = RemoteComment {
            comment_id: format!("c-{}", self.next_comment),
            body: body.to_string(),
            author: self
                .active_credential
                .as_ref()
                .and_then(|credential| self.credential_seats.get(credential.expose()))
                .map(|actor| actor.actor.as_str().to_string())
                .or_else(|| self.viewer_login.clone())
                .unwrap_or_default(),
            marker: marker.to_string(),
        };
        self.comments.push((
            repository.to_string(),
            change_id.as_str().to_string(),
            comment.clone(),
        ));
        self.writes
            .push(format!("post_comment:{repository}:{change_id}"));
        if let Some(err) = self.take_lost("comment_on_pull") {
            return Err(err);
        }
        Ok(comment)
    }

    fn issue_comments(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<Vec<RemoteIssueComment>, ApiError> {
        if let Some(err) = self.take_refusal("issue_comments") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("issue_comments") {
            return Err(err);
        }
        Ok(self
            .comments
            .iter()
            .filter(|(repo, change, _)| {
                repo == &repository.to_string() && change == change_id.as_str()
            })
            .map(|(_, _, comment)| RemoteIssueComment {
                comment_id: comment.comment_id.clone(),
                body: comment.body.clone(),
                author: comment.author.clone(),
            })
            .collect())
    }

    fn find_comment(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
        marker: &str,
        author: Option<&str>,
    ) -> Result<Option<RemoteComment>, ApiError> {
        if let Some(err) = self.take_refusal("find_comment") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("find_comment") {
            return Err(err);
        }
        Ok(self
            .comments
            .iter()
            .find(|(repo, change, comment)| {
                repo == &repository.to_string()
                    && change == change_id.as_str()
                    && comment.marker == marker
                    && author.is_none_or(|a| comment.author == a)
            })
            .map(|(_, _, comment)| comment.clone()))
    }

    fn update_comment(
        &mut self,
        repository: &RepositoryRef,
        comment_id: &str,
        marker: &str,
        body: &str,
    ) -> Result<RemoteComment, ApiError> {
        if let Some(err) = self.take_refusal("update_comment") {
            return Err(err);
        }
        let Some((_, _, comment)) = self
            .comments
            .iter_mut()
            .find(|(_, _, comment)| comment.comment_id == comment_id)
        else {
            return Err(ApiError::Refused {
                reason: "comment not found".into(),
            });
        };
        comment.body = body.to_string();
        comment.marker = marker.to_string();
        let updated = comment.clone();
        self.writes
            .push(format!("upsert_comment:{repository}:{comment_id}"));
        if let Some(err) = self.take_lost("update_comment") {
            return Err(err);
        }
        Ok(updated)
    }

    fn list_open_pulls_on_base(
        &mut self,
        repository: &RepositoryRef,
        target_branch: &str,
    ) -> Result<Vec<RemotePull>, ApiError> {
        if let Some(err) = self.take_refusal("list_open_pulls_on_base") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("list_open_pulls_on_base") {
            return Err(err);
        }
        Ok(self
            .pulls
            .iter()
            .filter(|((repo, _), pull)| {
                repo == &repository.to_string() && pull.target_branch == target_branch
            })
            .map(|(_, pull)| pull.remote())
            .filter(|pull| !pull.merged)
            .collect())
    }

    fn list_open_pull_requests(
        &mut self,
        repository: &RepositoryRef,
    ) -> Result<Vec<RemotePull>, ApiError> {
        if let Some(err) = self.take_refusal("list_open_pull_requests") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("list_open_pull_requests") {
            return Err(err);
        }
        Ok(self
            .pulls
            .iter()
            .filter(|((repo, _), pull)| {
                repo == &repository.to_string() && pull.state == PullState::Open && !pull.merged
            })
            .map(|(_, pull)| pull.remote())
            .collect())
    }

    fn list_pulls_on_branch(
        &mut self,
        repository: &RepositoryRef,
        source_branch: &str,
        head_sha: Option<&str>,
    ) -> Result<Vec<RemotePull>, ApiError> {
        if let Some(err) = self.take_refusal("list_pulls_on_branch") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("list_pulls_on_branch") {
            return Err(err);
        }
        let repository = repository.to_string();
        Ok(self
            .pulls
            .iter()
            .filter(|((repo, _), pull)| {
                *repo == repository
                    && pull.source_branch == source_branch
                    && head_sha.is_none_or(|sha| pull.head_sha == sha)
            })
            .map(|(_, pull)| pull.remote())
            .collect())
    }

    fn check_runs(
        &mut self,
        repository: &RepositoryRef,
        head_sha: &str,
    ) -> Result<Vec<RemoteCheckRun>, ApiError> {
        if let Some(err) = self.take_lost("check_runs") {
            return Err(err);
        }
        let repository = repository.to_string();
        Ok(self
            .checks
            .iter()
            .filter(|(repo, run)| repo == &repository && run.head_sha == head_sha)
            .map(|(_, run)| run.clone())
            .collect())
    }

    fn reviews(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<Vec<RemoteReview>, ApiError> {
        if let Some(err) = self.take_refusal("reviews") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("reviews") {
            return Err(err);
        }
        Ok(self
            .reviews
            .get(&Self::pull_key(repository, change_id))
            .cloned()
            .unwrap_or_default())
    }

    fn review_findings(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<Vec<RemoteReviewFinding>, ApiError> {
        if let Some(err) = self.take_refusal("review_findings") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("review_findings") {
            return Err(err);
        }
        let repository = repository.to_string();
        Ok(self
            .findings
            .iter()
            .filter(|(repo, change, _)| *repo == repository && change == change_id.as_str())
            .map(|(_, _, finding)| finding.clone())
            .collect())
    }

    fn publish_review(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
        head: &str,
        body: &str,
        comments: &[workloop_core::publication::InlineReviewComment],
    ) -> Result<RemoteReview, ApiError> {
        if let Some(err) = self.take_later("publish_review") {
            return Err(err);
        }
        let key = Self::pull_key(repository, change_id);
        if let Some(err) = self.take_refusal("publish_review") {
            if let Some(new_head) = self.move_head_after_publish_refusal.take()
                && let Some(pull) = self.pulls.get_mut(&key)
            {
                pull.head_sha = new_head;
            }
            return Err(err);
        }
        if !self.pulls.contains_key(&key) {
            return Err(ApiError::Refused {
                reason: "pull request not found".into(),
            });
        }
        self.next_review += 1;
        let author = self.write_login().unwrap_or_default();
        let stored = RemoteReview {
            review_id: format!("rv-{}", self.next_review),
            // The remote binds the review to the revision it was
            // posted against — the `commit_id` the caller passed.
            commit_sha: head.to_string(),
            author: author.clone(),
            body: body.to_string(),
            changes_requested: false,
        };
        self.review_comments
            .insert(stored.review_id.clone(), comments.to_vec());
        let observed = self
            .tamper_next_published_review_comments
            .take()
            .unwrap_or_else(|| comments.to_vec());
        for (index, comment) in observed.iter().enumerate() {
            self.findings.push((
                repository.to_string(),
                change_id.to_string(),
                RemoteReviewFinding {
                    finding_id: format!("rf-{}-{}", stored.review_id, index + 1),
                    review_id: stored.review_id.clone(),
                    commit_sha: head.to_string(),
                    path: Some(comment.path.clone()),
                    line: Some(comment.line),
                    is_reply: false,
                    body: comment.body.clone(),
                },
            ));
        }
        self.reviews.entry(key).or_default().push(stored.clone());
        self.writes
            .push(format!("publish_review_feedback:{repository}:{change_id}"));
        if let Some(err) = self.take_lost("publish_review") {
            return Err(err);
        }
        let response = RemoteReview {
            body: self
                .write_body_override
                .clone()
                .unwrap_or_else(|| stored.body.clone()),
            author: match &self.write_author_override {
                Some(login) => login.clone(),
                None => author,
            },
            ..stored
        };
        Ok(response)
    }

    fn review_threads(
        &mut self,
        _repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<Vec<RemoteReviewThread>, ApiError> {
        if let Some(err) = self.take_refusal("review_threads") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("review_threads") {
            return Err(err);
        }
        Ok(self
            .threads
            .values()
            .filter(|thread| thread.change_id == change_id.as_str())
            .cloned()
            .collect())
    }

    fn compare_files(
        &mut self,
        repository: &RepositoryRef,
        from_head: &str,
        to_head: &str,
    ) -> Result<Vec<workloop_core::publication::ReviewDiffFile>, ApiError> {
        if let Some(err) = self.take_refusal("compare_files") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("compare_files") {
            return Err(err);
        }
        Ok(self
            .compare_files
            .get(&format!("{repository}|{from_head}|{to_head}"))
            .cloned()
            .unwrap_or_default())
    }

    fn read_thread(
        &mut self,
        _repository: &RepositoryRef,
        thread_id: &str,
    ) -> Result<Option<RemoteReviewThread>, ApiError> {
        if let Some(err) = self.take_refusal("read_thread") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("read_thread") {
            return Err(err);
        }
        Ok(self.threads.get(thread_id).cloned())
    }

    fn reply_on_thread(
        &mut self,
        repository: &RepositoryRef,
        thread_id: &str,
        marker: &str,
        body: &str,
    ) -> Result<RemoteThreadComment, ApiError> {
        if let Some(err) = self.take_refusal("reply_on_thread") {
            return Err(err);
        }
        let author = self.write_login().unwrap_or_default();
        let Some(thread) = self.threads.get_mut(thread_id) else {
            return Err(ApiError::Refused {
                reason: "unknown thread".into(),
            });
        };
        self.next_reply += 1;
        let stored = RemoteThreadComment {
            reply_id: format!("rp-{}", self.next_reply),
            // The stored bytes carry the marker envelope — the same
            // shape the wire keeps, so the adapter's marker scan
            // reads what it would read live.
            body: format!("{body}\n\n<!-- {marker} -->"),
            author: author.clone(),
        };
        thread.comments.push(stored.clone());
        self.writes
            .push(format!("thread_reply:{repository}:{thread_id}"));
        if let Some(err) = self.take_lost("reply_on_thread") {
            return Err(err);
        }
        let response = RemoteThreadComment {
            body: self
                .write_body_override
                .clone()
                .unwrap_or_else(|| stored.body.clone()),
            author: match &self.write_author_override {
                Some(login) => login.clone(),
                None => author,
            },
            ..stored
        };
        Ok(response)
    }

    fn resolve_thread(
        &mut self,
        repository: &RepositoryRef,
        thread_id: &str,
    ) -> Result<(), ApiError> {
        if let Some(err) = self.take_refusal("resolve_thread") {
            return Err(err);
        }
        let login = self.write_login();
        let Some(thread) = self.threads.get_mut(thread_id) else {
            return Err(ApiError::Refused {
                reason: "unknown thread".into(),
            });
        };
        thread.resolved = true;
        thread.resolved_by = login;
        self.writes
            .push(format!("resolve_thread:{repository}:{thread_id}"));
        if let Some(err) = self.take_lost("resolve_thread") {
            return Err(err);
        }
        Ok(())
    }

    fn mark_pull_ready(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<(), ApiError> {
        if let Some(err) = self.take_refusal("mark_pull_ready") {
            return Err(err);
        }
        let key = Self::pull_key(repository, change_id);
        let login = self.write_login();
        let Some(pull) = self.pulls.get_mut(&key) else {
            return Err(ApiError::Refused {
                reason: "pull request not found".into(),
            });
        };
        pull.draft = false;
        pull.ready_unattributable = login.is_none();
        pull.ready_actor = login;
        self.writes
            .push(format!("mark_ready:{repository}:{change_id}"));
        if let Some(err) = self.take_lost("mark_pull_ready") {
            return Err(err);
        }
        Ok(())
    }

    fn pull_ready_actor(
        &mut self,
        repository: &RepositoryRef,
        change_id: &ChangeRequestId,
    ) -> Result<ReadyAttribution, ApiError> {
        if let Some(err) = self.take_refusal("pull_ready_actor") {
            return Err(err);
        }
        if let Some(err) = self.take_lost("pull_ready_actor") {
            return Err(err);
        }
        Ok(
            match self.pulls.get(&Self::pull_key(repository, change_id)) {
                Some(pull) if pull.ready_unattributable => ReadyAttribution::Unattributable,
                Some(pull) => match &pull.ready_actor {
                    Some(login) => ReadyAttribution::Actor(login.clone()),
                    None => ReadyAttribution::NoTransition,
                },
                None => ReadyAttribution::NoTransition,
            },
        )
    }

    fn read_issue(&mut self, issue: &IssueRef) -> Result<RemoteIssue, ApiError> {
        if let Some(err) = self.take_lost("read_issue") {
            return Err(err);
        }
        self.issue_read(issue).ok_or_else(|| ApiError::Refused {
            reason: "issue not found".into(),
        })
    }

    fn contains_revision(
        &mut self,
        repository: &RepositoryRef,
        ancestor: &str,
        descendant: &str,
    ) -> Result<bool, ApiError> {
        if let Some(err) = self.take_lost("contains_revision") {
            return Err(err);
        }
        let repository = repository.to_string();
        let mut current = descendant.to_string();
        // Bounded by the number of recorded objects — a cycle cannot
        // out-walk it.
        for _ in 0..=self.parents.len() {
            if current == ancestor {
                return Ok(true);
            }
            let Some(parent) = self
                .parents
                .get(&(repository.clone(), current.clone()))
                .filter(|p| !p.is_empty())
            else {
                return Ok(false);
            };
            current = parent.clone();
        }
        Ok(false)
    }
}
