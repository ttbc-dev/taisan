-- workloop v48 store: current-state tables enforcing structural
-- invariants, plus an append-only event_log carrying EventSequence.
-- `PRAGMA user_version = 48` marks the format; a stamped older file with
-- the complete recognized schema upgrades additively at open, while an
-- unversioned slice-0 database and a newer version are refused.
-- v7 added work_usage.last_progress_basis; v8 added the intake run and
-- candidate tables specified in docs/intake-identity-storage.md; v9
-- added the intake_settings admission record (#213); v10 added the
-- recovery_intents.retirement_generation column (#139); v11 added the
-- worker_request_bodies canonical v2 request-body record (docs/v0.3.md,
-- #256); v12 added the finding_occurrences.summary column (#264); v13
-- added the observations_execution evidence-lookup index; v14 added the
-- executor_bindings and executor_operations durable remote-binding
-- tables (#375, docs/executor-transport-contract.md); v15 added the
-- executor_collections durable remote-collection record (#376); v16
-- added work_usage.merge_check_services, the bounded per-pair service
-- cursor that replaced the merge-check observation record; v17 added
-- the invocation_requests.placement_binding column recording the
-- per-request executor placement bound at admission (#379); v18 added
-- the outbox_holds record (#516): why each held pending intent was not
-- attempted in the pass that last recorded it; v19 added the
-- artifact_handoffs.verification_placement column pinning the separate
-- verification placement and bound executor at handoff creation (#506);
-- v20 added the executor_reconcile durable reconciliation cursor (#378,
-- docs/executor-transport-contract.md §14); v21 added the review-arm
-- ledger — review_arms plus the review_arm_events per-event decision
-- and delivery-dedup log (#310, docs/review-arming.md); v22 added the
-- verification_runs durable supervisor-authorized remote-verification
-- record (#383, docs/executor-transport-contract.md §6); v23 added the
-- works.change_binding adoption record and the adopted_artifacts
-- per-head provenance rows (#382, docs/existing-pr-adoption.md); v24
-- added the review_coverage per-head coverage evidence and the
-- review_repository_service per-repository service stamp (#322,
-- docs/review-arming.md §6); v25 reshapes review_arms into the
-- producer-liveness gate's arm ledger, replaces review_arm_events with
-- the append-only review_arm_decisions log, adds the change_bindings
-- durable change→Work mapping, and adds works.provenance (#311); v26
-- adds the verification_baselines base-revision failure record (#693):
-- each work's declared argv set run once on the unmodified base tree,
-- keyed by (repository, base, environment, command set), so a later
-- work-verify failure can split introduced-by-change failures from
-- ones the base already exhibited — and the artifact_verify_envs
-- environment pin that joins an artifact's own verify environment to
-- the one baseline row allowed to classify its failures; v27 widens
-- review_coverage.class for the `declined` coverage class (#694); v28
-- drops the `REFERENCES artifact_handoffs` fence from
-- verification_results and verification_runs so an adopted_artifacts
-- row is a durable verification subject — the union cannot be a schema
-- foreign key, so the write path enforces it — and adds the
-- adopted_artifacts.verification_placement pin (#664,
-- docs/existing-pr-adoption.md); v29 adds the observations_fact_kind,
-- observations_change, and observations_work expression/column indexes
-- so per-pass scoped reads stop full-scanning the append-only log, and
-- the executor_reconcile.settled flag marking a terminal-adopted
-- request whose operation ledger a later pass never re-reads (#733);
-- v30 adds executions.paused_seconds_total, the durable per-Execution
-- pause accumulation the active-time runtime bound subtracts (#710);
-- v31 adds the executions.resume_note and
-- invocation_requests.resume_note operator-instruction columns (#704);
-- v32 adds work_usage.last_dispatch_unix_seconds, the durable stamp
-- anchoring the no-progress clock at the latest dispatch commit (#748);
-- v33 widens change_bindings.provenance for the `cli_adopted` tag (#599):
-- the CLI `adopt` acceptance commit's re-bind names its own write path
-- instead of sharing `adopted` with the review-arm gate's D2 adoption;
-- v34 releases parked live-marker `ineligible` refusals (issue claim
-- or change binding) persisted before the `transient` flag existed —
-- the ledger rows delete and their linked intake candidates repair to
-- `capacity_deferred` (#326); v35 adds the intake_pin_releases
-- append-only operator pin-release record (#789,
-- docs/intake-identity-storage.md); v36 adds the finding_decisions
-- append-only per-occurrence decision log review-finding
-- auto-disposition records on, and finding_occurrences.disposition —
-- the producer's recorded decidability claim (#787); v37 adds
-- work_usage.source_refresh_services, the bounded per-source service
-- cursor the source-refresh queue's least-recently-serviced ordering
-- reads (#809); v38 adds executions.stop_cause, the typed cause
-- recorded with a `fail` stop intent so writer-stop settlement names
-- the reason — not the mechanism — as the terminal code (#816); v39
-- adds the review_publications durable verdict-publication ledger and
-- the review_publication_decisions append-only log (#312,
-- docs/review-publication.md); v40 adds the review_signals durable
-- head-signal ledger and the review_signal_decisions append-only log
-- (#334, docs/review-signals.md); v41 adds
-- work_usage.change_poll_services and work_usage.poll_enqueues, the
-- bounded per-pair change-poll service cursor and never-serviced
-- arrival positions (#852); v42 adds
-- work_usage.human_wait_open_since_unix_seconds, the open anchor of
-- the execution-less wait a Work holds once its last nonterminal
-- Execution settled with no open arm able to mint a successor, and
-- work_usage.human_wait_seconds_at_first_dispatch, the recorded
-- human-wait baseline at the first-dispatch anchor (#831); v43 adds
-- executions.paused_waiting_reason, the Waiting lane reason a
-- source-gate repair pause interrupted so requeue admission restores
-- the pending verification/publication lane instead of minting a
-- default Coding Invocation (#892); v44 adds the review_publications
-- summary-body metadata columns (verdict_sha256, snapshot_id,
-- snapshot_sha256, category_counts, reconciled_counts) so the hermes
-- shadow-review summary body is derived from durable obligation fields
-- (#900); v45 adds work_usage.advisory_transport_retries_used, the
-- separate cumulative account for definite no-effect failures of
-- advisory/review-delivery host effects so they can never exhaust the
-- publication-gating transport retry bound (#911); v46 adds
-- works.terminal_intent, the durable Work-level operator terminal
-- intent so cancellation cannot be inferred away by a later-created
-- Execution, and works.terminal_intent_seq, the committed Command
-- sequence that recorded that intent — the durable `work_terminal`
-- Attention boundary (#910); v47 adds review_publications.inline_comments,
-- the JSON-rendered inline PR review comments for anchored verdict
-- findings (#904); v48 adds review_publications.lifecycle, the durable
-- cross-round verified-fixed finding/thread lifecycle plan (#936).

CREATE TABLE IF NOT EXISTS store_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS id_counters (
    prefix TEXT PRIMARY KEY,
    next INTEGER NOT NULL
);

-- Append-only; seq is the global EventSequence (queue order, snapshot
-- as_of, resume position). alloc_seq inserts a 'tick' row; each applied
-- effect appends a row too, so positions interleave but stay monotonic —
-- except release_slot and the transition-bound claim_free_slot, which
-- are recorded exactly when they mutate the table (the log records the
-- mutation, not the attempt).
CREATE TABLE IF NOT EXISTS event_log (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS works (
    id TEXT PRIMARY KEY,
    version INTEGER NOT NULL,
    binding TEXT NOT NULL,
    spec INTEGER NOT NULL,
    approved_spec INTEGER NOT NULL,
    source_gate TEXT NOT NULL,
    policy TEXT NOT NULL,
    -- 'lane' (submitted, produces host writes) or 'adopted' (review-only,
    -- minted by the review-arm gate for an unowned change, #311/D2).
    provenance TEXT NOT NULL DEFAULT 'lane'
        CHECK (provenance IN ('lane','adopted')),
    created_seq INTEGER NOT NULL,
    -- The immutable adoption record (#382): JSON ChangeBinding set only
    -- by `adopt`, null on every submitted Work and on pre-v23 rows.
    change_binding TEXT,
    -- Durable Work-level terminal intent (`cancelled`); null until an
    -- operator cancel or a migrated cancelled Work. A later Execution
    -- row can never clear it (#910).
    terminal_intent TEXT,
    -- The committed Command sequence that recorded `terminal_intent`
    -- (the Work's `work_terminal` Attention boundary, #910).
    terminal_intent_seq INTEGER
);

-- Immutable spec snapshots; existing rows are never mutated.
CREATE TABLE IF NOT EXISTS specs (
    work_id TEXT NOT NULL REFERENCES works(id),
    revision INTEGER NOT NULL,
    payload TEXT NOT NULL,
    digest TEXT NOT NULL,
    approved_by TEXT NOT NULL,
    recorded_seq INTEGER NOT NULL,
    PRIMARY KEY (work_id, revision)
);

-- Immutable source membership recorded at acceptance.
CREATE TABLE IF NOT EXISTS work_issue_refs (
    work_id TEXT NOT NULL REFERENCES works(id),
    issue_key TEXT NOT NULL,
    issue TEXT NOT NULL,
    PRIMARY KEY (work_id, issue_key)
);

-- Active claims; a paused or terminal Work holds none.
CREATE TABLE IF NOT EXISTS issue_claims (
    issue_key TEXT PRIMARY KEY,
    issue TEXT NOT NULL,
    work_id TEXT NOT NULL REFERENCES works(id)
);

-- Durable Work-wide usage accounting.
CREATE TABLE IF NOT EXISTS work_usage (
    work_id TEXT PRIMARY KEY REFERENCES works(id),
    fix_invocations_used INTEGER NOT NULL DEFAULT 0,
    transport_retries_used INTEGER NOT NULL DEFAULT 0,
    advisory_transport_retries_used INTEGER NOT NULL DEFAULT 0,
    equivalent_failure_streak INTEGER NOT NULL DEFAULT 0,
    equivalent_signature TEXT,
    -- Retired slot (#817): consumed automatic seconds are derived at
    -- read time from first_dispatch/human_wait below — nothing reads
    -- or writes this column. Kept so existing stores stay format-
    -- compatible; reads must use the derivation, never this value.
    -- Dropping the column outright is a store-format decision needing
    -- its own user_version consideration, not an additive change.
    automatic_seconds_used INTEGER NOT NULL DEFAULT 0,
    first_dispatch_unix_seconds INTEGER,
    -- The latest invocation-request admission; the no-progress clock
    -- re-anchors at each mint (#748). Null on rows written before the
    -- column existed — the derivation then anchors as it did before.
    last_dispatch_unix_seconds INTEGER,
    last_progress_unix_seconds INTEGER,
    human_wait_seconds_total INTEGER NOT NULL DEFAULT 0,
    -- The open execution-less wait's anchor (#831): set while the Work
    -- holds no nonterminal Execution and no open arm could mint one —
    -- the span is human-decision waiting the automatic-time derivation
    -- charges, folded into human_wait_seconds_total at the next mint.
    -- Null on rows written before the column existed.
    human_wait_open_since_unix_seconds INTEGER,
    -- human_wait_seconds_total at the first-dispatch anchor (#831):
    -- the automatic window starts at dispatch, so waiting recorded
    -- before it is never subtracted from it. Null on rows written
    -- before the column existed — the baseline then reads 0 and the
    -- pre-#831 derivation is preserved (no retroactive correction).
    human_wait_seconds_at_first_dispatch INTEGER,
    last_progress_basis TEXT,
    merge_check_services TEXT,
    -- Bounded per-source "last serviced" records ordering the
    -- source-refresh queue least-recently-serviced (#809) — the same
    -- shape merge_check_services gives the merge-detection queues.
    source_refresh_services TEXT,
    -- Bounded per-pair "last serviced" records ordering the
    -- change-pair queue least-recently-serviced (#852).
    change_poll_services TEXT,
    -- Arrival positions for never-serviced poll targets (#852).
    poll_enqueues TEXT
);

CREATE TABLE IF NOT EXISTS executions (
    id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL REFERENCES works(id),
    ordinal INTEGER NOT NULL,
    state TEXT NOT NULL,
    waiting_reason TEXT,
    desired_action TEXT,
    -- The typed cause recorded with a `fail` stop intent (#816),
    -- carried through writer-stop settlement to the terminal code;
    -- null on rows written before the column existed and on intents
    -- recorded without a named cause — their settle keeps `stopped`.
    stop_cause TEXT,
    terminal_code TEXT,
    pause_reason TEXT,
    repair_prerequisites TEXT NOT NULL DEFAULT '[]',
    outcome TEXT,
    enqueued_seq INTEGER NOT NULL,
    allowed_effects TEXT NOT NULL,
    input TEXT NOT NULL,
    budget TEXT NOT NULL,
    invocations_used INTEGER NOT NULL DEFAULT 0,
    review_rounds_used INTEGER NOT NULL DEFAULT 0,
    started_seq INTEGER,
    started_unix_seconds INTEGER,
    recovery_attempts_used INTEGER NOT NULL DEFAULT 0,
    recovery_deadline_unix_seconds INTEGER,
    uncertain_since_unix_seconds INTEGER,
    paused_since_unix_seconds INTEGER,
    -- Completed pause spans folded in at each paused->queued exit; the
    -- active-time runtime bound subtracts this plus the open span (#710).
    paused_seconds_total INTEGER NOT NULL DEFAULT 0,
    next_role TEXT,
    -- The operator `resume --note` instruction recorded on this
    -- Execution (#704), consumed one-shot by the next Coding/Fix
    -- request mint; null on rows written before the field existed.
    resume_note TEXT,
    -- The Waiting lane reason a source-gate repair pause interrupted
    -- (#892), restored on requeue instead of minting a default Coding
    -- Invocation; null outside that continuation.
    paused_waiting_reason TEXT,
    UNIQUE (work_id, ordinal)
);

-- At most one nonterminal Execution per Work.
CREATE UNIQUE INDEX IF NOT EXISTS one_nonterminal_per_work
    ON executions (work_id)
    WHERE state NOT IN ('succeeded', 'failed', 'cancelled');

CREATE TABLE IF NOT EXISTS invocations (
    id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    execution_id TEXT NOT NULL REFERENCES executions(id),
    role TEXT NOT NULL,
    state TEXT NOT NULL,
    process_identity TEXT,
    -- Write-capable descendants recorded while the leader was alive;
    -- every recorded identity must inspect stopped before an exit fact.
    descendants TEXT NOT NULL DEFAULT '[]',
    required_artifacts TEXT NOT NULL,
    evidence_refs TEXT NOT NULL
);

-- At most one unresolved writer per Execution.
CREATE UNIQUE INDEX IF NOT EXISTS one_unresolved_writer
    ON invocations (execution_id)
    WHERE state IN ('prepared', 'running', 'unknown');

-- `consumed` flips to 1 when the store records the Invocation for this
-- request (Effect::MarkRequestConsumed); `pending_requests` reads it.
CREATE TABLE IF NOT EXISTS invocation_requests (
    request_id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL,
    execution_id TEXT NOT NULL REFERENCES executions(id),
    role TEXT NOT NULL,
    spec_revision INTEGER NOT NULL,
    payload TEXT NOT NULL,
    -- The Worker adapter binding captured before the first launch;
    -- null until the supervisor selects the adapter for this request.
    adapter_binding TEXT,
    -- The immutable executor-placement binding recorded at admission
    -- (#379); null only on rows written before placement existed.
    placement_binding TEXT,
    -- The operator resume note this mint consumed (#704); the wire
    -- body builder appends it to task.constraints as the trailing
    -- marked entry. Null on rows written before the field existed.
    resume_note TEXT,
    consumed INTEGER NOT NULL DEFAULT 0
);

-- Durable Command decisions; the canonical payload bytes are stored
-- verbatim so replay compares bytes, and the digest detects a reused
-- key carrying a different payload.
CREATE TABLE IF NOT EXISTS commands (
    origin TEXT NOT NULL,
    actor_kind TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    payload_digest TEXT NOT NULL,
    canonical_payload BLOB NOT NULL,
    command_id TEXT NOT NULL UNIQUE,
    decision TEXT NOT NULL,
    seq INTEGER NOT NULL,
    UNIQUE (origin, actor_kind, actor_id, idempotency_key)
);

CREATE TABLE IF NOT EXISTS resource_reservations (
    resource_key TEXT PRIMARY KEY,
    resource TEXT NOT NULL,
    holder TEXT NOT NULL,
    expires_at_unix_seconds INTEGER
);

-- Fixed N rows seeded at open; a holder claims a free row atomically.
CREATE TABLE IF NOT EXISTS capacity_slots (
    slot_id INTEGER PRIMARY KEY,
    execution_id TEXT UNIQUE
);

CREATE TABLE IF NOT EXISTS observations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    delivery_scope TEXT,
    delivery_host TEXT,
    delivery_source TEXT,
    delivery_event_id TEXT,
    subject_work_id TEXT,
    subject_execution_id TEXT,
    fact TEXT NOT NULL,
    observed_unix_seconds INTEGER NOT NULL
);

-- Dedupe keyed on delivery identity; rows without one never dedupe.
CREATE UNIQUE INDEX IF NOT EXISTS observations_dedupe
    ON observations (delivery_scope, delivery_host, delivery_source,
                     delivery_event_id)
    WHERE delivery_event_id IS NOT NULL;

-- Per-Execution evidence history (process, artifacts, reports) is read
-- in durable order on every supervisor pass and by the deferred-report
-- retry; keep that lookup from scanning the whole append-only log.
CREATE INDEX IF NOT EXISTS observations_execution
    ON observations (subject_execution_id);

-- The Work-scoped half of `observations_for_work` (#733): without a
-- key on `subject_work_id` the OR-ed read degrades to a full-log scan
-- inside per-item pass loops.
CREATE INDEX IF NOT EXISTS observations_work
    ON observations (subject_work_id);

-- Kind-scoped reads (capability reports, host reads, branch states)
-- filter the serialized `$.kind` tag; key the tag so they read only
-- matching rows in durable order instead of deserializing the whole
-- log (#733).
CREATE INDEX IF NOT EXISTS observations_fact_kind
    ON observations (json_extract(fact,'$.kind'), id);

-- Change-scoped reads bind on the recorded (repository,
-- change_request) in whichever slot the fact carries it — `$.change`
-- (change_head, check, merge_check, change_merged, change_closed),
-- `$.subject.change` (a host_read of a pr/check/review subject), or
-- `$.target.change` (mergeability, review, assessment). An applied
-- host_action_result carries it inside `$.effects[].change` instead
-- and is matched through observations_fact_kind (json_each cannot be
-- an expression-index key). The host half stays out of the key: rows
-- written before host-instance unification carry raw endpoint
-- spellings only the canonicalized Rust comparison can match (#733).
CREATE INDEX IF NOT EXISTS observations_change
    ON observations (
        COALESCE(
            json_extract(fact,'$.change.repository.repository'),
            json_extract(fact,'$.subject.change.repository.repository'),
            json_extract(fact,'$.target.change.repository.repository')),
        COALESCE(
            json_extract(fact,'$.change.change_request'),
            json_extract(fact,'$.subject.change.change_request'),
            json_extract(fact,'$.target.change.change_request')),
        id);

-- Why each held pending outbox intent stayed unattempted in the pass
-- that last recorded it (skipped / credential_blocked / deferred),
-- keyed by intent: `since_seq` marks the first recorded hold and
-- `last_seen_seq` the most recent re-record, so a starving intent is
-- one continuously aged row rather than a log per pass. A settle or a
-- real attempt deletes the row — holds describe live intent state,
-- never history.
CREATE TABLE IF NOT EXISTS outbox_holds (
    action_id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN
        ('skipped', 'credential_blocked', 'deferred')),
    reason TEXT NOT NULL,
    since_seq INTEGER NOT NULL,
    last_seen_seq INTEGER NOT NULL
);

-- Recorded host write intents; `pending`/`unknown` are outstanding
-- effects a terminal state must not silently drain.
CREATE TABLE IF NOT EXISTS host_action_intents (
    action_id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL,
    host TEXT NOT NULL,
    repository TEXT NOT NULL,
    role TEXT NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    payload_digest TEXT NOT NULL,
    status TEXT NOT NULL,
    authenticated_actor TEXT,
    effects TEXT NOT NULL DEFAULT '[]',
    created_seq INTEGER NOT NULL
);

-- Immutable review rounds; a changed occurrence set installs a new row.
CREATE TABLE IF NOT EXISTS review_rounds (
    id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL REFERENCES works(id),
    target TEXT NOT NULL,
    source TEXT NOT NULL,
    source_revision TEXT,
    completeness TEXT NOT NULL,
    set_digest TEXT NOT NULL,
    generation INTEGER NOT NULL,
    seq INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS finding_occurrences (
    id TEXT PRIMARY KEY,
    round_id TEXT NOT NULL REFERENCES review_rounds(id),
    source_key TEXT NOT NULL,
    content_digest TEXT,
    severity TEXT,
    position TEXT,
    thread_id TEXT,
    summary TEXT,
    -- The producer's recorded decidability claim (#787):
    -- 'finding'|'inconclusive', or NULL for sources that never mark one.
    disposition TEXT
);

-- One immutable exact-set judgment per sealed round.
CREATE TABLE IF NOT EXISTS round_judgments (
    id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL,
    round_id TEXT NOT NULL UNIQUE REFERENCES review_rounds(id),
    set_digest TEXT NOT NULL,
    decisions TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    seq INTEGER NOT NULL
);

-- Append-only per-occurrence decision records for a sealed round
-- (#787): the lane's machine-disposition of a producer-decidable
-- occurrence and every decision a `judge-findings` submission records.
-- A re-decision appends a newer row — the latest row per occurrence
-- resolves the effective disposition.
CREATE TABLE IF NOT EXISTS finding_decisions (
    id TEXT PRIMARY KEY,
    round_id TEXT NOT NULL REFERENCES review_rounds(id),
    occurrence_id TEXT NOT NULL REFERENCES finding_occurrences(id),
    choice TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    rationale TEXT,
    seq INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS stop_intents (
    invocation_id TEXT PRIMARY KEY,
    identities TEXT NOT NULL,
    recorded_seq INTEGER NOT NULL
);

-- Durable artifact handoff (worker-protocol): export_started → bundle →
-- quarantine import → ref → acknowledged. `state` drives crash recovery;
-- `attempt` counts recovery attempts against the artifact-recovery bound.
CREATE TABLE IF NOT EXISTS artifact_handoffs (
    artifact_id TEXT PRIMARY KEY,
    invocation_id TEXT NOT NULL REFERENCES invocations(id),
    request_id TEXT NOT NULL,
    work_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    base TEXT NOT NULL,
    produced TEXT,
    manifest_digest TEXT,
    state TEXT NOT NULL,
    invalid_reason TEXT,
    attempt INTEGER NOT NULL,
    -- The verification placement pinned when the row was created:
    -- target plus bound executor, JSON-encoded. Null on a row written
    -- before the pin existed; the first verification pass backfills it.
    verification_placement TEXT,
    recorded_seq INTEGER NOT NULL
);

-- The coordinator-recorded provenance row for one adopted change head
-- (#382): review/fix dispatch binds it in place of an
-- artifact_handoffs row, which an externally produced head can never
-- carry. One row per observed head, minted inside the dispatch
-- transaction; `artifact_id` is `adopted/<work_id>/<produced>` so it can
-- never collide with a real handoff id. Since #664 the row is also the
-- durable verification subject: `verification_results` and
-- `verification_runs` name it, and `verification_placement` carries the
-- same immutable placement pin the handoff row's column carries.
CREATE TABLE IF NOT EXISTS adopted_artifacts (
    artifact_id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL REFERENCES works(id),
    produced TEXT NOT NULL,
    base TEXT NOT NULL,
    manifest_digest TEXT NOT NULL,
    -- The verification placement pinned on the first verification pass:
    -- target plus bound executor, JSON-encoded. Null while unpinned.
    verification_placement TEXT,
    recorded_seq INTEGER NOT NULL
);

-- One bounded result per declared verification argv on a verified
-- artifact; each argv runs on an independent clean worktree of the
-- exact produced commit. `artifact_id` names an `artifact_handoffs`
-- row or an `adopted_artifacts` row (#664) — the union cannot be a
-- schema foreign key, so the write path enforces it instead.
CREATE TABLE IF NOT EXISTS verification_results (
    id TEXT PRIMARY KEY,
    artifact_id TEXT NOT NULL,
    requirement TEXT NOT NULL,
    argv TEXT NOT NULL,
    produced TEXT NOT NULL,
    environment_digest TEXT NOT NULL,
    result TEXT NOT NULL,
    output TEXT NOT NULL,
    recorded_seq INTEGER NOT NULL,
    UNIQUE (artifact_id, requirement)
);

CREATE TABLE IF NOT EXISTS deferrals (
    execution_id TEXT PRIMARY KEY,
    reason TEXT NOT NULL,
    diagnostic TEXT NOT NULL,
    since_seq INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS attention_acks (
    work_id TEXT NOT NULL,
    attention_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    PRIMARY KEY (work_id, attention_id, actor_id)
);

-- Immutable failure/recovery decision records.
CREATE TABLE IF NOT EXISTS recovery_decisions (
    id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL,
    execution_id TEXT,
    classification TEXT NOT NULL,
    signature TEXT,
    prerequisites TEXT NOT NULL,
    detail TEXT NOT NULL,
    usage_after TEXT NOT NULL,
    seq INTEGER NOT NULL
);

-- Single-flight run lease: at most one loop driver per installation.
-- The recorded owner identity (pid + opaque start-time verifier) lets a
-- contender re-inspect the holder: a live owner is never displaced, a
-- provably gone owner's lease is reclaimed, and an unreadable inspection
-- fails closed. Ordinary Commands and Queries never touch this row.
CREATE TABLE IF NOT EXISTS run_lease (
    lease_key TEXT PRIMARY KEY,
    owner_pid INTEGER NOT NULL,
    owner_started_at TEXT NOT NULL,
    owner_nonce TEXT NOT NULL,
    acquired_unix_seconds INTEGER NOT NULL
);

-- Durable recovery intents: (pending | consumed | retired), scheduled
-- in the deciding transaction and fired exactly once by the loop's
-- recovery-scheduling phase. `generation` pins retirement to the
-- evidence generation that invalidated the intent; the retirement
-- records that generation and may never predate the row's own.
CREATE TABLE IF NOT EXISTS recovery_intents (
    intent_id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL,
    execution_id TEXT,
    kind TEXT NOT NULL,
    due_at_unix_seconds INTEGER NOT NULL,
    generation INTEGER NOT NULL DEFAULT 1,
    evidence_basis TEXT NOT NULL DEFAULT '',
    state TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'consumed', 'retired')),
    retirement_reason TEXT,
    retirement_generation INTEGER,
    scheduled_seq INTEGER NOT NULL
);

-- Managed body catalog: durable metadata rows only; the body itself is
-- the file at `path`. `reclaiming` -> `reclaimed` is the two-phase
-- deletion protocol; `eligible_after_unix_seconds` is NULL while a body
-- is unattributed and is never sweep-eligible. `pin_state` is the
-- catalogue's explicit protective-dependency summary; any value other
-- than `none` is a pin. `registered_unix_seconds` is the body's
-- `created_at` for age eligibility.
CREATE TABLE IF NOT EXISTS body_catalog (
    body_id TEXT PRIMARY KEY,
    category TEXT NOT NULL,
    path TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    registered_unix_seconds INTEGER NOT NULL,
    eligible_after_unix_seconds INTEGER,
    pinned INTEGER NOT NULL DEFAULT 0,
    pin_state TEXT NOT NULL DEFAULT 'none'
        CHECK (pin_state IN
               ('none', 'active', 'paused', 'recovering', 'unknown-effect')),
    state TEXT NOT NULL DEFAULT 'present'
        CHECK (state IN ('present', 'reclaiming', 'reclaimed')),
    reclaim_reason TEXT,
    delete_failures INTEGER NOT NULL DEFAULT 0,
    reclaimed_unix_seconds INTEGER
);

-- Protective-dependency pin rows: one row per live dependency, so a
-- body stays pinned while ANY row exists and discharging one
-- dependency deletes only its own row. `body_catalog.pinned` is the
-- materialized EXISTS of this table, updated in the same transaction
-- as every ledger write.
CREATE TABLE IF NOT EXISTS body_pins (
    body_id TEXT NOT NULL REFERENCES body_catalog(body_id),
    dependency TEXT NOT NULL,
    PRIMARY KEY (body_id, dependency)
);

-- The durable WorkerRequest export for one Invocation (U4.2): written
-- before any process is launched; `state` flips to 'bound' in the same
-- commit that records the running Invocation's identity. An 'exported'
-- row whose Invocation never launched is the crash window
-- reconciliation tolerates — never a stop proof, never a release.
CREATE TABLE IF NOT EXISTS worker_request_exports (
    invocation_id TEXT PRIMARY KEY REFERENCES invocations(id),
    request_id TEXT NOT NULL UNIQUE,
    profile_id TEXT NOT NULL,
    workspace_root TEXT NOT NULL,
    digest TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'exported'
        CHECK (state IN ('exported', 'bound')),
    process_identity TEXT
);

-- The canonical executable request body for one durable dispatch
-- request (`taisan.worker.request/2`, docs/v0.3.md): written in the
-- commit that binds the request before launch, and replayed verbatim —
-- a restart re-reads the recorded bytes, it never reconstructs the
-- request from mutable live configuration. `format_version` is the
-- recorded wire format: a request row with no body row is a legacy v1
-- dispatch and is never silently made executable under v2. The
-- primary key makes a second insert for the same request conflict;
-- equal bytes read as a replay, different bytes are refused.
CREATE TABLE IF NOT EXISTS worker_request_bodies (
    request_id TEXT PRIMARY KEY REFERENCES invocation_requests(request_id),
    format_version TEXT NOT NULL,
    canonical_body BLOB NOT NULL,
    body_digest TEXT NOT NULL
);

-- The immutable executor endpoint binding for one remote request
-- (`docs/executor-transport-contract.md` §2): endpoint identity and
-- incarnation, selected protocol version, capability-set digest,
-- launch-configuration digest, request digest, and transfer limits —
-- all inside the canonical `binding_body`, recorded before the first
-- remote operation is sent. Re-recording identical content is a
-- replay; different content conflicts — a bound request is never
-- silently migrated to another endpoint, incarnation, payload, or
-- launch configuration.
CREATE TABLE IF NOT EXISTS executor_bindings (
    request_id TEXT PRIMARY KEY REFERENCES invocation_requests(request_id),
    binding_body BLOB NOT NULL,
    binding_digest TEXT NOT NULL
);

-- The coordinator-side durable operation ledger (`docs/executor-
-- transport-contract.md` §4): each command's full identity and
-- canonical bytes are committed before the operation is sent, keyed by
-- request and operation identity. Replay under byte-identical content
-- is idempotent; differing bytes conflict and perform no effect. The
-- receipt attaches to its recorded command — a receipt can never
-- precede the command it answers.
CREATE TABLE IF NOT EXISTS executor_operations (
    request_id TEXT NOT NULL REFERENCES executor_bindings(request_id),
    operation_id TEXT NOT NULL,
    operation_kind TEXT NOT NULL CHECK (operation_kind IN
        ('prepare', 'start', 'observe', 'request_stop', 'collect', 'acknowledge')),
    command_digest TEXT NOT NULL,
    command_body BLOB NOT NULL,
    receipt_body BLOB,
    receipt_digest TEXT,
    PRIMARY KEY (request_id, operation_id)
);

-- One start slot per request (`docs/executor-transport-contract.md`
-- §4): a second distinct start command for the same bound request
-- conflicts — the store never holds two durable start records.
CREATE UNIQUE INDEX IF NOT EXISTS executor_one_start
    ON executor_operations (request_id)
    WHERE operation_kind = 'start';

-- The durable remote-collection record (`docs/executor-transport-
-- contract.md` §6, #376): one bound request admits exactly one
-- collection identity — request_id is the key, and a record naming a
-- different collection_id, invocation, or collection digest for the
-- same request is a conflict, never an overwrite. `collection_body`
-- is the canonical validated record; `body_digest` re-checks it on
-- every read. State is monotonic — collecting → collected →
-- acknowledged, invalid terminal — with recorded_seq the
-- compare-and-set cursor the UpsertHandoff rows already use.
CREATE TABLE IF NOT EXISTS executor_collections (
    request_id TEXT PRIMARY KEY REFERENCES executor_bindings(request_id),
    invocation_id TEXT NOT NULL,
    collection_id TEXT NOT NULL,
    collection_digest TEXT NOT NULL,
    collection_body BLOB NOT NULL,
    body_digest TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN
        ('collecting', 'collected', 'acknowledged', 'invalid')),
    invalid_reason TEXT,
    recorded_seq INTEGER NOT NULL
);

-- The durable reconcile cursor for one bound request (`docs/executor-
-- transport-contract.md` §14, #378): consecutive unproductive
-- reconciliation steps, the emitted fence class, and the persisted
-- backoff schedule. Durable because a transport fault that never
-- reached an operation leaves no operation-ledger record — bounded
-- retry cannot be reconstructed from `executor_operations` alone.
-- `updated_seq` is the compare-and-set cursor the
-- `UpsertExecutorReconcile` effect guards; `fenced_class` carries the
-- contract §14 closed fence vocabulary once the fault budget is spent.
CREATE TABLE IF NOT EXISTS executor_reconcile (
    request_id TEXT PRIMARY KEY REFERENCES executor_bindings(request_id),
    consecutive_faults INTEGER NOT NULL,
    fenced_class TEXT,
    next_attempt_unix_ms INTEGER NOT NULL,
    updated_seq INTEGER NOT NULL,
    -- #733: a bound-incarnation terminal proof was adopted while the
    -- Invocation stood resolved — the reconcile pass skips this
    -- request's `executor_operations` rows entirely. A fence write
    -- clears it (the RemoteFence fact owes at-least-once repair).
    settled INTEGER NOT NULL DEFAULT 0
);

-- The durable supervisor-authorized remote-verification record
-- (`docs/executor-transport-contract.md` §6, #383): one verification
-- attempt's bound state — wire request identity, bound endpoint and
-- incarnation, the digests every minted command seals, the absolute
-- deadline, the monotonic phase the drive reached, the durable stop
-- intent, and the canonical collected-evidence body the results
-- derive from. The endpoint's replay fence answers byte-identical
-- re-issued commands, so the row stores only the milestone state a
-- crashed drive resumes from — never a second request under a
-- different identity. `updated_seq` is the compare-and-set cursor
-- `UpsertVerificationRun` guards. `artifact_id` names an
-- `artifact_handoffs` row or an `adopted_artifacts` row (#664); the
-- write path enforces the union.
CREATE TABLE IF NOT EXISTS verification_runs (
    verification_id TEXT PRIMARY KEY,
    artifact_id TEXT NOT NULL,
    endpoint_id TEXT NOT NULL,
    bound_incarnation_id TEXT NOT NULL,
    endpoint_identity_digest TEXT NOT NULL,
    protocol_version TEXT NOT NULL,
    capabilities_digest TEXT NOT NULL,
    launch_config_digest TEXT NOT NULL,
    request_digest TEXT NOT NULL,
    deadline_unix_seconds INTEGER NOT NULL,
    phase TEXT NOT NULL CHECK (phase IN
        ('bound', 'prepared', 'started', 'stopping', 'collected',
         'acknowledged', 'refused', 'lost')),
    stop_intent INTEGER NOT NULL DEFAULT 0,
    collection_body BLOB,
    collection_digest TEXT,
    detail TEXT,
    updated_seq INTEGER NOT NULL
);

-- Attempt history for one artifact, oldest first — a re-drive mints
-- its request identity from the count of prior attempts.
CREATE INDEX IF NOT EXISTS verification_runs_artifact
    ON verification_runs (artifact_id);

-- Two-phase bounded reclaim plans for explicit `retention cleanup`.
-- Phase 1 computes the eligible set and persists it here (bounded by
-- max_bodies/max_bytes); phase 2 executes it. An interrupted phase 2
-- resumes from the pending entries; already-reclaimed bodies are
-- skipped. The plan and every entry's outcome are durable metadata
-- that survives the bodies they name.
CREATE TABLE IF NOT EXISTS reclaim_plans (
    plan_id TEXT PRIMARY KEY,
    created_unix_seconds INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'open'
        CHECK (status IN ('open', 'completed')),
    body_count INTEGER NOT NULL,
    total_bytes INTEGER NOT NULL,
    completed_unix_seconds INTEGER
);

-- One row per planned body. `reason` is the eligibility reason that
-- authorized planning; `outcome` is NULL while pending, then one of
-- 'reclaimed' | 'unavailable' | 'held' | 'delete_failed'.
CREATE TABLE IF NOT EXISTS reclaim_plan_entries (
    plan_id TEXT NOT NULL REFERENCES reclaim_plans(plan_id),
    body_id TEXT NOT NULL REFERENCES body_catalog(body_id),
    category TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    reason TEXT NOT NULL,
    outcome TEXT
        CHECK (outcome IS NULL OR outcome IN
               ('reclaimed', 'unavailable', 'held', 'delete_failed')),
    outcome_reason TEXT,
    outcome_unix_seconds INTEGER,
    PRIMARY KEY (plan_id, body_id)
);

-- Durable intake records (docs/intake-identity-storage.md). One row
-- per invocation attempt — including attempts that never launch the
-- adapter (`skipped`) or fail before a validated response (`failed`).
-- Identity and ordering live in columns; the request bytes and digest
-- keep the full exclusion snapshot auditable after the adapter is gone.
CREATE TABLE IF NOT EXISTS intake_runs (
    run_id TEXT PRIMARY KEY,
    trigger TEXT NOT NULL CHECK (trigger IN
        ('manual', 'scheduled_startup', 'scheduled_interval',
         'scheduled_reenable')),
    selector_id TEXT NOT NULL,
    selector_version INTEGER NOT NULL CHECK (selector_version > 0),
    policy_revision INTEGER NOT NULL CHECK (policy_revision >= 0),
    settings_revision TEXT,
    state TEXT NOT NULL CHECK (state IN
        ('open', 'admitting', 'completed', 'failed', 'interrupted',
         'skipped')),
    detail_code TEXT,
    request_payload BLOB NOT NULL,
    request_digest TEXT NOT NULL,
    owner_pid INTEGER NOT NULL,
    owner_started_at TEXT NOT NULL,
    owner_nonce TEXT NOT NULL,
    created_unix_seconds INTEGER NOT NULL,
    finished_unix_seconds INTEGER,
    recorded_seq INTEGER NOT NULL
);

-- At most one live invocation per installation, structurally
-- enforced in addition to the single-flight intake lease.
CREATE UNIQUE INDEX IF NOT EXISTS one_active_intake_run
    ON intake_runs ((CASE WHEN state IN ('open', 'admitting') THEN 1 END));

-- One row per validated candidate in the adapter's returned order.
-- Identity fields are immutable after insert; status and the
-- command/Work decision links are the only mutable surface. A
-- capacity_deferred/unknown/pending/interrupted row never carries a
-- command or Work link.
CREATE TABLE IF NOT EXISTS intake_candidates (
    run_id TEXT NOT NULL REFERENCES intake_runs(run_id),
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    proposal_key TEXT NOT NULL,
    replay_key TEXT NOT NULL,
    payload BLOB NOT NULL,
    payload_digest TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN
        ('pending', 'accepted', 'replayed', 'rejected',
         'capacity_deferred', 'unknown', 'interrupted')),
    status_reason TEXT,
    command_id TEXT REFERENCES commands(command_id),
    work_id TEXT REFERENCES works(id),
    committed_seq INTEGER,
    recorded_seq INTEGER NOT NULL,
    PRIMARY KEY (run_id, ordinal),
    UNIQUE (run_id, proposal_key)
);
CREATE INDEX IF NOT EXISTS intake_candidates_proposal
    ON intake_candidates (proposal_key);
CREATE INDEX IF NOT EXISTS intake_candidates_replay
    ON intake_candidates (replay_key);
CREATE INDEX IF NOT EXISTS intake_candidates_command
    ON intake_candidates (command_id) WHERE command_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS intake_candidates_unresolved
    ON intake_candidates (status) WHERE status IN ('pending', 'unknown');

-- The active installation intake-settings record (#213): at most one
-- row, written only through the revision-guarded SetIntakeSettings
-- effect so a stale reload writer can never overwrite a newer active
-- limit. `settings_revision` is the profile loader's content digest —
-- opaque provenance; `pending_queue_limit` is the admission bound
-- every submit transaction enforces. An absent row resolves to the
-- documented default.
CREATE TABLE IF NOT EXISTS intake_settings (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    settings_revision TEXT NOT NULL CHECK (length(settings_revision) > 0),
    pending_queue_limit INTEGER NOT NULL CHECK (pending_queue_limit > 0),
    recorded_seq INTEGER NOT NULL
);

-- One operator release of a proposal replay pin (#789,
-- docs/intake-identity-storage.md): append-only and immutable. The
-- released pin's commands row is never deleted; the release advances
-- the family's effective replay key to `base_key#r<generation>`,
-- which the next identical proposal submits under and is decided
-- fresh. `base_key` never carries `#` — the release suffix is the
-- only `#` a proposal family's derived keys ever gain.
CREATE TABLE IF NOT EXISTS intake_pin_releases (
    release_id TEXT PRIMARY KEY,
    origin TEXT NOT NULL,
    actor_kind TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    base_key TEXT NOT NULL,
    released_key TEXT NOT NULL,
    generation INTEGER NOT NULL CHECK (generation > 0),
    released_command_id TEXT NOT NULL REFERENCES commands(command_id),
    released_work_id TEXT REFERENCES works(id),
    recorded_seq INTEGER NOT NULL,
    recorded_unix_seconds INTEGER NOT NULL
);

-- One release per family generation — the durable half of the
-- single-generation-at-a-time guard the effect's apply-time check
-- makes transactional.
CREATE UNIQUE INDEX IF NOT EXISTS intake_pin_releases_family
    ON intake_pin_releases (origin, actor_kind, actor_id, base_key, generation);

-- ---------------------------------------------------------------------------
-- Review-arming gate (#311, docs/review-arming.md)
-- ---------------------------------------------------------------------------

-- Durable change→Work binding (§4 change_binding). Written when an
-- open_change_request receipt applies, when the gate resolves the
-- attribute_change fallback, or when an unowned change is adopted.
-- Where a PR later takes the lane's publish path, the same row
-- upgrades provenance rather than duplicating.
CREATE TABLE IF NOT EXISTS change_bindings (
    repository TEXT NOT NULL,
    change_request TEXT NOT NULL,
    work_id TEXT NOT NULL REFERENCES works(id),
    target_branch TEXT,
    -- Adopted bindings carry the host-read merge-base and base-branch
    -- revision the review diff/target_revision bind (JSON CommitRevision).
    base TEXT,
    target_revision TEXT,
    provenance TEXT NOT NULL CHECK (provenance IN ('lane','adopted','cli_adopted')),
    recorded_seq INTEGER NOT NULL,
    PRIMARY KEY (repository, change_request)
);
CREATE INDEX IF NOT EXISTS change_bindings_work
    ON change_bindings (work_id);

-- The deferred-arm ledger (§3): at most one open arm per
-- (repository, change_request) pair — enforced by the partial unique
-- index below. `recorded_seq` doubles as the row's optimistic version.
CREATE TABLE IF NOT EXISTS review_arms (
    arm_id TEXT PRIMARY KEY,
    repository TEXT NOT NULL,
    change_request TEXT NOT NULL,
    event_head TEXT NOT NULL,
    resolved_head TEXT,
    source TEXT NOT NULL CHECK (source IN ('webhook','lane_emit','reconciler')),
    -- Author is telemetry only, never a gate input (§8).
    author TEXT,
    delivery TEXT,
    emitted_at_unix_seconds INTEGER,
    source_branch TEXT,
    target_branch TEXT,
    base TEXT,
    target_revision TEXT,
    state TEXT NOT NULL CHECK (state IN
        ('pending','deferred','armed','superseded','dropped','skipped')),
    hold_reason TEXT CHECK (hold_reason IS NULL OR hold_reason IN
        ('producer_live','binding_unresolvable','dispatch_deferred')),
    bound_work_id TEXT REFERENCES works(id),
    bound_execution_id TEXT,
    deferred_since_unix_seconds INTEGER,
    revisit_count INTEGER NOT NULL DEFAULT 0,
    next_revisit_unix_seconds INTEGER,
    last_head_update_unix_seconds INTEGER NOT NULL,
    recorded_seq INTEGER NOT NULL,
    armed_seq INTEGER,
    armed_execution_id TEXT,
    armed_request_id TEXT,
    closed_reason TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS one_open_arm_per_change
    ON review_arms (repository, change_request)
    WHERE state IN ('pending','deferred');
CREATE INDEX IF NOT EXISTS review_arms_work
    ON review_arms (bound_work_id);
CREATE INDEX IF NOT EXISTS review_arms_due
    ON review_arms (next_revisit_unix_seconds)
    WHERE state = 'deferred';
CREATE INDEX IF NOT EXISTS review_arms_dropped
    ON review_arms (state) WHERE state = 'dropped';

-- Append-only gate decision log (§8): every decision records
-- decision + reason + source + seq; the arm carries
-- recorded_seq/armed_seq for emit→dispatch latency.
CREATE TABLE IF NOT EXISTS review_arm_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    arm_id TEXT NOT NULL REFERENCES review_arms(arm_id),
    seq INTEGER NOT NULL,
    decision TEXT NOT NULL,
    reason TEXT,
    source TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS review_arm_decisions_arm
    ON review_arm_decisions (arm_id);

-- Per-head coverage evidence (`docs/review-arming.md` §6): the scan's
-- classification of one (repository, change, head) plus the decision
-- it took, overwritten in place each scan — a position record, not
-- history. The row doubles as the least-recently-serviced cursor:
-- a change's newest recorded_seq stamps when the scan last serviced
-- it.
CREATE TABLE IF NOT EXISTS review_coverage (
    repository TEXT NOT NULL,
    change_request TEXT NOT NULL,
    "change" TEXT NOT NULL,
    head TEXT NOT NULL,
    class TEXT NOT NULL CHECK (class IN
        ('covered', 'never_run', 'in_flight', 'failed', 'incomplete',
         'declined')),
    decision TEXT NOT NULL,
    work_id TEXT,
    arm_id TEXT,
    observed_unix_seconds INTEGER NOT NULL,
    recorded_seq INTEGER NOT NULL,
    PRIMARY KEY (repository, change_request, head)
);

-- Per-repository service stamp for the §6 least-recently-serviced
-- cursor (`docs/review-arming.md` §6): one row per scanned repository
-- recording the seq its last completed scan committed. A repository
-- that enumerates zero open pulls produces no per-head coverage row,
-- so the repo-level cursor needs this repository-keyed record to
-- rotate; an enumeration failure writes nothing, leaving the position
-- stale so a later pass retries the repository.
CREATE TABLE IF NOT EXISTS review_repository_service (
    repository TEXT PRIMARY KEY,
    recorded_seq INTEGER NOT NULL
);

-- The review-verdict publication ledger (#312,
-- docs/review-publication.md): one durable obligation per
-- (repository, change_request, head, verdict), committed in the same
-- transaction as the terminal verdict itself. The row outlives the
-- outbox intent it names — `action_id` is only the current delivery
-- vehicle, retried under the next live Execution until the artifact
-- lands (`delivered`), a newer head's verdict or a head move retires
-- it (`superseded`), or the bounded re-issue budget exhausts
-- (`pending` with an `exhausted` decision). `recorded_seq` doubles as
-- the row's optimistic version, the same contract review_arms
-- follows.
CREATE TABLE IF NOT EXISTS review_publications (
    publication_id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL REFERENCES works(id),
    repository TEXT NOT NULL,
    change_request TEXT NOT NULL,
    -- The full ChangeRequestRef the artifact targets (JSON).
    "change" TEXT NOT NULL,
    -- The head the verdict examined; JSON CommitRevision.
    head TEXT NOT NULL,
    verdict TEXT NOT NULL CHECK (verdict IN ('pass','findings','inconclusive')),
    findings_count INTEGER NOT NULL DEFAULT 0,
    run_id TEXT NOT NULL,
    round_id TEXT,
    marker TEXT NOT NULL,
    body TEXT NOT NULL,
    action_id TEXT,
    state TEXT NOT NULL CHECK (state IN ('pending','delivered','superseded')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_failure TEXT,
    recorded_seq INTEGER NOT NULL,
    delivered_seq INTEGER,
    -- Hermes shadow-review summary-body metadata (#900): the verdict
    -- content digest, reviewed snapshot identity/digest, rendered
    -- category buckets (JSON), and reconciliation recap counts (JSON).
    verdict_sha256 TEXT NOT NULL DEFAULT '',
    snapshot_id TEXT NOT NULL DEFAULT '',
    snapshot_sha256 TEXT NOT NULL DEFAULT '',
    category_counts TEXT NOT NULL DEFAULT '[]',
    reconciled_counts TEXT NOT NULL DEFAULT '{}',
    -- Anchored finding inline review comments (JSON) posted with the
    -- review vehicle (#904); the summary body carries only unanchored
    -- findings.
    inline_comments TEXT NOT NULL DEFAULT '[]',
    -- Cross-round verified-fixed lifecycle plan (JSON, #936): the prior
    -- own findings positively verified fixed by this verdict, with
    -- deterministic reply bodies and markers.
    lifecycle TEXT NOT NULL DEFAULT '{}'
);
CREATE UNIQUE INDEX IF NOT EXISTS one_publication_per_verdict
    ON review_publications (repository, change_request, head, verdict, findings_count);
CREATE INDEX IF NOT EXISTS review_publications_work
    ON review_publications (work_id);
CREATE INDEX IF NOT EXISTS review_publications_pending
    ON review_publications (state) WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS review_publications_action
    ON review_publications (action_id) WHERE action_id IS NOT NULL;

-- Append-only publication decision log: every verdict commit,
-- vehicle mint, receipt mark, supersede, re-issue, and bound hit.
CREATE TABLE IF NOT EXISTS review_publication_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    publication_id TEXT NOT NULL REFERENCES review_publications(publication_id),
    seq INTEGER NOT NULL,
    decision TEXT NOT NULL,
    reason TEXT
);
CREATE INDEX IF NOT EXISTS review_publication_decisions_pub
    ON review_publication_decisions (publication_id);

-- Base-revision verification baseline (#693): every declared
-- verification argv run once on the unmodified base commit, before
-- the first work's verify under that (repository, base, environment,
-- command set) needs it. `known_base_failures` names the requirement
-- slots (`verification_argv[i]`) that failed on base; `state`
-- distinguishes a recorded baseline from a `degraded` one (the
-- baseline itself could not run — declaration refused or the base
-- commit unresolvable — `detail` carries the reason). No artifact FK:
-- a baseline exists independent of any work's handoff.
CREATE TABLE IF NOT EXISTS verification_baselines (
    id TEXT PRIMARY KEY,
    repository TEXT NOT NULL,
    base TEXT NOT NULL,
    environment_key TEXT NOT NULL,
    command_set_digest TEXT NOT NULL,
    known_base_failures TEXT NOT NULL,
    state TEXT NOT NULL,
    detail TEXT,
    recorded_seq INTEGER NOT NULL,
    UNIQUE (repository, base, environment_key, command_set_digest)
);
CREATE INDEX IF NOT EXISTS verification_baselines_lookup
    ON verification_baselines (repository, base);

-- Which environment each requirement slot's newest local verify
-- result ran under (#693): the join key the settle-side split reads
-- — only the baseline row under the same environment_key may
-- classify that requirement's failure. One row per (artifact,
-- requirement): a partial re-drive can leave an artifact's results
-- split across environments, so a slot that re-ran under a drifted
-- environment re-pins while a settled sibling keeps the key its own
-- result ran under. Remote-placed artifacts never carry a row.
CREATE TABLE IF NOT EXISTS artifact_verify_envs (
    artifact_id TEXT NOT NULL,
    requirement TEXT NOT NULL,
    environment_key TEXT NOT NULL,
    recorded_seq INTEGER NOT NULL,
    PRIMARY KEY (artifact_id, requirement)
);

-- The review head-signal ledger (#334, docs/review-signals.md): one
-- durable obligation per (repository, change_request, head, artifact),
-- committed in the same transaction as the arm/launch/settle lifecycle
-- transition or the accepted halt/judgment resolution Command it
-- publishes. The `artifact` tag names the (head, state) idempotency
-- key: `armed`/`running`/`settled` for the append-only lifecycle
-- signals, `status:<state>` for the one upserted status comment per
-- change request, `resolution:<kind>:<command_id>` for a resolution
-- comment. The row outlives the outbox intent it names — `action_id`
-- is only the current delivery vehicle, retried under the next live
-- Execution until the artifact lands (`delivered`), a newer head — or
-- for status rows a newer (head, state) — retires it (`superseded`),
-- or the bounded re-issue budget exhausts (`pending` with an
-- `exhausted` decision). `recorded_seq` doubles as the row's
-- optimistic version, the same contract review_arms follows.
CREATE TABLE IF NOT EXISTS review_signals (
    signal_id TEXT PRIMARY KEY,
    work_id TEXT NOT NULL REFERENCES works(id),
    repository TEXT NOT NULL,
    change_request TEXT NOT NULL,
    -- The full ChangeRequestRef the artifact targets (JSON).
    "change" TEXT NOT NULL,
    -- The head the transition bound; JSON CommitRevision.
    head TEXT NOT NULL,
    -- The (head, state) idempotency tag: armed | running | settled |
    -- status:<state> | resolution:<kind>:<command_id>.
    artifact TEXT NOT NULL,
    run_id TEXT NOT NULL,
    -- Secondary evidence the body renders — the sealed round id for
    -- settled, the decision/evidence summary for resolutions.
    detail TEXT,
    marker TEXT NOT NULL,
    body TEXT NOT NULL,
    action_id TEXT,
    state TEXT NOT NULL CHECK (state IN ('pending','delivered','superseded')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_failure TEXT,
    recorded_seq INTEGER NOT NULL,
    delivered_seq INTEGER
);
CREATE UNIQUE INDEX IF NOT EXISTS one_signal_per_artifact
    ON review_signals (repository, change_request, head, artifact);
CREATE INDEX IF NOT EXISTS review_signals_work
    ON review_signals (work_id);
CREATE INDEX IF NOT EXISTS review_signals_pending
    ON review_signals (state) WHERE state = 'pending';
CREATE INDEX IF NOT EXISTS review_signals_action
    ON review_signals (action_id) WHERE action_id IS NOT NULL;

-- Append-only signal decision log: every signal commit, vehicle mint,
-- receipt mark, supersede, re-issue, and bound hit.
CREATE TABLE IF NOT EXISTS review_signal_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    signal_id TEXT NOT NULL REFERENCES review_signals(signal_id),
    seq INTEGER NOT NULL,
    decision TEXT NOT NULL,
    reason TEXT
);
CREATE INDEX IF NOT EXISTS review_signal_decisions_sig
    ON review_signal_decisions (signal_id);
