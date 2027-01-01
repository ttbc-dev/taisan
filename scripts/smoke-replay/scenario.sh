#!/usr/bin/env bash
# scenario.sh — drive one real coordinator + remote-executor smoke run
# end to end, under one of two modes:
#
#   capture  bind the run to the live GitHub API (real gh + real token)
#            and record every HTTP exchange to a raw recording.
#   replay   bind the run to a sanitized recording served over gh's
#            `http_unix_socket`; the only real transport left is the
#            produced-commit `git push`, which lands on a local
#            git-http-backend stand-in for github.com.
#
# The scenario is the same either way: a fresh coordinator store, one
# static SSH-bridged executor endpoint (localhost sshd + forced
# command), `taisan-reference-v0.1` containment, the fixture Worker,
# remote verification via `taisan-verifier`, then the real
# push → PR → check-runs path.
#
# usage:
#   scenario.sh --mode capture|replay --bin DIR --recording FILE
#               [--repo OWNER/NAME] [--out DIR] [--work-num N]
#               [--ticks N] [--interval S] [--ssh-port PORT]
#               [--cleanup-remote]
#
# capture:  --repo, $SMOKE_GH_TOKEN, and --work-num are required. The
#           run is meant for a dedicated smoke repository with only
#           publishable seed content; the script never scans refs to
#           pick a branch. A fresh coordinator must generate that same
#           work id, so capture normally uses --work-num 1.
#           --cleanup-remote closes the created PR and deletes the
#           work branch after evidence is collected.
# replay:   --repo is read from the recording (must carry
#           `repository`); the work branch is rebound from the actual
#           `taisan submit` result through `{work_branch}` tokens. Any
#           flag passed anyway is cross-checked where it can be.
#
# Output dir layout (created if absent):
#   out/recording.json      raw capture output (capture mode)
#   out/work-detail.json    post-run `taisan work-detail` export
#   out/served.json         requests this replay actually answered (replay)
#   out/evidence.json       the machine-readable success summary
#   out/logs/               serve/gitserve/run logs
#   out/last-stage          the stage marker furthest reached
set -euo pipefail

die() { printf 'scenario: %s\n' "$*" >&2; exit 1; }
note() { printf '[scenario] %s\n' "$*"; }

MODE="" BIN="" RECORDING="" OUT="" REPO="" WORKNUM=""
TICKS=80 INTERVAL=3 SSH_PORT=22 CLEANUP_REMOTE=0
while [ $# -gt 0 ]; do
    case "$1" in
        --mode) MODE=$2; shift 2;;
        --bin) BIN=$2; shift 2;;
        --recording) RECORDING=$2; shift 2;;
        --repo) REPO=$2; shift 2;;
        --out) OUT=$2; shift 2;;
        --work-num) WORKNUM=$2; shift 2;;
        --ticks) TICKS=$2; shift 2;;
        --interval) INTERVAL=$2; shift 2;;
        --ssh-port) SSH_PORT=$2; shift 2;;
        --cleanup-remote) CLEANUP_REMOTE=1; shift;;
        *) die "unknown argument: $1";;
    esac
done

[ -n "$MODE" ] && [ -n "$BIN" ] && [ -n "$RECORDING" ] || die "--mode, --bin, --recording are required"
[ "$MODE" = capture ] || [ "$MODE" = replay ] || die "--mode must be capture or replay"
BIN=$(cd "$BIN" && pwd)
[ -z "$OUT" ] && OUT=$(mktemp -d /tmp/smoke-replay.XXXXXX)
mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)

STAGE_FILE="$OUT/last-stage"
STAGE=""
# last-stage names the furthest *completed* stage: the marker is
# written when the next stage begins, so a failed run reports the
# last stage that actually finished rather than the one it died in.
stage() {
    [ -z "$STAGE" ] || printf '%s\n' "$STAGE" > "$STAGE_FILE"
    STAGE=$1
    printf '\n===== stage: %s =====\n' "$1"
}
stage start

TAISAN="$BIN/taisan"
EXEC="$BIN/taisan-executor"
VERIFIER="$BIN/taisan-verifier"
WORKER="$BIN/workloop-fixture-worker"
SR="$BIN/taisan-smoke-replay"
for b in "$TAISAN" "$EXEC" "$VERIFIER" "$WORKER" "$SR"; do
    [ -x "$b" ] || die "missing binary: $b (build with: cargo build --workspace; cd scripts/smoke-replay && go build -o <bin>/taisan-smoke-replay .)"
done
for t in git ssh ssh-keygen ssh-agent ssh-add ssh-keyscan gh getent python3 \
         find wc sed ps tail seq cut tr grep; do
    command -v "$t" >/dev/null || die "missing tool: $t"
done
command -v bwrap >/dev/null || die "missing bubblewrap (taisan-reference-v0.1 containment needs bwrap)"

json() { python3 -c "$1" "${@:2}"; }

stage preflight

SSH_USER=$(id -un)
REAL_HOME=$(getent passwd "$SSH_USER" | cut -d: -f6)
[ -n "$REAL_HOME" ] || die "cannot resolve home for $SSH_USER"

if [ "$MODE" = capture ]; then
    [ -n "$REPO" ] || die "capture requires --repo OWNER/NAME"
    [ -n "${SMOKE_GH_TOKEN:-}" ] || die "capture requires SMOKE_GH_TOKEN in the environment"
    [[ "$WORKNUM" =~ ^[0-9]+$ ]] && [ "$WORKNUM" -gt 0 ] \
        || die "capture requires an explicit positive --work-num (use 1 on a fresh coordinator)"
    # No remote ref auto-discovery: the work branch is derived from the
    # store identity after submit, and the collision check below names
    # that ref explicitly rather than silently choosing another.
    if ! GH_TOKEN="$SMOKE_GH_TOKEN" gh api "repos/$REPO/git/ref/heads/main" >/dev/null; then
        die "remote $REPO has no refs/heads/main or the lookup failed"
    fi
    LOGIN=$(GH_TOKEN="$SMOKE_GH_TOKEN" gh api user --jq .login) \
        || die "gh api user failed — check SMOKE_GH_TOKEN"
    TARGET_BRANCH=main
else
    [ -f "$RECORDING" ] || die "recording not found: $RECORDING"
    read -r REPO_R HEAD_R LOGIN_R TARGET_R <<<"$(json '
import json, re, sys
rec = json.load(open(sys.argv[1]))
repo = rec.get("repository") or ""
head = login = target = ""
for it in rec["interactions"]:
    t, body = it["request"]["target"], it["request"].get("body")
    if isinstance(body, str): body = json.loads(body) if body else None
    if it["request"]["method"] == "POST" and re.fullmatch(r"/repos/[^/]+/[^/]+/pulls", t) and body:
        head = body.get("head", "") or head
        target = body.get("base", "") or target
    if it["request"]["method"] == "GET" and t == "/user":
        rb = it["response"]["body"]
        if isinstance(rb, str): rb = json.loads(rb) if rb else {}
        try: login = rb.get("login", "") or login
        except Exception: pass
print(repo, head or "?", login or "?", target or "main")' "$RECORDING")"
    [ "$REPO_R" != "" ] || die "recording carries no repository field"
    [ "$HEAD_R" != "?" ] || die "recording has no pull-request create interaction"
    [ "$HEAD_R" = "{work_branch}" ] \
        || die "recording pins head=$HEAD_R; re-run sanitize so the work branch is {work_branch}"
    [ "$LOGIN_R" != "?" ] || die "recording has no /user response login"
    [ -z "$REPO" ] || [ "$REPO" = "$REPO_R" ] || die "--repo $REPO != recording repository $REPO_R"
    REPO=$REPO_R LOGIN=$LOGIN_R TARGET_BRANCH=$TARGET_R
fi
WORK_BRANCH="(assigned by submit)"
note "mode=$MODE repo=$REPO work=$WORK_BRANCH actor=$LOGIN base=$TARGET_BRANCH out=$OUT"

mkdir -p "$OUT"/{coord,source,seed,endpoint/state,creds,ssh,gitroot,logs}
COORD_CFG="$OUT/coord/workloop.config.json"
EP_CFG="$OUT/endpoint.toml"
DB="$OUT/coord/smoke.db"
STATEDIR="$OUT/coord"
HANDOFF="$OUT/coord/workspaces/.handoff/repo.git"

# Cleanup is armed before the first side effect that can leak: the
# gitserve/serve background processes and the throwaway key appended
# to the real authorized_keys. `die` anywhere below must still drain.
MARK="smoke-replay-$$"
AK="$REAL_HOME/.ssh/authorized_keys"
AGENT_SOCK="$OUT/ssh/agent.sock"
# The trap fires before the background processes exist too — the PID
# slots are initialized empty here so an early exit never expands an
# inherited or unset value into a kill.
AGENT_PID="" SERVE_PID="" GITSERVE_PID=""
AK_CREATED="" SSHDIR_CREATED="" KNOWN_HOSTS_CREATED=""
kill_owned() {
    # Signal only a process this run still owns: the PID must name a
    # live process whose program is the one this run spawned — a
    # recycled PID that now belongs to an unrelated process is left
    # alone. `ps -o comm=` truncates to the kernel's 15-char task name
    # on Linux, so both sides compare at that bound — a longer binary
    # name (taisan-smoke-replay) still matches.
    local pid=$1 program=$2
    [ -n "$pid" ] || return 0
    [ "$(ps -o comm= -p "$pid" 2>/dev/null | sed 's/.*\///' | tr -d ' ' | cut -c1-15)" \
        = "${program:0:15}" ] \
        && kill "$pid" 2>/dev/null || true
}
strip_lines() {
    # Remove matching lines in place without touching sibling files:
    # stream through a scratch file under $OUT and back into the
    # target, so a `.bak` the operator owns is never created or
    # deleted and the file keeps its inode and mode.
    local file=$1 pattern=$2
    sed "$pattern" "$file" > "$OUT/strip.$$" && cat "$OUT/strip.$$" > "$file"
    rm -f "$OUT/strip.$$"
}
cleanup() {
    # Strip our key only when the marker is actually present — a die
    # before the append must not rewrite the operator's file at all.
    if [ -f "$AK" ] && grep -q " $MARK\$" "$AK" 2>/dev/null; then
        strip_lines "$AK" "/ $MARK\$/d"
    fi
    if [ -n "${KNOWN_HOSTS:-}" ] && [ -f "$KNOWN_HOSTS" ]; then
        if grep -q "# $MARK end\$" "$KNOWN_HOSTS" 2>/dev/null; then
            strip_lines "$KNOWN_HOSTS" "/# $MARK\$/,/# $MARK end\$/d"
        elif grep -q "# $MARK\$" "$KNOWN_HOSTS" 2>/dev/null; then
            # A kill mid-append can leave a begin marker without its
            # end — drop the marker only, never range-delete to EOF.
            strip_lines "$KNOWN_HOSTS" "/# $MARK\$/d"
        fi
        # If this run invented the file, what remains after the markers
        # are stripped is ours too — but only take it when it is empty.
        if [ -n "${KNOWN_HOSTS_CREATED:-}" ] && [ ! -s "$KNOWN_HOSTS" ]; then
            rm -f "$KNOWN_HOSTS"
        fi
    fi
    # Same invented-file reclaim for authorized_keys and a `~/.ssh`
    # directory this run created: take them only when empty.
    if [ -n "${AK_CREATED:-}" ] && [ -f "$AK" ] && [ ! -s "$AK" ]; then
        rm -f "$AK"
    fi
    if [ -n "${SSHDIR_CREATED:-}" ]; then
        rmdir "$REAL_HOME/.ssh" 2>/dev/null || true
    fi
    kill_owned "$AGENT_PID" ssh-agent
    kill_owned "$SERVE_PID" taisan-executor
    kill_owned "$GITSERVE_PID" taisan-smoke-replay
}
trap cleanup EXIT

# --- credentials -----------------------------------------------------
stage credentials
python3 - "$OUT/creds" <<'PY'
import os, sys
# read_credential trims edge ASCII whitespace before use — keep the
# raw and trimmed byte strings identical so every digest/MAC derived
# from these files agrees.
d = sys.argv[1]
for name in ("endpoint.cred", "coordinator.cred"):
    while True:
        raw = os.urandom(32)
        if raw == raw.strip():
            break
    p = os.path.join(d, name)
    fd = os.open(p, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    os.write(fd, raw)
    os.close(fd)
PY
# read_credential trims leading/trailing ASCII whitespace before the
# identity digest is derived — replicate that, or a credential whose
# random bytes happen to start/end with whitespace yields a digest the
# endpoint can never present.
DIGEST=$(python3 - <<'PY' "$OUT/creds/endpoint.cred"
import hashlib, sys
print(hashlib.sha256(b"taisan.executor.endpoint-identity.v1\0" + open(sys.argv[1], "rb").read().strip()).hexdigest())
PY
)

# --- seed ------------------------------------------------------------
stage seed
SEED="$OUT/seed"
git init -q "$SEED"
git -C "$SEED" config user.email "smoke-replay@localhost"
git -C "$SEED" config user.name "smoke-replay"
cat > "$SEED/README.md" <<'EOF'
# smoke replay seed

Deterministic seed content for the smoke-replay scenario.
EOF
mkdir -p "$SEED/src"
printf 'print("hello from smoke replay")\n' > "$SEED/src/hello.py"
git -C "$SEED" add -A
GIT_AUTHOR_DATE="2026-01-01T00:00:00Z" GIT_COMMITTER_DATE="2026-01-01T00:00:00Z" \
    git -C "$SEED" commit -qm "seed"
git -C "$SEED" branch -m "$TARGET_BRANCH"

if [ "$MODE" = replay ]; then
    BARE="$OUT/gitroot/$REPO.git"
    mkdir -p "$(dirname "$BARE")"
    git init -q --bare "$BARE"
    git -C "$BARE" config http.receivepack true
    git -C "$BARE" symbolic-ref HEAD "refs/heads/$TARGET_BRANCH"
    git -C "$SEED" push -q "$BARE" "$TARGET_BRANCH:$TARGET_BRANCH"
    git clone -q "$BARE" "$OUT/source"
    # Stand-in remote: local TLS git-http-backend.
    "$SR" gitserve --root "$OUT/gitroot" --ca-out "$OUT/gitserve-ca.pem" \
        > "$OUT/logs/gitserve.log" 2>&1 &
    GITSERVE_PID=$!
    for _ in $(seq 1 50); do
        GITURL=$(sed -n 's/^ready //p' "$OUT/logs/gitserve.log" 2>/dev/null | head -1)
        [ -n "$GITURL" ] && break
        sleep 0.2
    done
    [ -n "${GITURL:-}" ] || { cat "$OUT/logs/gitserve.log" >&2; die "gitserve did not start"; }
    note "gitserve at $GITURL (ca: $OUT/gitserve-ca.pem)"
    # The handoff repository must exist before the first push so its
    # own config can carry the github.com → local rewrite: the push
    # child reads only repo-local config (GIT_CONFIG_GLOBAL=/dev/null).
    mkdir -p "$HANDOFF"
    git init -q --bare "$HANDOFF"
    git -C "$HANDOFF" config "url.$GITURL/$REPO.git.insteadOf" "https://github.com/$REPO.git"
else
    BARE=""
    # The real remote: clone `main` so the mirror holds the recorded
    # base objects. The PAT rides only in this child's environment —
    # gh's credential helper, never a URL component — so it reaches
    # neither argv, ps, nor the clone's stored config.
    GH_TOKEN="$SMOKE_GH_TOKEN" gh repo clone "$REPO" "$OUT/source" -- --quiet
    git -C "$OUT/source" remote set-url origin "https://github.com/$REPO.git"
    git -C "$OUT/source" checkout -q "$TARGET_BRANCH"
fi

# --- coordinator config ----------------------------------------------
stage config
cat > "$COORD_CFG" <<EOF
{
  "actor_id": "actor-smoke-replay",
  "actor_kind": "human",
  "host_instance": "github.com",
  "repository": "$REPO",
  "adapter": "github",
  "contract_version": 1,
  "capabilities": [
    "repository_read",
    "branch_read",
    "issue_read",
    "issue_list",
    "change_request_create",
    "change_request_read",
    "change_request_update",
    "review_findings_read",
    "checks_read",
    "push_ref",
    "comment_read",
    "comment_write",
    "ready"
  ],
  "host_actors": { "publication": "$LOGIN" },
  "host_credentials": { "publication": "env:SMOKE_GH_TOKEN" },
  "required_checks": [],
  "capacity": 1,
  "worker_argv": ["$WORKER", "clean-exit", "--wire", "v2", "--git-commit", "--invariant-items", "[{\"id\":\"no-todo\",\"verdict\":\"conforms\"}]"],
  "worker_isolation_profile": "taisan-reference-v0.1",
  "worker_dispatch": {
    "source_path": "$OUT/source",
    "budget": {
      "max_turns": 200,
      "max_report_bytes": 1048576,
      "max_log_bytes": 33554432,
      "max_verification_commands": 8,
      "max_continuation_refs": 4
    },
    "invariant_set": {
      "id": "smoke-replay-invariants",
      "revision": 1,
      "items": ["no-todo"]
    },
    "capabilities": []
  },
  "workspace_root": "workspaces",
  "reconcile": { "repositories": [] },
  "allowed_effects": { "workspace_write": true, "host_write": true, "network": false },
  "placement": {
    "schema_version": 1,
    "endpoint": {
      "installation_id": "inst-smoke-replay",
      "endpoint_id": "ep-smoke-replay",
      "kind": "ssh",
      "host": "127.0.0.1",
      "port": $SSH_PORT,
      "expected_identity_digest": "$DIGEST",
      "endpoint_credential_ref": "file:$OUT/creds/endpoint.cred",
      "coordinator_credential_ref": "file:$OUT/creds/coordinator.cred",
      "allowed_protocols": ["taisan.executor/1"]
    },
    "roles": { "coding": "remote", "fix": "remote", "invariant_check": "remote", "review": "remote" },
    "verification": "remote"
  }
}
EOF

cat > "$EP_CFG" <<EOF
installation_id             = "inst-smoke-replay"
endpoint_id                 = "ep-smoke-replay"
state_root                  = "$OUT/endpoint/state"
socket_path                 = "$OUT/endpoint/state/executor.sock"
endpoint_credential_file    = "$OUT/creds/endpoint.cred"
coordinator_credential_file = "$OUT/creds/coordinator.cred"
worker_argv                 = ["$WORKER", "clean-exit", "--wire", "v2", "--git-commit", "--invariant-items", "[{\"id\":\"no-todo\",\"verdict\":\"conforms\"}]"]
isolation_profile_id        = "taisan-reference-v0.1"
supported_protocols         = ["taisan.executor/1"]
max_clock_offset_ms         = 30000
max_one_way_delay_ms        = 2000
max_state_bytes             = 268435456

[verification]
verifier_argv    = ["$VERIFIER"]
egress_allowlist = []
EOF

# --- endpoint: serve + ssh bridge ------------------------------------
stage endpoint
"$EXEC" serve --config "$EP_CFG" > "$OUT/logs/serve.log" 2>&1 &
SERVE_PID=$!
for _ in $(seq 1 50); do [ -S "$OUT/endpoint/state/executor.sock" ] && break; sleep 0.2; done
[ -S "$OUT/endpoint/state/executor.sock" ] || { cat "$OUT/logs/serve.log" >&2; die "executor serve did not open its socket"; }

ssh-keygen -q -t ed25519 -N "" -f "$OUT/ssh/id"
# Permissions change only what this run creates — an operator's
# existing ~/.ssh and authorized_keys keep whatever modes they had.
if [ ! -d "$REAL_HOME/.ssh" ]; then
    mkdir "$REAL_HOME/.ssh"; chmod 700 "$REAL_HOME/.ssh"; SSHDIR_CREATED=1
fi
[ -f "$AK" ] || { touch "$AK"; chmod 600 "$AK"; AK_CREATED=1; }
FORCED="$EXEC connect --config $EP_CFG"
# An authorized_keys lacking a trailing newline would glue this line
# onto the operator's last key — and cleanup's `sed "/ $MARK$/d"` would
# then delete that pre-existing key.
[ -s "$AK" ] && [ -n "$(tail -c1 "$AK")" ] && printf '\n' >> "$AK"
printf 'restrict,command="%s" %s %s\n' "$FORCED" "$(cut -d' ' -f1,2 "$OUT/ssh/id.pub")" "$MARK" >> "$AK"
# OpenSSH resolves ~/.ssh from the passwd entry, not $HOME — a fake
# HOME cannot carry a Host block or an identity file. The bridge
# therefore rides a dedicated agent holding only this scenario's key,
# and the host key is keyscan'd into the real known_hosts —
# marker-bracketed so cleanup reclaims exactly this run's lines, and
# skipped entirely when the operator already trusts the host.
ssh-agent -a "$AGENT_SOCK" > "$OUT/ssh/agent.env" 2>/dev/null
AGENT_PID=$(sed -n 's/^SSH_AGENT_PID=\([0-9]*\).*/\1/p' "$OUT/ssh/agent.env")
SSH_AUTH_SOCK="$AGENT_SOCK" ssh-add -q "$OUT/ssh/id"
KNOWN_HOSTS="$REAL_HOME/.ssh/known_hosts"
HOSTPAT=127.0.0.1; [ "$SSH_PORT" = 22 ] || HOSTPAT="[127.0.0.1]:$SSH_PORT"
# A run that invents known_hosts must not leave the empty file behind —
# cleanup removes it once the marker lines are stripped.
[ -f "$KNOWN_HOSTS" ] || KNOWN_HOSTS_CREATED=1
touch "$KNOWN_HOSTS"
if ssh-keygen -F "$HOSTPAT" -f "$KNOWN_HOSTS" >/dev/null 2>&1; then
    note "host key for $HOSTPAT already trusted"
else
    # One write so a kill cannot split the marker bracket: cleanup
    # only range-deletes a block whose end marker exists.
    KEYS=$(ssh-keyscan -T 5 -p "$SSH_PORT" 127.0.0.1 2>/dev/null || true)
    [ -n "$KEYS" ] || die "ssh-keyscan returned no host keys for 127.0.0.1:$SSH_PORT (is sshd up?)"
    printf '# %s\n%s\n# %s end\n' "$MARK" "$KEYS" "$MARK" >> "$KNOWN_HOSTS"
fi

SSH_AUTH_SOCK="$AGENT_SOCK" ssh -T -o BatchMode=yes -o ConnectTimeout=5 -p "$SSH_PORT" 127.0.0.1 </dev/null >/dev/null 2>&1 \
    || die "ssh bridge to endpoint failed (is sshd listening on port $SSH_PORT? is $AK writable?)"

# --- submit ------------------------------------------------------------
stage submit
TAISAN_ARGS=(--db "$DB" --config "$COORD_CFG" --state-dir "$STATEDIR")
run_taisan() { "$TAISAN" "${TAISAN_ARGS[@]}" "$@"; }

# No decoy work: the recording rebinds its volatile head branch to the
# work id this fresh coordinator actually returns. A capture that asked
# for another id fails explicitly rather than silently recording a
# different branch.
run_taisan submit \
    --intent "smoke replay: end-to-end remote candidate" \
    --verification "git rev-parse --verify HEAD" > "$OUT/logs/submit.json"
SUBMIT_WORK=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1])).get("work_id") or "")' "$OUT/logs/submit.json")
[[ "$SUBMIT_WORK" =~ ^w-[0-9]+$ ]] \
    || { cat "$OUT/logs/submit.json" >&2; die "submit did not return a work id"; }
if [ "$MODE" = capture ] && [ "$SUBMIT_WORK" != "w-$WORKNUM" ]; then
    die "explicit --work-num $WORKNUM conflicts with submitted work id $SUBMIT_WORK"
fi
WORKNUM=${SUBMIT_WORK#w-}
# The publish ref is namespaced by the store's durable identity:
# `work/<store-id>/<work-id>` (#470). The store the submit just created
# carries it — the same identity request validation binds as
# `request.store_id` — and it is checked as a safe ref component
# before it is ever interpolated into a ref name; the interpolated
# name is then validated against git's own ref rules.
INSTALL_ID=$(python3 - "$DB" <<'PY'
import sqlite3, sys
row = sqlite3.connect(sys.argv[1]).execute(
    "SELECT value FROM store_meta WHERE key='store_id'").fetchone()
print(row[0] if row else "")
PY
) || die "could not read store_id from $DB"
[[ "$INSTALL_ID" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] \
    || die "store_id '$INSTALL_ID' is not a safe ref component"
WORK_BRANCH="work/$INSTALL_ID/$SUBMIT_WORK"
git check-ref-format "refs/heads/$WORK_BRANCH" \
    || die "derived work branch 'work/$INSTALL_ID/$SUBMIT_WORK' is not a valid ref name"
if [ "$MODE" = capture ]; then
    # Fail closed: a 404 is proof of absence, an existing ref is the
    # collision this check refuses, and any other lookup failure
    # (auth, network, 5xx) is an explicit error — never silent
    # absence proceeding against a possibly existing branch.
    if REF_LOOKUP=$(GH_TOKEN="$SMOKE_GH_TOKEN" gh api "repos/$REPO/git/ref/heads/$WORK_BRANCH" 2>&1 >/dev/null); then
        die "refs/heads/$WORK_BRANCH already exists on $REPO"
    elif ! printf '%s' "$REF_LOOKUP" | grep -qE 'HTTP 404|"status": ?"404"'; then
        die "ref lookup for refs/heads/$WORK_BRANCH on $REPO failed: $REF_LOOKUP"
    fi
fi
note "submitted work=$SUBMIT_WORK branch=$WORK_BRANCH"

# --- run ---------------------------------------------------------------
stage run
if [ "$MODE" = capture ]; then
    SMOKE_GH_TOKEN="$SMOKE_GH_TOKEN" GH_TOKEN="$SMOKE_GH_TOKEN" \
        "$SR" capture "$RECORDING" --repo "$REPO" -- \
        env SSH_AUTH_SOCK="$AGENT_SOCK" \
        "$TAISAN" "${TAISAN_ARGS[@]}" run --ticks "$TICKS" --interval "$INTERVAL" \
        > "$OUT/logs/run.log" 2>&1 || RUN_RC=$?
else
    WORK_BRANCH_URL=${WORK_BRANCH//\//%2F}
    # Replay never sees the capture credential: the dummy is forced
    # even when the caller's shell still exports SMOKE_GH_TOKEN, and
    # scenarioEnv scrubs and re-binds it inside the scenario again.
    # The recorded base head is a `{base_head}` token too: it rebinds
    # to the seeded stand-in's base ref, so the fixture can never
    # assert a captured base the replay did not actually stand up.
    SMOKE_GH_TOKEN=replay-dummy GH_TOKEN=replay-dummy \
        "$SR" replay "$RECORDING" \
        --bind "produced_head=gitref:$BARE:refs/heads/$WORK_BRANCH" \
        --bind "base_head=gitref:$BARE:refs/heads/$TARGET_BRANCH" \
        --bind "work_branch=literal:$WORK_BRANCH" \
        --bind "work_branch_url=literal:$WORK_BRANCH_URL" \
        --bind "work_id=literal:$SUBMIT_WORK" \
        --served "$OUT/served.json" -- \
        env SSH_AUTH_SOCK="$AGENT_SOCK" \
        GIT_SSL_CAINFO="$OUT/gitserve-ca.pem" \
        "$TAISAN" "${TAISAN_ARGS[@]}" run --ticks "$TICKS" --interval "$INTERVAL" \
        > "$OUT/logs/run.log" 2>&1 || RUN_RC=$?
fi
tail -5 "$OUT/logs/run.log" || true
[ -z "${RUN_RC:-}" ] || die "run failed (rc=$RUN_RC) — see $OUT/logs/run.log"

# --- evidence ---------------------------------------------------------
stage evidence
run_taisan work-detail --work "$SUBMIT_WORK" > "$OUT/work-detail.json"
DETAIL="$OUT/work-detail.json"

if [ "$MODE" = replay ]; then
    PUSHED=$(git -C "$BARE" rev-parse "refs/heads/$WORK_BRANCH" 2>/dev/null || echo MISSING)
    [ "$PUSHED" != MISSING ] || die "replay never pushed $WORK_BRANCH to the stand-in remote"
    BASE=$(git -C "$BARE" rev-parse "refs/heads/$TARGET_BRANCH") \
        || die "stand-in remote has no $TARGET_BRANCH"
else
    PUSHED=$(GH_TOKEN="$SMOKE_GH_TOKEN" gh api "repos/$REPO/git/ref/heads/$WORK_BRANCH" --jq .object.sha)
    BASE=""
fi
note "pushed head: $PUSHED"

python3 - "$MODE" "$DETAIL" "$RECORDING" "$PUSHED" "$SUBMIT_WORK" "$WORK_BRANCH" "$OUT/served.json" "$OUT/evidence.json" "$BASE" <<'PY'
import json, re, sys

(mode, detail_path, rec_path, pushed, work_id, work_branch,
 served_path, evidence_path, base) = sys.argv[1:10]
d = json.load(open(detail_path))
r = d.get("result") or d
rec = json.load(open(rec_path))
errors = []
report = {
    "mode": mode,
    "work_id": work_id,
    "repository": rec.get("repository"),
    "work_branch": work_branch,
    "pushed": pushed,
    "base": base,
    "pull_node": "",
    "pull_number": None,
    "check_uri": "",
    "served_count": None,
    "execution_states": [],
    "outcome_state": "",
    "artifact_evidence_count": 0,
    "errors": [],
}

def obj(value):
    return json.loads(value) if isinstance(value, str) else (value or {})

if r.get("work_id") != work_id:
    errors.append(f"work-detail id {r.get('work_id')} != submitted {work_id}")

created = [i for i in rec["interactions"]
           if i["request"]["method"] == "POST"
           and i["request"]["target"].endswith("/pulls")]
if not created:
    errors.append("recording holds no pull-request create")
    create_body = create_resp = {}
else:
    create = created[0]
    create_body = obj(create["request"].get("body"))
    create_resp = obj(create["response"].get("body"))
    report["pull_node"] = create_resp.get("node_id") or ""
    report["pull_number"] = create_resp.get("number")
    if create["response"].get("status") != 201:
        errors.append(f"recorded pull create status {create['response'].get('status')} != 201")
    if not report["pull_node"] or not report["pull_number"]:
        errors.append("recorded pull create lacks node_id or number")
    expected_head = "{work_branch}" if mode == "replay" else work_branch
    if create_body.get("head") != expected_head:
        errors.append(f"recorded pull head {create_body.get('head')} != {expected_head}")
    # The recorded base is bound to the seeded stand-in, not left as a
    # captured literal: `{base_head}` resolves to the base ref this
    # replay actually stood up, so a captured-base/recording mismatch
    # can never go unnoticed.
    if mode == "replay":
        recorded_base = (create_resp.get("base") or {}).get("sha")
        if recorded_base != "{base_head}":
            errors.append(f"recorded pull base {recorded_base} is not bound as {{base_head}}")

# The observed change request is the PR the replayed run actually
# created, including repository, node id, and display number.
change = r.get("current_change")
if not change or not change[0]:
    errors.append("no change request recorded")
else:
    recorded_pull, head = change[0], change[1]
    repo_ref = recorded_pull.get("repository") or {}
    pid = recorded_pull.get("change_request") or ""
    number = recorded_pull.get("display_number")
    head_obj = head.get("object") if isinstance(head, dict) else head
    if repo_ref.get("repository") != rec.get("repository"):
        errors.append(f"bound repository {repo_ref.get('repository')} != {rec.get('repository')}")
    if pid != report["pull_node"]:
        errors.append(f"bound change {pid} != recorded PR node {report['pull_node']}")
    if number != report["pull_number"]:
        errors.append(f"bound pull number {number} != recorded {report['pull_number']}")
    if head_obj != pushed:
        errors.append(f"recorded change head {head_obj} != pushed {pushed}")

# At least one launched invocation reached Done on the remote executor.
executions = r.get("executions") or []
states = [i.get("invocation_state") for e in executions for i in e.get("requests", [])]
report["execution_states"] = [str(s) for s in states]
if "done" not in [str(s).lower() for s in states]:
    errors.append(f"no completed invocation (states: {states})")
if not any(rq.get("liveness") == "launched" for e in executions for rq in e.get("requests", [])):
    errors.append("no launched remote request row")

# Verification and artifact evidence are part of the success claim.
outcome = r.get("outcome") or {}
report["outcome_state"] = str(outcome.get("state") or outcome.get("code") or "")
if report["outcome_state"] != "succeeded":
    errors.append(f"work outcome is {report['outcome_state'] or 'missing'}, not succeeded")
detail = str(outcome.get("detail") or "")
if pushed not in detail or rec.get("repository", "") not in detail:
    errors.append(f"verification detail does not name pushed head/repository: {detail}")
evidence = r.get("evidence") or []
artifact_rows = [e for e in evidence if str(e).startswith("artifact:")]
report["artifact_evidence_count"] = len(artifact_rows)
if not artifact_rows:
    errors.append(f"no artifact evidence rows ({evidence[:5]})")

# In replay, these checks must be requests this run actually matched,
# not merely entries that exist in the fixture.
served = []
if mode == "replay":
    try:
        served = (json.load(open(served_path)).get("served") or [])
    except Exception as e:
        errors.append(f"replay served report missing/unreadable: {e}")
    report["served_count"] = len(served)
    if not any(x.get("method") == "POST" and x.get("uri", "").endswith("/pulls")
               and x.get("status") == 201 for x in served):
        errors.append("this replay did not serve a pull-request create")
    pull_reads = [x for x in served
                  if x.get("method") == "GET" and re.search(r"/pulls/\d+", x.get("uri", ""))]
    # Exact path-segment match: `/pulls/1312` must not satisfy a read
    # of pull 131 — the number is pinned as a whole path component.
    pull_read_re = re.compile(
        r"/pulls/%s(?:[/?#]|$)" % re.escape(str(report["pull_number"])))
    if not any(pull_read_re.search(x.get("uri", "")) for x in pull_reads):
        errors.append("this replay did not serve a read of the created pull number")
    check_served = [x for x in served
                    if x.get("method") == "GET" and f"/commits/{pushed}/check-runs" in x.get("uri", "")]
    if check_served:
        report["check_uri"] = check_served[-1].get("uri") or ""
        # Served traffic is not evidence of a correct answer — the
        # recorded response this run consumed must carry an accepted
        # status and a non-empty run list bound to the pushed head.
        for x in check_served:
            idx = x.get("interaction")
            try:
                resp = rec["interactions"][idx - 1]["response"]
            except Exception:
                errors.append(f"served check-runs names unknown interaction {idx}")
                continue
            if resp.get("status") != 200:
                errors.append(f"check-runs interaction {idx} recorded status {resp.get('status')} != 200")
                continue
            runs = obj(resp.get("body")).get("check_runs") or []
            if not runs:
                errors.append(f"check-runs interaction {idx} carries an empty run list")
            for run_ in runs:
                if run_.get("head_sha") not in (pushed, "{produced_head}"):
                    errors.append(
                        f"check-runs interaction {idx} run head_sha "
                        f"{run_.get('head_sha')} != pushed {pushed}")
    else:
        errors.append("this replay did not serve check-runs for the pushed head")
    # The run must also have read the base ref `{base_head}` rebinds —
    # the recorded object.sha it was served must be the token, which
    # resolves to the stand-in's real base (never a captured literal).
    target_branch = (create_body.get("base") or "main")
    base_reads = [x for x in served
                  if x.get("method") == "GET"
                  and x.get("uri", "").split("?")[0].endswith(f"/git/ref/heads/{target_branch}")]
    if not base_reads:
        errors.append(f"this replay did not serve a read of the base ref heads/{target_branch}")
    for x in base_reads:
        idx = x.get("interaction")
        try:
            resp = rec["interactions"][idx - 1]["response"]
        except Exception:
            errors.append(f"served base-ref read names unknown interaction {idx}")
            continue
        sha = (obj(resp.get("body")).get("object") or {}).get("sha")
        if sha != "{base_head}":
            errors.append(f"base-ref interaction {idx} recorded object.sha {sha} is not bound as {{base_head}}")
    # The replay must reproduce the whole recorded exchange. Match
    # picks the newest entry for a (method, target, body) key — poll
    # counts are wall-clock dependent, so a recorded request is
    # covered when its key was served; a key never served means the
    # run diverged from what the fixture captured, while a repeat
    # shadowed by its own duplicate is the same call seen again.
    def req_key(entry):
        rq = entry["request"]
        body = rq.get("body")
        norm = (json.dumps(body, sort_keys=True, separators=(",", ":"))
                if body is not None else "")
        return (rq["method"], rq["target"], norm)

    keys = [req_key(i) for i in rec["interactions"]]
    served_keys = set()
    for x in served:
        idx = x.get("interaction")
        if isinstance(idx, int) and 1 <= idx <= len(keys):
            served_keys.add(keys[idx - 1])
    unserved = [i + 1 for i in range(len(keys)) if keys[i] not in served_keys]
    report["unserved_interactions"] = unserved
    if unserved:
        errors.append(
            "recorded request keys never served: "
            f"{unserved[:10]}{'…' if len(unserved) > 10 else ''}")

# The fixture itself must carry a check-runs shape that can bind the
# produced head; in capture the produced SHA is still literal.
checks = [i for i in rec["interactions"]
          if "/check-runs" in i["request"]["target"]
          or "/check-suites" in i["request"]["target"]]
if not checks:
    errors.append("recording holds no check-runs interaction")
elif mode == "replay":
    ok = any("{produced_head}" in i["request"]["target"]
             or "{produced_head}" in json.dumps(i["request"].get("body") or "")
             or "{produced_head}" in json.dumps(i["response"].get("body") or "")
             for i in checks)
    if not ok:
        errors.append("no check-runs interaction binds the produced head")
else:
    ok = any(pushed in i["request"]["target"]
             or pushed in json.dumps(i["request"].get("body") or "")
             or pushed in json.dumps(i["response"].get("body") or "")
             for i in checks)
    if not ok:
        errors.append("no check-runs interaction names the pushed head")

report["errors"] = errors
with open(evidence_path, "w") as f:
    json.dump(report, f, indent=2, sort_keys=True)
    f.write("\n")
if errors:
    for e in errors:
        print("evidence: FAIL:", e, file=sys.stderr)
    sys.exit(1)
print("evidence: ok")
PY

# Slot release: every dispatched request must end acknowledged with its
# WIP bodies reclaimed — the request dir itself is the durable receipt
# and stays (binding/ops/tombstone metadata outlives the run).
UNSETTLED=$(find "$OUT/endpoint/state/requests" -mindepth 1 -maxdepth 1 -type d 2>/dev/null \
    | while read -r req; do
        python3 -c 'import json,sys
try:
    b=json.load(open(sys.argv[1]+"/ack.json"))
    sys.exit(0 if b.get("bodies")=="reclaimed" else 1)
except Exception:
    sys.exit(1)' "$req" || echo "$req"
      done | wc -l | tr -d ' ')
[ "$UNSETTLED" = "0" ] || die "$UNSETTLED endpoint request(s) not acknowledged+reclaimed"
note "endpoint requests acknowledged and bodies reclaimed"

# --- remote cleanup (capture only, opt-in) -----------------------------
if [ "$MODE" = capture ] && [ "$CLEANUP_REMOTE" = 1 ]; then
    stage cleanup
    PR=$(python3 -c 'import json,sys
r=json.load(open(sys.argv[1]))
for i in r["interactions"]:
    if i["request"]["method"]=="POST" and i["request"]["target"].endswith("/pulls"):
        rb=i["response"]["body"]
        print((json.loads(rb) if isinstance(rb,str) else rb).get("number","")); break' "$RECORDING")
    if [ -n "$PR" ]; then
        GH_TOKEN="$SMOKE_GH_TOKEN" gh api -X PATCH "repos/$REPO/pulls/$PR" -f state=closed >/dev/null \
            && note "closed PR #$PR" || note "could not close PR #$PR"
    fi
    GH_TOKEN="$SMOKE_GH_TOKEN" gh api -X DELETE "repos/$REPO/git/refs/heads/$WORK_BRANCH" >/dev/null \
        && note "deleted $WORK_BRANCH" || note "could not delete $WORK_BRANCH"
fi

stage done
printf 'done\n' > "$STAGE_FILE"
note "mode=$MODE complete — artifacts under $OUT"
