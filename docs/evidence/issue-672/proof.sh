#!/bin/bash
# #672 real-Linux/bwrap verification proof — FAIL-before / PASS-after.
# Runs on taisan-vps under ~taisan/i672 (or $I672_ROOT).
# Layout:  new/   = issue-672 working tree (patched build)
#          old/   = base commit 8b59bd05 (pre-#672 build)
#          proof/ = fixture, workspace, provisioned dep cache, runs
#
# Every expectation is asserted — an unexpected status, outcome, or
# refusal class aborts the proof instead of printing through.
set -u
ROOT="${I672_ROOT:-$HOME/i672}"
NEW="$ROOT/new"
OLD="$ROOT/old"
P="$ROOT/proof"
VERIFIER_NEW="$NEW/target/debug/taisan-verifier"
VERIFIER_OLD="$OLD/target/debug/taisan-verifier"
MINT="$NEW/target/debug/examples/mint_verify_spec"
BWRAP=/usr/bin/bwrap
mkdir -p "$P"
cd "$P"

note() { printf '\n=== %s ===\n' "$*"; }
fail() { echo "PROOF-ABORT: $*" >&2; exit 1; }

# Show one run's verification.json summary (status, env, results).
show() {  # $1 = run dir
python3 - "$1" <<'PY'
import json,sys
r=json.load(open(sys.argv[1]+"/verification.json"))
print("status:",r.get("status"),"| refusal:",(r.get("refusal_reason") or "")[:160])
print("env.writable_paths:", r.get("environment",{}).get("writable_paths"))
print("env.dependency_mounts:", json.dumps(r.get("environment",{}).get("dependency_mounts"))[:300])
for i,c in enumerate(r.get("results",[])):
    tail=(c.get("output_tail") or "")[:200].replace(chr(10)," | ")
    print(" cmd",i,":",c.get("outcome"),"exit",c.get("exit_code"),"tail:",tail)
PY
}

# Assert a run's verification.json state: $1=run dir $2=expected status
# $3..= expected per-command outcomes (in order; pass/fail/inconclusive/unavailable).
expect() {  # $1=dir $2=status $3..=outcomes
python3 - "$1" "$2" "${@:3}" <<'PY'
import json,sys
run, want_status, want_outcomes = sys.argv[1], sys.argv[2], sys.argv[3:]
r=json.load(open(run+"/verification.json"))
bad=[]
if r.get("status")!=want_status: bad.append("status %r != %r"%(r.get("status"),want_status))
got=[c.get("outcome") for c in r.get("results",[])]
if list(want_outcomes)!=got: bad.append("outcomes %r != %r"%(got,list(want_outcomes)))
if bad:
    print("EXPECT-FAIL[%s]:"%run, "; ".join(bad)); sys.exit(1)
print("expect ok[%s]: status=%s outcomes=%s"%(run,want_status,got))
PY
}

note "0. fixture: TypeScript project (tracked: package.json, lock, tsconfig, src/)"
rm -rf fixture ws ws-bad prov out-* scratch spec-*.json task-*.json gitconfig verify-*.log
mkdir -p fixture/src
cat > fixture/package.json <<'EOF'
{
  "name": "verify-fixture-672",
  "private": true,
  "version": "0.0.0",
  "scripts": {
    "lint": "tsc --noEmit",
    "test": "tsc && node dist/run.js"
  },
  "devDependencies": { "typescript": "5.6.3" }
}
EOF
cat > fixture/tsconfig.json <<'EOF'
{
  "compilerOptions": { "outDir": "dist", "strict": true, "module": "commonjs", "target": "es2020" },
  "include": ["src"]
}
EOF
cat > fixture/src/index.ts <<'EOF'
export const answer: number = 42;
EOF
cat > fixture/src/run.ts <<'EOF'
import { answer } from "./index";
if (answer !== 42) { throw new Error("bad answer"); }
console.log("verify-ok");
EOF
cat > fixture/.gitignore <<'EOF'
node_modules/
dist/
EOF
cd fixture && npm install --no-audit --no-fund >/dev/null 2>&1 || fail "npm install"
cd "$P"

# produced commit = tracked tree WITHOUT node_modules/dist.
git -C fixture init -q && git -C fixture add -A && git -C fixture -c user.email=v@v -c user.name=v commit -qm fixture
HEAD=$(git -C fixture rev-parse HEAD)
echo "produced_commit=$HEAD"

# The verify workspace: a detached checkout of the produced commit —
# the same shape build_verify_workspace materializes.
git clone -q fixture ws && git -C ws checkout -q --detach "$HEAD"

note "1. provision dependency cache keyed by lockfile digest"
# The key is the commit's blob bytes — `git show <commit>:<key>` —
# never the working-tree file: checkout conversion could rewrite it.
KEY=$( (printf 'verify-dep-key:'; git -C ws show "$HEAD":package-lock.json) | sha256sum | cut -d' ' -f1)
echo "key_sha256=$KEY"
mkdir -p "prov/$KEY"
cp -a fixture/node_modules "prov/$KEY/node_modules"
DEP_ROOT="$P/prov"

printf '[user]\n\tname = v\n\temail = v@v\n' > gitconfig
mkdir -p state scratch

note "2. mint specs through the real launch-path code"
"$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
  --scratch-root "$P/scratch" --out "$P/out-new" --gitconfig "$P/gitconfig" \
  --mask-root "$P/state" --commands 2 --spec-out "$P/spec-new.json" \
  --writable dist --dep node_modules package-lock.json "$DEP_ROOT" \
  || fail "mint new spec"
# Legacy spec = exactly what the pre-#672 launch emitted: argv_prefix only.
python3 -c 'import json,sys; s=json.load(open(sys.argv[1])); json.dump({"format":s["format"],"argv_prefix":s["argv_prefix"]}, open(sys.argv[2],"w"))' \
  spec-new.json spec-old.json || fail "legacy spec"

note "3. task bodies"
mk_task() {  # $1=out $2=extra environment member(s)
python3 - "$1" "$HEAD" "$2" <<'PY'
import json,sys
env={"profile_id":"fixture-verify-contained","egress_hosts":[]}
if sys.argv[3]: env["writable_paths"]=json.loads(sys.argv[3])
task={"format_version":"taisan.executor.verify-task/1",
 "verification_id":"verify/fixture-672","artifact_id":"fixture-672",
 "repository":{"host":"local","repository":"verify-fixture-672"},
 "base_commit":"","produced_commit":sys.argv[2],
 "argv":[["npm","run","lint"],["npm","test"]],
 "environment":env,
 "bounds":{"per_command_timeout_ms":120000,"output_cap_bytes":65536}}
json.dump(task, open(sys.argv[1],"w"))
PY
}
mk_task task-old.json ''
mk_task task-new.json '["dist"]'

note "4. FAIL-before: pre-#672 verifier + legacy spec + produced commit"
"$VERIFIER_OLD" run --task "$P/task-old.json" --workspace "$P/ws" \
  --out "$P/out-old" --enforcement contained --sandbox "$P/spec-old.json"
show out-old
# The w-54/inv-93 defect reproduces: tsc is absent under the
# read-only plan — every command is a genuine non-zero exit.
expect out-old complete fail fail \
  || fail "FAIL-before did not reproduce the read-only defect"
grep -q "tsc" out-old/verify-cmd-0.log || fail "FAIL-before log lacks the toolchain miss"

note "5. PASS-after: patched verifier + declared writable path + dep mount"
"$VERIFIER_NEW" run --task "$P/task-new.json" --workspace "$P/ws" \
  --out "$P/out-new" --enforcement contained --sandbox "$P/spec-new.json"
show out-new
expect out-new complete pass pass || fail "PASS-after did not produce pass/pass"
# dist outputs landed in the supervisor scratch, not the host tree.
[ -e out-new/verify-scratch-1/tree/dist/run.js ] \
  || fail "tsc output missing under the per-command scratch bind"
[ ! -e ws/dist/run.js ] || fail "host workspace carried dist output"

note "5b. per-command independence: cmd0 writes dist/leak, cmd1 must not see it"
python3 - "$HEAD" <<'PY'
import json,sys
task={"format_version":"taisan.executor.verify-task/1",
 "verification_id":"verify/fixture-672-indep","artifact_id":"fixture-672",
 "repository":{"host":"local","repository":"verify-fixture-672"},
 "base_commit":"","produced_commit":sys.argv[1],
 "argv":[["sh","-c","mkdir -p dist && echo leak > dist/leak && node_modules/.bin/tsc --version"],
        ["sh","-c","test ! -e dist/leak"]],
 "environment":{"profile_id":"fixture-verify-contained","egress_hosts":[],"writable_paths":["dist"]},
 "bounds":{"per_command_timeout_ms":120000,"output_cap_bytes":65536}}
json.dump(task, open("task-indep.json","w"))
PY
"$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
  --scratch-root "$P/scratch" --out "$P/out-indep" --gitconfig "$P/gitconfig" \
  --mask-root "$P/state" --commands 2 --spec-out "$P/spec-indep.json" \
  --writable dist --dep node_modules package-lock.json "$DEP_ROOT" || fail "mint indep spec"
"$VERIFIER_NEW" run --task "$P/task-indep.json" --workspace "$P/ws" \
  --out "$P/out-indep" --enforcement contained --sandbox "$P/spec-indep.json"
show out-indep
expect out-indep complete pass pass || fail "independence run did not pass/pass"
[ -f out-indep/verify-scratch-0/tree/dist/leak ] \
  || fail "cmd0 scratch lacks dist/leak — the writable bind never engaged"
[ ! -e out-indep/verify-scratch-1/tree/dist/leak ] \
  || fail "cmd1 scratch saw a sibling command's output — independence broken"

note "5c. negative probes under the real sandbox"
python3 - "$HEAD" <<'PY'
import json,sys
task={"format_version":"taisan.executor.verify-task/1",
 "verification_id":"verify/fixture-672-probe","artifact_id":"fixture-672",
 "repository":{"host":"local","repository":"verify-fixture-672"},
 "base_commit":"","produced_commit":sys.argv[1],
 "argv":[["sh","-c","echo evil >> src/index.ts"],
        ["sh","-c","echo evil > node_modules/evil.js"],
        ["sh","-c","git rev-parse HEAD; git status --porcelain=v2 | head -5; echo GIT_META; ls .git/refs/heads 2>/dev/null | head"]],
 "environment":{"profile_id":"fixture-verify-contained","egress_hosts":[],"writable_paths":["dist"]},
 "bounds":{"per_command_timeout_ms":120000,"output_cap_bytes":65536}}
json.dump(task, open("task-probe.json","w"))
PY
"$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
  --scratch-root "$P/scratch" --out "$P/out-probe" --gitconfig "$P/gitconfig" \
  --mask-root "$P/state" --commands 3 --spec-out "$P/spec-probe.json" \
  --writable dist --dep node_modules package-lock.json "$DEP_ROOT" || fail "mint probe spec"
"$VERIFIER_NEW" run --task "$P/task-probe.json" --workspace "$P/ws" \
  --out "$P/out-probe" --enforcement contained --sandbox "$P/spec-probe.json"
show out-probe
# The mutation attempts ran and were refused by the read-only mounts —
# genuine non-zero exits, never spawn failures.
expect out-probe complete fail fail pass || fail "probe outcomes drifted"
grep -q "evil" ws/src/index.ts && fail "host workspace src/index.ts mutated"
[ -e "prov/$KEY/node_modules/evil.js" ] && fail "dep cache mutated"
echo "host src/index.ts clean; dep cache clean"
grep -q "^$HEAD" out-probe/verify-cmd-2.log \
  || fail "sandboxed git rev-parse HEAD did not resolve the pinned produced commit"

note "5d. declaration-refusal battery (mint-time, before any command)"
for decl in "src" "dist/.." "/abs" ".git" "dist/." "dist//x"; do
  if "$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
      --scratch-root "$P/scratch" --out "$P/out-ref" --gitconfig "$P/gitconfig" \
      --mask-root "$P/state" --commands 1 --spec-out "$P/spec-ref.json" \
      --writable "$decl" 2>$P/mint-err; then
    fail "writable '$decl' was accepted"
  else
    echo "writable '$decl': refused: $(tail -1 $P/mint-err)"
  fi
done
# A dep mount onto a tracked path refuses on the tracked-tree
# collision rule — the provisioned subtree exists so the collision
# check, not the provisioning check, is the refusal under test.
mkdir -p "prov/$KEY/src"
if "$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
    --scratch-root "$P/scratch" --out "$P/out-ref" --gitconfig "$P/gitconfig" \
    --mask-root "$P/state" --commands 1 --spec-out "$P/spec-ref.json" \
    --dep src package-lock.json "$DEP_ROOT" 2>$P/mint-err; then
  fail "dep onto tracked 'src' was accepted"
fi
grep -qi "collides\|tracked" $P/mint-err \
  || fail "dep-onto-tracked refusal came from the wrong check: $(tail -1 $P/mint-err)"
echo "dep onto tracked 'src': refused: $(tail -1 $P/mint-err)"
# unprovisioned dep key → typed refusal
if "$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
    --scratch-root "$P/scratch" --out "$P/out-ref" --gitconfig "$P/gitconfig" \
    --mask-root "$P/state" --commands 1 --spec-out "$P/spec-ref.json" \
    --dep node_modules package-lock.json "$P/prov-empty" 2>$P/mint-err; then
  fail "unprovisioned dep was accepted"
fi
grep -qi "absent" $P/mint-err \
  || fail "unprovisioned dep refusal came from the wrong check: $(tail -1 $P/mint-err)"
echo "unprovisioned dep: refused: $(tail -1 $P/mint-err)"

# Positive case: an untracked path UNDER a tracked directory is
# admitted by design — it shadows nothing (the parent tree stays
# read-only). Prove the declaration resolves AND a command can write
# through the bind into its own scratch.
python3 - "$HEAD" <<'PY'
import json,sys
task={"format_version":"taisan.executor.verify-task/1",
 "verification_id":"verify/fixture-672-srcgen","artifact_id":"fixture-672",
 "repository":{"host":"local","repository":"verify-fixture-672"},
 "base_commit":"","produced_commit":sys.argv[1],
 "argv":[["sh","-c","mkdir -p src/gen && echo nested-ok > src/gen/out.txt"]],
 "environment":{"profile_id":"fixture-verify-contained","egress_hosts":[],"writable_paths":["src/gen"]},
 "bounds":{"per_command_timeout_ms":120000,"output_cap_bytes":65536}}
json.dump(task, open("task-srcgen.json","w"))
PY
"$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
  --scratch-root "$P/scratch" --out "$P/out-srcgen" --gitconfig "$P/gitconfig" \
  --mask-root "$P/state" --commands 1 --spec-out "$P/spec-srcgen.json" \
  --writable src/gen || fail "writable 'src/gen' under tracked 'src' was refused"
"$VERIFIER_NEW" run --task "$P/task-srcgen.json" --workspace "$P/ws" \
  --out "$P/out-srcgen" --enforcement contained --sandbox "$P/spec-srcgen.json"
show out-srcgen
expect out-srcgen complete pass || fail "src/gen run did not pass"
[ -f out-srcgen/verify-scratch-0/tree/src/gen/out.txt ] \
  || fail "src/gen write did not land in the per-command scratch"
[ ! -e ws/src/gen/out.txt ] || fail "host workspace src/ carried output"
echo "writable 'src/gen' (untracked under tracked dir): accepted and isolated"

note "6. genuine negative: real TS error still records fail under correct env"
git -C fixture checkout -q -b bad "$HEAD"
cat > fixture/src/index.ts <<'EOF'
export const answer: number = 42;
export const broken: number = "not a number";
EOF
git -C fixture add -A && git -C fixture -c user.email=v@v -c user.name=v commit -qm "introduce TS2345-class error"
BADHEAD=$(git -C fixture rev-parse HEAD)
git clone -q fixture ws-bad && git -C ws-bad checkout -q --detach "$BADHEAD"
git -C fixture checkout -q main 2>/dev/null || git -C fixture checkout -q master
python3 - "$BADHEAD" <<'PY'
import json,sys
task={"format_version":"taisan.executor.verify-task/1",
 "verification_id":"verify/fixture-672-neg","artifact_id":"fixture-672",
 "repository":{"host":"local","repository":"verify-fixture-672"},
 "base_commit":"","produced_commit":sys.argv[1],
 "argv":[["npm","run","lint"]],
 "environment":{"profile_id":"fixture-verify-contained","egress_hosts":[],"writable_paths":["dist"]},
 "bounds":{"per_command_timeout_ms":120000,"output_cap_bytes":65536}}
json.dump(task, open("task-neg.json","w"))
PY
"$MINT" --workspace "$P/ws-bad" --commit "$BADHEAD" --bwrap "$BWRAP" \
  --scratch-root "$P/scratch" --out "$P/out-neg" --gitconfig "$P/gitconfig" \
  --mask-root "$P/state" --commands 1 --spec-out "$P/spec-neg.json" \
  --writable dist --dep node_modules package-lock.json "$DEP_ROOT" || fail "mint neg spec"
"$VERIFIER_NEW" run --task "$P/task-neg.json" --workspace "$P/ws-bad" \
  --out "$P/out-neg" --enforcement contained --sandbox "$P/spec-neg.json"
show out-neg
expect out-neg complete fail || fail "genuine TS error did not record a fail outcome"
grep -q "error TS" out-neg/verify-cmd-0.log \
  || fail "negative run lacks a real TypeScript diagnostic"

note "7. hygiene-runner honesty: writable declaration refused uncontained"
# The verifier writes evidence into a caller-created out dir — the
# launch owns that create; mint is never invoked for this run.
mkdir -p out-hyg
"$VERIFIER_NEW" run --task "$P/task-new.json" --workspace "$P/ws" \
  --out "$P/out-hyg" --enforcement hygiene
show out-hyg
expect out-hyg refused || fail "hygiene run with a declaration was not refused"

note "PROOF PASS: all expectations held"
