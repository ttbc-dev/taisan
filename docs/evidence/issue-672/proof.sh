#!/bin/bash
# #672 real-Linux/bwrap verification proof — FAIL-before / PASS-after.
# Runs on taisan-vps under ~taisan/i672 (or $I672_ROOT).
# Layout:  new/   = issue-672 working tree (patched build)
#          old/   = base commit 8b59bd05 (pre-#672 build)
#          proof/ = fixture, workspace, provisioned dep cache, runs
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
if (answer !== 42) { process.exit(3); }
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
KEY=$( (printf 'verify-dep-key:'; cat ws/package-lock.json) | sha256sum | cut -d' ' -f1)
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
  --writable dist --dep "node_modules=package-lock.json=$DEP_ROOT" \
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
echo "exit=$?"
python3 -c 'import json; r=json.load(open("out-old/verification.json"));
print("status:",r.get("status"));
[print(" cmd",i,":",c.get("outcome"),"exit",c.get("exit_code"),"tail:",(c.get("output_tail") or "")[:200].replace(chr(10)," | ")) for i,c in enumerate(r.get("commands",[]))]' \
  || sed -n '1,40p' out-old/verification.json

note "5. PASS-after: patched verifier + declared writable path + dep mount"
"$VERIFIER_NEW" run --task "$P/task-new.json" --workspace "$P/ws" \
  --out "$P/out-new" --enforcement contained --sandbox "$P/spec-new.json"
echo "exit=$?"
python3 -c 'import json; r=json.load(open("out-new/verification.json"));
print("status:",r.get("status"));
print("env.writable_paths:", r.get("environment",{}).get("writable_paths"));
print("env.dependency_mounts:", json.dumps(r.get("environment",{}).get("dependency_mounts"))[:300]);
[print(" cmd",i,":",c.get("outcome"),"exit",c.get("exit_code"),"tail:",(c.get("output_tail") or "")[:200].replace(chr(10)," | ")) for i,c in enumerate(r.get("commands",[]))]' \
  || sed -n '1,60p' out-new/verification.json

note "5b. per-command independence: cmd0 writes dist/leak, cmd1 must not see it"
python3 - "$HEAD" <<'PY'
import json,sys
task={"format_version":"taisan.executor.verify-task/1",
 "verification_id":"verify/fixture-672-indep","artifact_id":"fixture-672",
 "repository":{"host":"local","repository":"verify-fixture-672"},
 "base_commit":"","produced_commit":sys.argv[1],
 "argv":[["sh","-c","mkdir -p dist && echo leak > dist/leak && tsc --version"],
        ["sh","-c","test ! -e dist/leak"]],
 "environment":{"profile_id":"fixture-verify-contained","egress_hosts":[],"writable_paths":["dist"]},
 "bounds":{"per_command_timeout_ms":120000,"output_cap_bytes":65536}}
json.dump(task, open("task-indep.json","w"))
PY
"$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
  --scratch-root "$P/scratch" --out "$P/out-indep" --gitconfig "$P/gitconfig" \
  --mask-root "$P/state" --commands 2 --spec-out "$P/spec-indep.json" \
  --writable dist --dep "node_modules=package-lock.json=$DEP_ROOT" || fail "mint indep spec"
"$VERIFIER_NEW" run --task "$P/task-indep.json" --workspace "$P/ws" \
  --out "$P/out-indep" --enforcement contained --sandbox "$P/spec-indep.json"
python3 -c 'import json; r=json.load(open("out-indep/verification.json"));
[print(" cmd",i,":",c.get("outcome"),"exit",c.get("exit_code")) for i,c in enumerate(r.get("commands",[]))]'
grep -l leak out-indep/verify-scratch-0/tree/dist/leak 2>/dev/null && echo "cmd0 scratch has dist/leak (host-side)"
[ -e out-indep/verify-scratch-1/tree/dist/leak ] && echo "LEAK: cmd1 saw sibling output" || echo "cmd1 scratch has no leak (isolated)"

note "5c. negative probes under the real sandbox"
python3 - "$HEAD" <<'PY'
import json,sys
task={"format_version":"taisan.executor.verify-task/1",
 "verification_id":"verify/fixture-672-probe","artifact_id":"fixture-672",
 "repository":{"host":"local","repository":"verify-fixture-672"},
 "base_commit":"","produced_commit":sys.argv[1],
 "argv":[["sh","-c","echo evil >> src/index.ts"],
        ["sh","-c","echo evil > node_modules/evil.js"],
        ["sh","-c","git status --porcelain=v2 | head -5; echo GIT_META; ls .git/refs/heads 2>/dev/null | head"]],
 "environment":{"profile_id":"fixture-verify-contained","egress_hosts":[],"writable_paths":["dist"]},
 "bounds":{"per_command_timeout_ms":120000,"output_cap_bytes":65536}}
json.dump(task, open("task-probe.json","w"))
PY
"$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
  --scratch-root "$P/scratch" --out "$P/out-probe" --gitconfig "$P/gitconfig" \
  --mask-root "$P/state" --commands 3 --spec-out "$P/spec-probe.json" \
  --writable dist --dep "node_modules=package-lock.json=$DEP_ROOT" || fail "mint probe spec"
"$VERIFIER_NEW" run --task "$P/task-probe.json" --workspace "$P/ws" \
  --out "$P/out-probe" --enforcement contained --sandbox "$P/spec-probe.json"
python3 -c 'import json; r=json.load(open("out-probe/verification.json"));
[print(" cmd",i,":",c.get("outcome"),"exit",c.get("exit_code"),"tail:",(c.get("output_tail") or "")[:300].replace(chr(10)," | ")) for i,c in enumerate(r.get("commands",[]))]'
grep -q "evil" ws/src/index.ts && echo "HOST WORKSPACE MUTATED" || echo "host src/index.ts clean"
[ -e "prov/$KEY/node_modules/evil.js" ] && echo "DEP CACHE MUTATED" || echo "dep cache clean"

note "5d. declaration-refusal battery (mint-time, before any command)"
for decl in "src" "src/x" "dist/.." "/abs" ".git" "dist/." "dist//x"; do
  if "$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
      --scratch-root "$P/scratch" --out "$P/out-ref" --gitconfig "$P/gitconfig" \
      --mask-root "$P/state" --commands 1 --spec-out "$P/spec-ref.json" \
      --writable "$decl" 2>/tmp/mint-err; then
    echo "writable '$decl': ACCEPTED (BAD)"
  else
    echo "writable '$decl': refused: $(tail -1 /tmp/mint-err)"
  fi
done
# tracked-ancestor shadow: 'src' is a tracked dir; also 'node_modules' dep onto tracked?
if "$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
    --scratch-root "$P/scratch" --out "$P/out-ref" --gitconfig "$P/gitconfig" \
    --mask-root "$P/state" --commands 1 --spec-out "$P/spec-ref.json" \
    --dep "src=package-lock.json=$DEP_ROOT" 2>/tmp/mint-err; then
  echo "dep onto tracked 'src': ACCEPTED (BAD)"
else
  echo "dep onto tracked 'src': refused: $(tail -1 /tmp/mint-err)"
fi
# unprovisioned dep key → typed refusal
if "$MINT" --workspace "$P/ws" --commit "$HEAD" --bwrap "$BWRAP" \
    --scratch-root "$P/scratch" --out "$P/out-ref" --gitconfig "$P/gitconfig" \
    --mask-root "$P/state" --commands 1 --spec-out "$P/spec-ref.json" \
    --dep "node_modules=package-lock.json=$P/prov-empty" 2>/tmp/mint-err; then
  echo "unprovisioned dep: ACCEPTED (BAD)"
else
  echo "unprovisioned dep: refused: $(tail -1 /tmp/mint-err)"
fi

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
  --writable dist --dep "node_modules=package-lock.json=$DEP_ROOT" || fail "mint neg spec"
"$VERIFIER_NEW" run --task "$P/task-neg.json" --workspace "$P/ws-bad" \
  --out "$P/out-neg" --enforcement contained --sandbox "$P/spec-neg.json"
python3 -c 'import json; r=json.load(open("out-neg/verification.json"));
print("status:",r.get("status"));
[print(" cmd",i,":",c.get("outcome"),"exit",c.get("exit_code"),"tail:",(c.get("output_tail") or "")[:400].replace(chr(10)," | ")) for i,c in enumerate(r.get("commands",[]))]'

note "7. hygiene-runner honesty: writable declaration refused uncontained"
"$VERIFIER_NEW" run --task "$P/task-new.json" --workspace "$P/ws" \
  --out "$P/out-hyg" --enforcement hygiene
python3 -c 'import json; r=json.load(open("out-hyg/verification.json"));
print("status:",r.get("status"),"| reason:",(r.get("refusal_reason") or "")[:160])'

note "done"
