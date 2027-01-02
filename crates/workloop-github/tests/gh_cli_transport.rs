//! Contract coverage for [`GhCliApi`] — the `gh` CLI transport — driven
//! entirely by stub `gh` executables. No test here touches the network:
//! each stub is a shell script that answers `gh api` argv with canned
//! JSON, canned HTTP diagnostics, or transport-level failures, which is
//! what makes the failure-mode surface (refusal, lost response, stale
//! guard, spawn failure, timeout) deterministically testable — the
//! property the live evidence run depends on.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use workloop_core::identity::{
    ChangeRequestId, CredentialRef, HostInstanceId, IssueId, IssueRef, RepositoryId, RepositoryRef,
};
use workloop_core::observation::{CheckConclusion, IssueState};
use workloop_github::adapter::GitHubAdapter;
use workloop_github::api::{ApiError, GitHubApi, PermissionEvidence, ReadyAttribution};
use workloop_github::credential::{
    AccessLevel, OsProviders, ResolvedCredential, resolve_credential,
};
use workloop_github::gh_cli::GhCliApi;

fn repository() -> RepositoryRef {
    RepositoryRef::new(
        HostInstanceId::trusted("install-u36e"),
        RepositoryId::trusted("owner/repo"),
    )
}

fn change_id() -> ChangeRequestId {
    ChangeRequestId::trusted("PR_node_1")
}

/// Write an executable stub `gh` script into `dir` and return its
/// path. `body` is the script's case logic; the harness prepends the
/// argv/stdin log lines every stub shares.
fn stub_gh(dir: &Path, name: &str, body: &str) -> PathBuf {
    let path = dir.join(name);
    let dir_display = dir.display();
    let script = format!(
        "#!/bin/sh\nlog=\"{dir_display}/calls.log\"\nstdin_file=\"{dir_display}/stdin.json\"\necho \"$@\" >> \"$log\"\ncat > \"$stdin_file\" 2>/dev/null || true\n{body}"
    );
    // Write-then-rename: executing a file whose inode was just opened
    // for writing fails ETXTBUSY on Linux; the renamed inode never was.
    let tmp = dir.join(format!("{name}.tmp"));
    fs::write(&tmp, script).unwrap();
    let mut perms = fs::metadata(&tmp).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&tmp, perms).unwrap();
    fs::rename(&tmp, &path).unwrap();
    path
}

fn tempdir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("gh-cli-test-{}-{}", tag, std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn calls(dir: &Path) -> String {
    fs::read_to_string(dir.join("calls.log")).unwrap_or_default()
}

fn stdin_json(dir: &Path) -> String {
    fs::read_to_string(dir.join("stdin.json")).unwrap_or_default()
}

/// Write an executable stub `git` into `dir`: argv lines go to
/// `git-calls.log` and the child's environment to `git-env.log`, so
/// tests assert both the push shape and the credential hygiene.
fn stub_git(dir: &Path, body: &str) -> PathBuf {
    let path = dir.join("git");
    let dir_display = dir.display();
    let script = format!(
        "#!/bin/sh\nlog=\"{dir_display}/git-calls.log\"\nenv_file=\"{dir_display}/git-env.log\"\necho \"$@\" >> \"$log\"\nenv > \"$env_file\"\n{body}"
    );
    let tmp = dir.join("git.tmp");
    fs::write(&tmp, script).unwrap();
    let mut perms = fs::metadata(&tmp).unwrap().permissions();
    perms.set_mode(0o755);
    fs::set_permissions(&tmp, perms).unwrap();
    fs::rename(&tmp, &path).unwrap();
    path
}

fn git_calls(dir: &Path) -> String {
    fs::read_to_string(dir.join("git-calls.log")).unwrap_or_default()
}

fn git_env(dir: &Path) -> String {
    fs::read_to_string(dir.join("git-env.log")).unwrap_or_default()
}

#[test]
fn the_adapter_composes_over_the_transport() {
    // Compile-level proof the seam holds: the real adapter runs
    // unchanged over the gh transport.
    let _adapter: GitHubAdapter<GhCliApi> = GitHubAdapter::new(GhCliApi::new());
}

#[test]
fn read_branch_returns_the_head_and_none_on_404() {
    let dir = tempdir("read-branch");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo '{"ref":"refs/heads/b","object":{"sha":"aaa111","type":"commit"}}' ;;
  repos/owner/repo/git/ref/heads/absent) echo 'gh: Not Found (HTTP 404)' >&2; exit 1 ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();
    assert_eq!(
        api.read_branch(&repo, "b").unwrap(),
        Some("aaa111".to_string())
    );
    assert_eq!(api.read_branch(&repo, "absent").unwrap(), None);
}

#[test]
fn read_repository_follows_the_default_branch() {
    let dir = tempdir("read-repo");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo) echo '{"default_branch":"trunk"}' ;;
  repos/owner/repo/git/ref/heads/trunk) echo '{"object":{"sha":"def456"}}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    assert_eq!(
        api.read_repository(&repository()).unwrap(),
        Some("def456".to_string())
    );
}

#[test]
fn write_ref_refuses_a_stale_head_before_any_write() {
    let dir = tempdir("stale-head");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo '{"object":{"sha":"moved999"}}' ;;
esac
exit 0
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let err = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap_err();
    assert_eq!(
        err,
        ApiError::Refused {
            reason: "stale_head".into()
        },
        "the guarded write must refuse with the stale_head reason the adapter matches"
    );
    assert!(
        !calls(&dir).contains("PATCH") && !calls(&dir).contains("POST"),
        "no write may be issued after the guard fails: {}",
        calls(&dir)
    );
}

#[test]
fn write_ref_patches_with_force_false_when_the_guard_holds() {
    let dir = tempdir("guarded-write");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/git/ref/heads/b)
    if [ "$4" = "PATCH" ]; then echo '{"object":{"sha":"new000"}}'; else echo '{"object":{"sha":"expected111"}}'; fi ;;
  repos/owner/repo/git/refs/heads/b) echo '{"object":{"sha":"new000"}}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let head = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap();
    assert_eq!(head, "new000");
    let body = stdin_json(&dir);
    assert!(
        body.contains("\"force\":false") && body.contains("\"sha\":\"new000\""),
        "the PATCH must carry the new sha with server-side ff enforcement: {body}"
    );
}

#[test]
fn write_ref_creates_the_ref_when_the_branch_is_absent() {
    let dir = tempdir("create-ref");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/git/ref/heads/new-branch) echo 'gh: Not Found (HTTP 404)' >&2; exit 1 ;;
  repos/owner/repo/git/refs) echo '{"ref":"refs/heads/new-branch","object":{"sha":"seed000"}}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let head = api
        .write_ref(&repository(), "new-branch", "seed000", None)
        .unwrap();
    assert_eq!(head, "seed000");
    let log = calls(&dir);
    assert!(
        log.contains("git/refs"),
        "create path posts git/refs: {log}"
    );
    assert!(
        stdin_json(&dir).contains("refs/heads/new-branch"),
        "the create body names the full ref"
    );
}

#[test]
fn write_ref_maps_4xx_to_refused_and_5xx_to_unknown() {
    let dir = tempdir("write-classes");
    // The stub reads its failure mode from a file the test rewrites —
    // no process-env mutation, so parallel tests cannot race it.
    fs::write(dir.join("mode.txt"), "422").unwrap();
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo '{"object":{"sha":"expected111"}}' ;;
  repos/owner/repo/git/refs/heads/b)
    if [ "$4" = "PATCH" ]; then
      mode=$(cat "MODE_FILE" 2>/dev/null || echo 422)
      case "$mode" in
        422) echo 'gh: Validation Failed (HTTP 422)' >&2; exit 1 ;;
        500) echo 'gh: Server Error (HTTP 500)' >&2; exit 1 ;;
      esac
    fi ;;
esac
exit 0
"#,
    );
    // Rewrite the placeholder with the real mode-file path.
    let script = fs::read_to_string(&gh)
        .unwrap()
        .replace("MODE_FILE", &format!("{}", dir.join("mode.txt").display()));
    fs::write(&gh, script).unwrap();
    // 422 → definite refusal (head still matches, so not stale_head).
    let mut api = GhCliApi::with_gh(&gh);
    let err = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap_err();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "a 422 is a definite refusal: {err:?}"
    );
    assert_ne!(
        err,
        ApiError::Refused {
            reason: "stale_head".into()
        },
        "a non-guard 422 must not masquerade as stale_head"
    );
    // 500 → unknown: the write may have landed.
    fs::write(dir.join("mode.txt"), "500").unwrap();
    let mut api = GhCliApi::with_gh(&gh);
    let err = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap_err();
    assert!(
        matches!(err, ApiError::Unknown { .. }),
        "a 5xx is unknown, never a failed claim: {err:?}"
    );
}

#[test]
fn transport_failures_classify_honestly() {
    let dir = tempdir("failure-classes");
    // Spawn failure: the binary does not exist — definite no-effect.
    let mut api = GhCliApi::with_gh(dir.join("no-such-gh"));
    let err = api.read_branch(&repository(), "b").unwrap_err();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "a spawn failure never reached the host: {err:?}"
    );

    // Transport-level failure with no HTTP status — the request may
    // have been issued: unknown.
    let gh = stub_gh(
        &dir,
        "gh",
        "echo 'dial tcp: connection reset by peer' >&2\nexit 1\n",
    );
    let mut api = GhCliApi::with_gh(gh);
    let err = api.read_branch(&repository(), "b").unwrap_err();
    assert!(
        matches!(err, ApiError::Unknown { .. }),
        "a lost transport response is unknown: {err:?}"
    );

    // A garbled success body is unknown — the answer cannot be trusted.
    let gh = stub_gh(&dir, "gh2", "echo 'this is not json'\nexit 0\n");
    let mut api = GhCliApi::with_gh(gh);
    let err = api.read_branch(&repository(), "b").unwrap_err();
    assert!(
        matches!(err, ApiError::Unknown { .. }),
        "an unparseable response is unknown: {err:?}"
    );
}

#[test]
fn a_hung_transport_times_out_as_unknown() {
    let dir = tempdir("timeout");
    let gh = stub_gh(&dir, "gh", "sleep 30\nexit 0\n");
    let mut api = GhCliApi::with_gh(gh).with_timeout(std::time::Duration::from_millis(200));
    let err = api.read_branch(&repository(), "b").unwrap_err();
    assert!(
        matches!(err, ApiError::Unknown { .. }),
        "a timed-out call is unknown, not a hang: {err:?}"
    );
}

#[test]
fn no_credential_value_reaches_argv() {
    let dir = tempdir("secret-hygiene");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo '{"object":{"sha":"aaa111"}}' ;;
esac
"#,
    );
    // SAFETY: the variable is set and removed within this test only;
    // no other test reads GH_TOKEN, and the child inherits the
    // environment snapshot at spawn.
    unsafe { std::env::set_var("GH_TOKEN", "ghp_supersecretvalue123") };
    let mut api = GhCliApi::with_gh(gh);
    api.read_branch(&repository(), "b").unwrap();
    unsafe { std::env::remove_var("GH_TOKEN") };
    let log = calls(&dir);
    assert!(
        !log.contains("ghp_supersecretvalue123"),
        "the token must never appear in argv: {log}"
    );
}

#[test]
fn a_non_slug_repository_is_refused_before_any_subprocess() {
    let dir = tempdir("bad-slug");
    let gh = stub_gh(&dir, "gh", "exit 0\n");
    let mut api = GhCliApi::with_gh(gh);
    let repo = RepositoryRef::new(
        HostInstanceId::trusted("install-u36e"),
        RepositoryId::trusted("not-a-slug"),
    );
    let err = api.read_branch(&repo, "b").unwrap_err();
    assert!(matches!(err, ApiError::Refused { .. }));
    assert!(calls(&dir).is_empty(), "no subprocess for a bad slug");
}

#[test]
fn unsafe_names_are_refused_before_any_subprocess() {
    let dir = tempdir("bad-names");
    let gh = stub_gh(&dir, "gh", "exit 0\n");
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();

    // Branch names that could reach a request path or query.
    for branch in ["a?b", "a&state=closed", "a#frag", "a%2e%2e", "a b", ""] {
        for result in [
            api.read_branch(&repo, branch).map(|_| ()),
            api.write_ref(&repo, branch, "new000", None).map(|_| ()),
            api.list_pulls_on_branch(&repo, branch, Some("want1"))
                .map(|_| ()),
        ] {
            assert!(
                matches!(result, Err(ApiError::Refused { .. })),
                "branch {branch:?} must refuse before any subprocess"
            );
        }
    }
    // Revisions interpolated into request paths.
    for revision in ["a?b", "a/b?c", "a#x", "a&x=1", ""] {
        assert!(matches!(
            api.check_runs(&repo, revision),
            Err(ApiError::Refused { .. })
        ));
        assert!(matches!(
            api.contains_revision(&repo, revision, "ok1"),
            Err(ApiError::Refused { .. })
        ));
        assert!(matches!(
            api.write_ref(&repo, "b", revision, None),
            Err(ApiError::Refused { .. })
        ));
    }
    // Markers that could break out of the HTML-comment envelope.
    assert!(matches!(
        api.comment_on_pull(&repo, &change_id(), "x-->", "b"),
        Err(ApiError::Refused { .. })
    ));
    assert!(calls(&dir).is_empty(), "no subprocess for unsafe input");
}

#[test]
fn open_pull_maps_the_remote_pull_identity() {
    let dir = tempdir("open-pull");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/pulls) echo '{"node_id":"PR_node_9","number":9,"state":"open","merged":false,"title":"t","body":"b","head":{"sha":"h1","ref":"feature/x"},"base":{"ref":"main"}}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(&gh);
    let pull = api
        .open_pull(&repository(), "feature/x", "main", "t", "b")
        .unwrap();
    assert_eq!(pull.id, "PR_node_9", "the stable node id is the identity");
    assert_eq!(pull.display_number, 9);
    assert_eq!(pull.head_sha, "h1");
    assert_eq!(pull.source_branch, "feature/x");
    assert_eq!(pull.target_branch, "main");
    // The request body carried the PR fields, never a credential.
    let body = stdin_json(&dir);
    assert!(body.contains("feature/x") && body.contains("main"));
}

#[test]
fn comment_marker_round_trips_through_find_comment() {
    let dir = tempdir("comment-marker");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  graphql) echo '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}' ;;
  repos/owner/repo/issues/7/comments)
    if echo "$@" | grep -q -- '--paginate'; then
      # printf, not echo: BSD echo would expand the \n escapes into
      # raw control characters and corrupt the JSON.
      printf '%s\n' '[[{"id":41,"body":"hello\n\n<!-- workloop:m1 -->"},{"id":42,"body":"other"}]]'
    else
      echo '{"id":41,"body":"echoed"}'
    fi ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();
    let change = change_id();

    // Post: the marker rides inside the body as an HTML comment.
    api.comment_on_pull(&repo, &change, "workloop:m1", "hello")
        .unwrap();
    let posted = stdin_json(&dir);
    assert!(
        posted.contains("<!-- workloop:m1 -->"),
        "the posted body carries the marker envelope: {posted}"
    );

    // Find: the envelope locates the stored comment after a lost
    // response.
    let found = api
        .find_comment(&repo, &change, "workloop:m1", None)
        .unwrap();
    let found = found.expect("the marked comment reconciles by marker");
    assert_eq!(found.comment_id, "41");
    assert!(found.body.contains("<!-- workloop:m1 -->"));

    // An absent marker finds nothing — never an adoption.
    assert!(
        api.find_comment(&repo, &change, "workloop:other", None)
            .unwrap()
            .is_none()
    );
}

#[test]
fn find_comment_ignores_an_embedded_marker_outside_the_trailing_envelope() {
    let dir = tempdir("comment-marker-tail");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  graphql) echo '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}' ;;
  repos/owner/repo/issues/7/comments)
    if echo "$@" | grep -q -- '--paginate'; then
      printf '%s
' '[[{"id":41,"user":{"login":"pub-agent"},"body":"resolution: acknowledge_many\nevidenc: attention class <!-- shadow-status --> under work w-1\n\n<!-- wl-review-resolution-r1 -->"},{"id":42,"user":{"login":"pub-agent"},"body":"<!-- shadow-status -->\n🤖 **Shadow review status**\n\n<!-- shadow-status -->"}]]'
    fi ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();
    let change = change_id();
    let found = api
        .find_comment(&repo, &change, "shadow-status", Some("pub-agent"))
        .unwrap()
        .expect("the trailing-envelope status comment is found");
    assert_eq!(
        found.comment_id, "42",
        "an embedded `<!-- shadow-status -->` in the earlier resolution comment is never adopted"
    );
    assert!(found.body.ends_with("\n\n<!-- shadow-status -->"));
}

#[test]
fn issue_comments_returns_the_typed_comment_rows() {
    let dir = tempdir("issue-comments");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  graphql) echo '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}' ;;
  repos/owner/repo/issues/7/comments)
    if echo "$@" | grep -q -- '--paginate'; then
      echo '[[{"id":41,"body":"hello","user":{"login":"alice"}},{"id":42,"body":"second"}]]'
    fi ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let comments = api.issue_comments(&repository(), &change_id()).unwrap();
    assert_eq!(comments.len(), 2);
    assert_eq!(comments[0].comment_id, "41");
    assert_eq!(comments[0].body, "hello");
    assert_eq!(comments[0].author, "alice");
    assert_eq!(comments[1].comment_id, "42");
    assert_eq!(comments[1].body, "second");
    assert_eq!(comments[1].author, "");
}

#[test]
fn issue_comments_fails_closed_on_a_malformed_comment_id() {
    for (tag, payload) in [
        ("missing", r#"[[{"body":"no id"}]]"#),
        ("string", r#"[[{"id":"41","body":"string id"}]]"#),
        ("object", r#"[[{"id":{"x":1},"body":"object id"}]]"#),
    ] {
        let dir = tempdir(&format!("issue-comments-malformed-{tag}"));
        let gh = stub_gh(
            &dir,
            "gh",
            &format!(
                r#"
case "$2" in
  graphql) echo '{{"data":{{"node":{{"number":7,"repository":{{"owner":{{"login":"owner"}},"name":"repo"}}}}}}}}' ;;
  repos/owner/repo/issues/7/comments)
    if echo "$@" | grep -q -- '--paginate'; then
      printf '%s\n' '{payload}'
    fi ;;
esac
"#
            ),
        );
        let mut api = GhCliApi::with_gh(gh);
        assert!(
            matches!(
                api.issue_comments(&repository(), &change_id()),
                Err(ApiError::Unknown { .. })
            ),
            "malformed id case {tag} must fail closed as Unknown"
        );
    }
}

#[test]
fn a_node_id_from_another_repository_is_refused() {
    let dir = tempdir("foreign-node");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$1 $2" in
  "api graphql") echo '{"data":{"node":{"number":7,"repository":{"owner":{"login":"someone"},"name":"else"}}}}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let err = api.read_pull(&repository(), &change_id()).unwrap_err();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "a foreign node id is a definite refusal, never a wrong-repo read: {err:?}"
    );
}

#[test]
fn reviews_and_findings_join_the_review_commit() {
    let dir = tempdir("reviews");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  graphql) echo '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}' ;;
  repos/owner/repo/pulls/7/reviews)
    if echo "$@" | grep -q -- '--paginate'; then
      echo '[[{"id":100,"commit_id":"rev-a","state":"CHANGES_REQUESTED","body":"fix it","user":{"login":"rev1"}}]]'
    fi ;;
  repos/owner/repo/pulls/7/comments)
    if echo "$@" | grep -q -- '--paginate'; then
      echo '[[{"id":55,"pull_request_review_id":100,"path":"src/a.rs","line":12,"body":"inline","original_commit_id":"rev-x"},{"id":56,"pull_request_review_id":100,"in_reply_to_id":55,"path":"src/a.rs","line":12,"body":"reply","original_commit_id":"rev-x"}]]'
    fi ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();
    let change = change_id();

    let reviews = api.reviews(&repo, &change).unwrap();
    assert_eq!(reviews.len(), 1);
    assert_eq!(reviews[0].commit_sha, "rev-a");
    assert!(reviews[0].changes_requested);
    assert_eq!(reviews[0].author, "rev1");

    let findings = api.review_findings(&repo, &change).unwrap();
    assert_eq!(findings.len(), 2);
    assert_eq!(findings[0].finding_id, "55");
    assert_eq!(findings[0].review_id, "100");
    // The finding's commit is its review's examined revision — not
    // the comment's own original_commit_id fallback.
    assert_eq!(findings[0].commit_sha, "rev-a");
    assert_eq!(findings[0].path.as_deref(), Some("src/a.rs"));
    assert_eq!(findings[0].line, Some(12));
    assert!(!findings[0].is_reply);
    assert_eq!(findings[1].finding_id, "56");
    assert!(findings[1].is_reply, "in_reply_to_id marks a reply");
}

#[test]
fn check_runs_map_status_and_conclusion() {
    let dir = tempdir("checks");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/commits/head1/check-runs*)
    if echo "$@" | grep -q -- '--paginate'; then
      echo '[{"total_count":3,"check_runs":[{"id":1,"name":"ci","head_sha":"head1","status":"completed","conclusion":"success","app":{"slug":"github-actions"}},{"id":2,"name":"lint","head_sha":"head1","status":"completed","conclusion":"failure","app":{"slug":"github-actions"}},{"id":3,"name":"pending","head_sha":"head1","status":"in_progress","conclusion":null,"app":{"slug":"other"}}]}]'
    fi ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let runs = api.check_runs(&repository(), "head1").unwrap();
    assert_eq!(runs.len(), 3);
    assert_eq!(runs[0].conclusion, CheckConclusion::Success);
    assert_eq!(runs[0].producer, "github-actions");
    assert_eq!(runs[1].conclusion, CheckConclusion::Failure);
    assert_eq!(runs[2].conclusion, CheckConclusion::Pending);
    assert!(runs.iter().all(|r| r.head_sha == "head1"));
}

#[test]
fn contains_revision_maps_the_compare_status() {
    let dir = tempdir("compare");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/compare/a...b) echo '{"status":"ahead"}' ;;
  repos/owner/repo/compare/a...c) echo '{"status":"diverged"}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();
    assert!(api.contains_revision(&repo, "a", "b").unwrap());
    assert!(!api.contains_revision(&repo, "a", "c").unwrap());
}

/// Issue #450: a produced commit that is not pushed yet makes the
/// compare read 404 — "commit unknown to the remote" is a definite
/// not-contained, so a divergent republish reconciles to `Absent` and
/// the leased write proceeds. Only the read itself failing may error.
#[test]
fn contains_revision_treats_an_unknown_revision_as_absent_not_failed() {
    let dir = tempdir("compare-404");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/compare/new1...head9) echo 'gh: Not Found (HTTP 404)' >&2; exit 1 ;;
  repos/owner/repo/compare/a...broken) echo 'gh: Server Error (HTTP 500)' >&2; exit 1 ;;
  repos/owner/repo/compare/a...denied) echo 'gh: Forbidden (HTTP 403)' >&2; exit 1 ;;
  repos/owner/repo/compare/a...lost) echo 'gh: connection reset' >&2; exit 1 ;;
  repos/owner/repo/compare/a...empty) echo '{}' ;;
  repos/owner/repo/compare/a...odd) echo '{"status":"unrelated"}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();
    assert!(
        !api.contains_revision(&repo, "new1", "head9").unwrap(),
        "a revision the remote does not know is a definite absence"
    );
    assert!(
        matches!(
            api.contains_revision(&repo, "a", "broken"),
            Err(ApiError::Unknown { .. })
        ),
        "a server-side failure stays an unreadable read"
    );
    assert!(
        matches!(
            api.contains_revision(&repo, "a", "denied"),
            Err(ApiError::Refused { .. })
        ),
        "a non-404 refusal is not an absence"
    );
    assert!(
        matches!(
            api.contains_revision(&repo, "a", "lost"),
            Err(ApiError::Unknown { .. })
        ),
        "a lost response is never an absence"
    );
    assert!(
        matches!(
            api.contains_revision(&repo, "a", "empty"),
            Err(ApiError::Unknown { .. })
        ),
        "a 200 without a comparison status is malformed, not 'absent'"
    );
    assert!(
        matches!(
            api.contains_revision(&repo, "a", "odd"),
            Err(ApiError::Unknown { .. })
        ),
        "an undecidable comparison status is malformed, not 'absent'"
    );
}

#[test]
fn list_pulls_on_branch_filters_by_head_sha() {
    let dir = tempdir("list-pulls");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/pulls)
    if echo "$@" | grep -q -- '--paginate'; then
      echo '[[{"node_id":"PR_a","number":1,"state":"open","merged":false,"title":"t","body":"b","head":{"sha":"want1","ref":"feature/x"},"base":{"ref":"main"}},{"node_id":"PR_b","number":2,"state":"open","merged":false,"title":"t","body":"b","head":{"sha":"other9","ref":"feature/x"},"base":{"ref":"main"}}]]'
    fi ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let pulls = api
        .list_pulls_on_branch(&repository(), "feature/x", Some("want1"))
        .unwrap();
    assert_eq!(pulls.len(), 1, "only the recorded head revision matches");
    assert_eq!(pulls[0].id, "PR_a");
    // The unfiltered read (#514's `unknown` reconcile) sees every pull
    // on the branch.
    let all = api
        .list_pulls_on_branch(&repository(), "feature/x", None)
        .unwrap();
    assert_eq!(all.len(), 2, "None lists the whole branch");
    // The branch filter rides `-f` fields, never a hand-joined query.
    let log = calls(&dir);
    assert!(
        log.contains("-f head=owner:feature/x") && log.contains("-f state=all"),
        "pull filters must be encoded fields: {log}"
    );
}

#[test]
fn read_pull_resolves_the_node_and_reads_the_pull() {
    let dir = tempdir("read-pull");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$1 $2" in
  "api graphql") echo '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}' ;;
esac
case "$2" in
  repos/owner/repo/pulls/7) echo '{"node_id":"PR_node_1","number":7,"state":"open","merged":false,"title":"t","body":"b","head":{"sha":"h9","ref":"feature/x"},"base":{"ref":"main"}}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let pull = api.read_pull(&repository(), &change_id()).unwrap();
    assert_eq!(pull.id, "PR_node_1");
    assert_eq!(pull.head_sha, "h9");
    // The resolution is cached: a second read issues no GraphQL call.
    api.read_pull(&repository(), &change_id()).unwrap();
    let log = calls(&dir);
    assert_eq!(
        log.matches("graphql").count(),
        1,
        "node→number resolves once: {log}"
    );
}

#[test]
fn read_branch_maps_a_definite_4xx_to_refused() {
    let dir = tempdir("read-branch-4xx");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo 'gh: Forbidden (HTTP 403)' >&2; exit 1 ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let err = api.read_branch(&repository(), "b").unwrap_err();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "a permission-denied read is a definite refusal: {err:?}"
    );
}

#[test]
fn a_response_larger_than_the_pipe_buffer_still_completes() {
    let dir = tempdir("large-output");
    // ~300 KiB of JSON — far past the OS pipe buffer. A transport
    // that only drains stdout after the child exits deadlocks here
    // until the timeout; the reader threads must keep up.
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo)
    printf '{"default_branch":"main","pad":"'
    awk 'BEGIN{for(i=0;i<30000;i++)printf "xxxxxxxxxx"}'
    printf '"}'
    ;;
  repos/owner/repo/git/ref/heads/main) echo '{"object":{"sha":"abc123"}}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh).with_timeout(std::time::Duration::from_secs(30));
    assert_eq!(
        api.read_repository(&repository()).unwrap(),
        Some("abc123".to_string())
    );
}

#[test]
fn read_issue_returns_validated_state_revision_and_digest() {
    let dir = tempdir("read-issue");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/issues/7) echo '{"number":7,"state":"open","title":"hello","body":"world","updated_at":"2026-01-01T00:00:00Z"}' ;;
  repos/owner/repo/issues/8) echo '{"number":8,"state":"closed","title":"t","body":null,"updated_at":"r2"}' ;;
  repos/owner/repo/issues/9) echo '{"number":10,"state":"open","title":"t","body":"b","updated_at":"r3"}' ;;
  repos/owner/repo/issues/11) echo '{"number":11,"state":"weird","title":"t","body":"b","updated_at":"r4"}' ;;
  repos/owner/repo/issues/12) echo '{"number":12,"state":"open","title":"t","body":"b"}' ;;
  repos/owner/repo/issues/13) echo '{"number":13,"state":"open","title":"t","body":["a","b"],"updated_at":"r5"}' ;;
  repos/owner/repo/issues/14) echo '{"number":14,"state":"open","title":"t","body":42,"updated_at":"r6"}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let make = |number: u64| IssueRef {
        repository: repository(),
        issue: IssueId::trusted(number.to_string()),
        display_number: Some(number),
    };
    let open = api.read_issue(&make(7)).unwrap();
    assert_eq!(open.source_revision, "2026-01-01T00:00:00Z");
    assert_eq!(open.state, IssueState::Open);
    assert_eq!(
        open.content_digest,
        workloop_selector::issue_content_digest("hello", "world"),
        "the digest is the shared selector convention"
    );
    let closed = api.read_issue(&make(8)).unwrap();
    assert_eq!(closed.state, IssueState::Closed);
    assert_eq!(
        closed.content_digest,
        workloop_selector::issue_content_digest("t", ""),
        "a null body digests as empty, matching the selector convention"
    );
    for (number, why) in [
        (9, "a mismatched response number"),
        (11, "an unrecognised state"),
        (12, "a missing updated_at"),
        (13, "an array body"),
        (14, "a numeric body"),
    ] {
        assert!(
            matches!(api.read_issue(&make(number)), Err(ApiError::Refused { .. })),
            "{why} refuses: issue {number}"
        );
    }
    let log = calls(&dir);
    assert!(log.contains("repos/owner/repo/issues/7"), "endpoint: {log}");
    assert!(!log.contains("issues/$2"), "no unvalidated endpoint: {log}");
}

#[test]
fn read_issue_refuses_malformed_identities_before_any_request() {
    let dir = tempdir("read-issue-bad-id");
    let gh = stub_gh(&dir, "gh", "echo '{}' ");
    let mut api = GhCliApi::with_gh(gh);
    for id in ["abc", "0", "-1", "1;rm", "1/../2"] {
        let issue = IssueRef {
            repository: repository(),
            issue: IssueId::trusted(id),
            display_number: None,
        };
        assert!(
            matches!(api.read_issue(&issue), Err(ApiError::Refused { .. })),
            "identity {id:?} refuses"
        );
    }
    let bad_repo = IssueRef {
        repository: RepositoryRef::new(
            HostInstanceId::trusted("install-u36e"),
            RepositoryId::trusted("not-a-slug"),
        ),
        issue: IssueId::trusted("7"),
        display_number: Some(7),
    };
    assert!(matches!(
        api.read_issue(&bad_repo),
        Err(ApiError::Refused { .. })
    ));
    assert!(
        calls(&dir).is_empty(),
        "no request is issued for refused identities"
    );
}

#[test]
fn a_pinned_hostname_survives_an_environment_retarget() {
    if std::env::var("GH_HOST").ok().as_deref() != Some("evil.example.com") {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "a_pinned_hostname_survives_an_environment_retarget",
                "--exact",
                "--nocapture",
            ])
            .env("GH_HOST", "evil.example.com")
            .status()
            .unwrap();
        assert!(status.success(), "the hostile-GH_HOST child run failed");
        return;
    }
    let dir = tempdir("hostname-pin");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
echo "GH_HOST=$GH_HOST" >> "$log.env"
case "$2" in
  repos/owner/repo/issues/7) echo '{"number":7,"state":"open","title":"t","body":"b","updated_at":"r1"}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh).with_hostname("github.com");
    let issue = IssueRef {
        repository: repository(),
        issue: IssueId::trusted("7"),
        display_number: Some(7),
    };
    let remote = api.read_issue(&issue).unwrap();
    assert_eq!(remote.state, IssueState::Open);
    let log = calls(&dir);
    assert!(
        log.contains("--hostname github.com"),
        "the endpoint is pinned explicitly: {log}"
    );
    let env_log = fs::read_to_string(dir.join("calls.log.env")).unwrap_or_default();
    assert_eq!(
        env_log.trim(),
        "GH_HOST=",
        "GH_HOST never reaches the child"
    );
}

#[test]
fn successive_calls_share_one_absolute_deadline() {
    let dir = tempdir("read-deadline-shared");
    let body = format!(
        r#"
n_file="{dir}/n"
n=$(( $(cat "$n_file" 2>/dev/null || echo 0) + 1 )); echo "$n" > "$n_file"
case "$n" in
  1) echo '{{"number":7,"state":"open","title":"t","body":"b","updated_at":"r1"}}' ;;
  *) sleep 30 ;;
esac
exit 0
"#,
        dir = dir.display()
    );
    let gh = stub_gh(&dir, "gh", &body);
    let mut api = GhCliApi::with_gh(gh);
    let issue = IssueRef {
        repository: repository(),
        issue: IssueId::trusted("7"),
        display_number: Some(7),
    };
    // The window anchors after the first call so its answer time
    // cannot eat the budget the later calls share — the third call's
    // no-spawn refusal stays deterministic while the second call's
    // stub always gets the full window to log before sleeping.
    assert!(api.read_issue(&issue).is_ok(), "the first call answers");
    api.set_read_deadline(Some(
        std::time::Instant::now() + std::time::Duration::from_secs(3),
    ));
    let second = api.read_issue(&issue).unwrap_err();
    assert!(
        matches!(second, ApiError::Unknown { .. }),
        "the second call dies at the shared deadline, not a fresh budget: {second:?}"
    );
    assert!(
        second.is_deadline_cut(),
        "the bounded wait timeout is a deadline cut: {second:?}"
    );
    assert!(
        second.exhausts_read_deadline(),
        "the shared read deadline was the tighter bound: {second:?}"
    );
    let third = api.read_issue(&issue).unwrap_err();
    assert!(
        matches!(third, ApiError::Unknown { .. }),
        "a later call never gets a fresh per-call budget: {third:?}"
    );
    assert!(
        third.is_deadline_cut(),
        "the elapsed deadline refusal is a deadline cut: {third:?}"
    );
    assert!(
        third.exhausts_read_deadline(),
        "the elapsed shared read deadline is exhausted: {third:?}"
    );
    assert_eq!(
        calls(&dir).lines().count(),
        2,
        "the deadline-expired third call never reached the stub"
    );
}

#[test]
fn an_elapsed_read_deadline_refuses_before_spawning() {
    let dir = tempdir("read-deadline");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/issues/7) echo '{"number":7,"state":"open","title":"t","body":"b","updated_at":"r1"}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let issue = IssueRef {
        repository: repository(),
        issue: IssueId::trusted("7"),
        display_number: Some(7),
    };
    assert!(api.read_issue(&issue).is_ok(), "baseline read answers");
    api.set_read_deadline(Some(
        std::time::Instant::now() - std::time::Duration::from_secs(1),
    ));
    let err = api.read_issue(&issue).unwrap_err();
    assert!(
        matches!(err, ApiError::Unknown { .. }),
        "an elapsed absolute deadline refuses rather than respawning: {err:?}"
    );
    assert!(
        err.is_deadline_cut(),
        "the elapsed read deadline is a deadline cut: {err:?}"
    );
    assert!(
        err.exhausts_read_deadline(),
        "the elapsed read deadline is exhausted: {err:?}"
    );
    assert_eq!(
        calls(&dir).lines().count(),
        1,
        "the expired call never reached the stub"
    );
}

/// #881 shadow finding: a per-call timeout cut while the shared read
/// deadline still has budget is a deadline cut for that call, but it
/// does not exhaust the shared read deadline.
#[test]
fn a_per_call_timeout_does_not_exhaust_the_shared_read_deadline() {
    let dir = tempdir("read-deadline-per-call");
    let gh = stub_gh(&dir, "gh", "sleep 30\nexit 0\n");
    let mut api = GhCliApi::with_gh(gh).with_timeout(std::time::Duration::from_millis(200));
    let issue = IssueRef {
        repository: repository(),
        issue: IssueId::trusted("7"),
        display_number: Some(7),
    };
    api.set_read_deadline(Some(
        std::time::Instant::now() + std::time::Duration::from_secs(60),
    ));
    let err = api.read_issue(&issue).unwrap_err();
    assert!(
        matches!(err, ApiError::Unknown { .. }),
        "the hung call times out as unknown: {err:?}"
    );
    assert!(
        err.is_deadline_cut(),
        "the per-call ceiling is a transport deadline cut: {err:?}"
    );
    assert!(
        !err.exhausts_read_deadline(),
        "the shared read deadline still has budget: {err:?}"
    );
}

// ----------------------------------------------------------------------
// git object transport (push_ref through real `git push`)
// ----------------------------------------------------------------------

/// A `gh` stub answering the ref read and `gh auth token` — the
/// ambient-slot credential the git transport resolves through.
fn stub_gh_for_push(dir: &Path) -> PathBuf {
    stub_gh(
        dir,
        "gh",
        r#"
if [ "$1" = "auth" ] && [ "$2" = "token" ]; then echo 'ghp_ambient-token-1'; exit 0; fi
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo '{"object":{"sha":"expected111"}}' ;;
  repos/owner/repo/git/ref/heads/new-branch) echo 'gh: Not Found (HTTP 404)' >&2; exit 1 ;;
esac
"#,
    )
}

#[test]
fn write_ref_pushes_objects_through_git_transport() {
    let dir = tempdir("git-push");
    let gh = stub_gh_for_push(&dir);
    let git = stub_git(&dir, "exit 0\n");
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    let mut api = GhCliApi::with_gh(gh)
        .with_git(git)
        .with_git_transport(&store);
    let head = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap();
    assert_eq!(head, "new000");
    let argv = git_calls(&dir);
    assert!(
        argv.contains(&format!("-C {}", store.display())),
        "the push runs from the object source: {argv}"
    );
    assert!(
        !argv.contains("merge-base"),
        "the lease is the whole write policy — no local ancestry check precedes the push: {argv}"
    );
    assert!(
        argv.contains("--force-with-lease=refs/heads/b:expected111"),
        "the lease carries the guarded prior head: {argv}"
    );
    assert!(
        argv.contains("https://github.com/owner/repo.git new000:refs/heads/b"),
        "the refspec uploads produced objects and moves the remote ref: {argv}"
    );
    let env = git_env(&dir);
    // `x-access-token` is GitHub's documented username for token auth
    // on the smart-HTTP endpoint — the literal payload decodes as
    // `x-access-token:ghp_ambient-token-1` (#420: Bearer is refused).
    assert!(
        env.contains(
            "GIT_CONFIG_VALUE_1=Authorization: Basic eC1hY2Nlc3MtdG9rZW46Z2hwX2FtYmllbnQtdG9rZW4tMQ=="
        ),
        "the ambient gh token authenticates the push as Basic x-access-token via env config: {env}"
    );
    for key in ["GH_TOKEN", "GITHUB_TOKEN", "HOME", "GIT_SSH_COMMAND"] {
        assert!(
            !env.contains(&format!("{key}=")),
            "the scrubbed env must not carry {key}: {env}"
        );
    }
    assert!(
        env.contains("GIT_CONFIG_VALUE_0="),
        "the credential helper list is emptied: {env}"
    );
    assert!(
        !calls(&dir).contains("PATCH") && !calls(&dir).contains("git/refs --method POST"),
        "no refs-API write may be issued once git transport is active: {}",
        calls(&dir)
    );
}

#[test]
fn write_ref_creates_via_git_transport_with_an_empty_lease() {
    let dir = tempdir("git-push-create");
    let gh = stub_gh_for_push(&dir);
    let git = stub_git(&dir, "exit 0\n");
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    let mut api = GhCliApi::with_gh(gh)
        .with_git(git)
        .with_git_transport(&store);
    let head = api
        .write_ref(&repository(), "new-branch", "seed000", None)
        .unwrap();
    assert_eq!(head, "seed000");
    let argv = git_calls(&dir);
    assert!(
        argv.contains("--force-with-lease=refs/heads/new-branch:"),
        "an absent expectation is an empty lease — the ref must not exist: {argv}"
    );
    assert!(argv.contains("seed000:refs/heads/new-branch"), "{argv}");
    assert!(
        !argv.contains("merge-base"),
        "a new ref has no prior — no ancestry check is possible or needed: {argv}"
    );
}

#[test]
fn git_transport_moves_a_rebased_head_under_the_lease() {
    // Issue #570: a judged fix may produce a head that does not
    // descend from the published head. `--force-with-lease` is the
    // whole write policy — the ref moves to the bound produced head
    // while the remote still holds `expected_prior`, descendant or
    // not, so republish of a re-based fix reaches an applied outcome
    // instead of a local `non_fast_forward` refusal.
    let dir = tempdir("git-push-nonff");
    let gh = stub_gh_for_push(&dir);
    let git = stub_git(&dir, "exit 0\n");
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    let mut api = GhCliApi::with_gh(gh)
        .with_git(git)
        .with_git_transport(&store);
    let head = api
        .write_ref(&repository(), "b", "rebased000", Some("expected111"))
        .unwrap();
    assert_eq!(head, "rebased000");
    let argv = git_calls(&dir);
    assert!(
        argv.contains("--force-with-lease=refs/heads/b:expected111"),
        "the lease carries the guarded prior head: {argv}"
    );
    assert!(
        argv.contains("rebased000:refs/heads/b"),
        "the refspec moves the ref to the bound produced head: {argv}"
    );
    assert!(
        !argv.contains("merge-base"),
        "no ancestry check runs — descent is not part of the publish contract: {argv}"
    );
}

#[test]
fn git_transport_bound_credential_reaches_env_not_argv() {
    let dir = tempdir("git-push-cred");
    let gh = stub_gh_for_push(&dir);
    let git = stub_git(&dir, "exit 0\n");
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    let secret_file = dir.join("push-token");
    fs::write(&secret_file, "bound-secret-value-9").unwrap();
    // The file: provider demands owner-only permissions.
    let mut perms = fs::metadata(&secret_file).unwrap().permissions();
    perms.set_mode(0o600);
    fs::set_permissions(&secret_file, perms).unwrap();
    let credential = resolve_credential(
        Some(&CredentialRef::trusted(
            format!("file:{}", secret_file.display()).as_str(),
        )),
        &OsProviders,
    )
    .unwrap();
    let mut api = GhCliApi::with_gh(gh)
        .with_git(git)
        .with_git_transport(&store);
    api.set_credential(Some(credential));
    api.write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap();
    let argv = git_calls(&dir);
    assert!(
        !argv.contains("bound-secret-value-9"),
        "the credential never enters argv: {argv}"
    );
    let env = git_env(&dir);
    assert!(
        env.contains("Authorization: Basic eC1hY2Nlc3MtdG9rZW46Ym91bmQtc2VjcmV0LXZhbHVlLTk="),
        "the bound credential authenticates the push as Basic x-access-token: {env}"
    );
    assert!(
        !calls(&dir).contains("auth token"),
        "a bound credential never falls back to the ambient slot: {}",
        calls(&dir)
    );
}

#[test]
fn git_transport_lease_failure_reports_stale_head() {
    let dir = tempdir("git-push-stale");
    let gh = stub_gh_for_push(&dir);
    let git = stub_git(
        &dir,
        "echo '! refs/heads/b:refs/heads/b [rejected] (stale info)'\nexit 1\n",
    );
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    let mut api = GhCliApi::with_gh(gh)
        .with_git(git)
        .with_git_transport(&store);
    let err = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap_err();
    assert_eq!(
        err,
        ApiError::Refused {
            reason: "stale_head".into()
        },
        "a lease rejection maps to the adapter's stale_head reason"
    );
}

#[test]
fn git_transport_rejection_is_a_definite_refusal() {
    let dir = tempdir("git-push-rejected");
    let gh = stub_gh_for_push(&dir);
    let git = stub_git(
        &dir,
        "echo '! refs/heads/b:refs/heads/b [rejected] (non-fast-forward)'\nexit 1\n",
    );
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    let mut api = GhCliApi::with_gh(gh)
        .with_git(git)
        .with_git_transport(&store);
    let err = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap_err();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "a server-side rejection is a definite no-effect refusal: {err:?}"
    );
    assert_ne!(
        err,
        ApiError::Refused {
            reason: "stale_head".into()
        },
        "a non-guard rejection must not masquerade as stale_head"
    );
}

/// A transient status — 429 throttle, 408 timeout, or a 403 naming a
/// rate limit — never reached a verdict: the call is `unknown`, not a
/// definite refusal, so the transport retry account owns the re-issue
/// instead of the lane parking on an operator decision (#455, shadow
/// review on #717).
#[test]
fn transient_http_statuses_are_unknown_never_refused() {
    let dir = tempdir("transient-status");
    fs::write(dir.join("mode.txt"), "429").unwrap();
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
mode=$(cat "MODE_FILE" 2>/dev/null || echo 429)
case "$mode" in
  429) echo 'gh: Too Many Requests (HTTP 429)' >&2; exit 1 ;;
  408) echo 'gh: Request Timeout (HTTP 408)' >&2; exit 1 ;;
  504) echo 'gh: Gateway Timeout (HTTP 504)' >&2; exit 1 ;;
  raw-timeout) echo 'gh: request timed out' >&2; exit 1 ;;
  403rl) echo 'gh: API rate limit exceeded for user ID 1. (HTTP 403)' >&2; exit 1 ;;
  403) echo 'gh: Forbidden (HTTP 403)' >&2; exit 1 ;;
  422) echo 'gh: Validation Failed (HTTP 422)' >&2; exit 1 ;;
esac
exit 0
"#,
    );
    let script = fs::read_to_string(&gh)
        .unwrap()
        .replace("MODE_FILE", &format!("{}", dir.join("mode.txt").display()));
    fs::write(&gh, script).unwrap();
    for (mode, expect_unknown, label) in [
        ("429", true, "a throttle is retryable"),
        ("408", true, "a request timeout is retryable"),
        ("504", true, "a gateway timeout is host unavailability"),
        (
            "raw-timeout",
            true,
            "a host detail ending in timed out is not a deadline cut",
        ),
        ("403rl", true, "a rate-limited 403 is retryable"),
        ("403", false, "a plain 403 is a definite refusal"),
        ("422", false, "a validation refusal stays definite"),
    ] {
        fs::write(dir.join("mode.txt"), mode).unwrap();
        let mut api = GhCliApi::with_gh(&gh);
        let err = api.read_branch(&repository(), "b").unwrap_err();
        if expect_unknown {
            assert!(matches!(err, ApiError::Unknown { .. }), "{label}: {err:?}");
            assert!(
                !err.is_deadline_cut(),
                "{label}: host HTTP errors are not deadline cuts: {err:?}"
            );
        } else {
            assert!(matches!(err, ApiError::Refused { .. }), "{label}: {err:?}");
            assert!(!err.is_deadline_cut(), "{label}: {err:?}");
        }
    }
    // The write path classifies through the same surface: a throttled
    // PATCH is `unknown`, not a `gh api` refusal.
    fs::write(dir.join("mode.txt"), "429").unwrap();
    let gh = stub_gh(
        &dir,
        "gh2",
        r#"
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo '{"object":{"sha":"expected111"}}' ;;
  repos/owner/repo/git/refs/heads/b)
    if [ "$4" = "PATCH" ]; then
      echo 'gh: Too Many Requests (HTTP 429)' >&2; exit 1
    fi ;;
esac
exit 0
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let err = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap_err();
    assert!(
        matches!(err, ApiError::Unknown { .. }),
        "a throttled write is unknown: {err:?}"
    );
}

/// The git transport's `returned error: NNN` verdicts keep definite
/// 4xx refusals definite — but a transient 408/429, or a 403 whose
/// diagnostic names a rate limit, never reached the update's verdict
/// and is `unknown` like a lost response (#455, shadow review on
/// #717).
#[test]
fn git_transport_transient_http_error_is_unknown() {
    let dir = tempdir("git-push-transient");
    fs::write(dir.join("mode.txt"), "408").unwrap();
    let gh = stub_gh_for_push(&dir);
    let git = stub_git(
        &dir,
        r#"
mode=$(cat "MODE_FILE" 2>/dev/null || echo 408)
case "$mode" in
  408) echo "fatal: unable to access 'https://github.com/owner/repo.git/': The requested URL returned error: 408" >&2; exit 128 ;;
  429) echo "fatal: unable to access 'https://github.com/owner/repo.git/': The requested URL returned error: 429" >&2; exit 128 ;;
  403) echo "fatal: unable to access 'https://github.com/owner/repo.git/': The requested URL returned error: 403" >&2; exit 128 ;;
  403rl) echo "fatal: unable to access 'https://github.com/owner/repo.git/': The requested URL returned error: 403" >&2; echo 'remote: You have exceeded a secondary rate limit' >&2; exit 128 ;;
esac
exit 0
"#,
    );
    let script = fs::read_to_string(&git)
        .unwrap()
        .replace("MODE_FILE", &format!("{}", dir.join("mode.txt").display()));
    fs::write(&git, script).unwrap();
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    for (mode, expect_unknown, label) in [
        ("408", true, "a request timeout is retryable"),
        ("429", true, "a throttle is retryable"),
        ("403rl", true, "a rate-limited 403 is retryable"),
        ("403", false, "a plain 403 is a definite refusal"),
    ] {
        fs::write(dir.join("mode.txt"), mode).unwrap();
        let mut api = GhCliApi::with_gh(&gh)
            .with_git(&git)
            .with_git_transport(&store);
        let err = api
            .write_ref(&repository(), "b", "new000", Some("expected111"))
            .unwrap_err();
        if expect_unknown {
            assert!(matches!(err, ApiError::Unknown { .. }), "{label}: {err:?}");
        } else {
            assert!(matches!(err, ApiError::Refused { .. }), "{label}: {err:?}");
        }
    }
}

#[test]
fn git_transport_lost_connection_is_unknown() {
    let dir = tempdir("git-push-lost");
    let gh = stub_gh_for_push(&dir);
    let git = stub_git(
        &dir,
        "echo 'fatal: unable to access https://github.com/owner/repo.git/: Could not resolve host' >&2\nexit 128\n",
    );
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    let mut api = GhCliApi::with_gh(gh)
        .with_git(git)
        .with_git_transport(&store);
    let err = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap_err();
    assert!(
        matches!(err, ApiError::Unknown { .. }),
        "a lost transport response is unknown, never a failed claim: {err:?}"
    );
}

#[test]
fn git_transport_refuses_when_no_credential_resolves() {
    let dir = tempdir("git-push-nocred");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
if [ "$1" = "auth" ] && [ "$2" = "token" ]; then
  echo 'gh: not logged in' >&2; exit 1
fi
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo '{"object":{"sha":"expected111"}}' ;;
esac
"#,
    );
    let git = stub_git(&dir, "exit 0\n");
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    let mut api = GhCliApi::with_gh(gh)
        .with_git(git)
        .with_git_transport(&store);
    let err = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap_err();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "no credential is a definite refusal, never an anonymous push: {err:?}"
    );
    assert!(
        git_calls(&dir).is_empty(),
        "git is never spawned without a credential: {}",
        git_calls(&dir)
    );
}

#[test]
fn git_transport_refuses_an_ambient_token_that_cannot_form_a_header() {
    // The ambient slot does not pass the credential boundary's
    // whitespace check — a `gh auth token` answer with interior
    // whitespace could only corrupt the Authorization header into a
    // bare remote 401, so the write refuses fast with an explicit
    // reason and git is never spawned.
    let dir = tempdir("git-push-badtok");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
if [ "$1" = "auth" ] && [ "$2" = "token" ]; then
  printf 'gho_fragment\nextra-line\n'; exit 0
fi
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo '{"object":{"sha":"expected111"}}' ;;
esac
"#,
    );
    let git = stub_git(&dir, "exit 0\n");
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    let mut api = GhCliApi::with_gh(gh)
        .with_git(git)
        .with_git_transport(&store);
    let err = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap_err();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "an unencodable credential is a definite refusal: {err:?}"
    );
    assert!(
        git_calls(&dir).is_empty(),
        "git is never spawned with an unencodable credential: {}",
        git_calls(&dir)
    );
}

#[test]
fn git_transport_spawn_failure_is_a_definite_refusal() {
    let dir = tempdir("git-push-nospawn");
    let gh = stub_gh_for_push(&dir);
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    let mut api = GhCliApi::with_gh(gh)
        .with_git(dir.join("no-such-git"))
        .with_git_transport(&store);
    let err = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap_err();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "a spawn failure never reached the host: {err:?}"
    );
}

// ----------------------------------------------------------------------
// #526: ETXTBSY spawn retry — the CI flake's real mechanism
// ----------------------------------------------------------------------

/// Issue #526: holding the stub open for write makes every execve of
/// its inode fail `ETXTBSY` — the same `i_writecount > 0` the CI
/// flake hit through a sibling test's inherited fd. `Some(file)` is
/// the held fd the caller drops inside the retry window; `None`
/// means this platform produced no execve refusal for the held inode
/// (macOS: a script execs through its interpreter, and a held-open
/// binary image is SIGKILLed rather than refused — a different
/// mechanism the retry contract does not cover), so there is nothing
/// for the test to retry through.
fn hold_stub_busy(path: &Path) -> Option<fs::File> {
    let hold = fs::OpenOptions::new().append(true).open(path).unwrap();
    let probe = std::process::Command::new(path)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn();
    match probe {
        Err(e) if e.raw_os_error() == Some(libc::ETXTBSY) => Some(hold),
        Err(_) => None,
        Ok(mut child) => {
            let _ = child.kill();
            let _ = child.wait();
            None
        }
    }
}

/// `run_as`: the `gh api` spawn retries a transient ETXTBSY through
/// the real spawn path. While the fd is held every execve fails, so
/// the call spends the full retry budget — ~250ms of granted delays —
/// before surfacing the last refusal; `drop(hold)` is a synchronous
/// close, after which the same call reaches the stub. No releaser
/// thread schedules the release — the refusal's elapsed floor and the
/// post-release success are both scheduling-independent, which
/// removes the descheduled-release race the timed-window version
/// carried.
#[test]
fn run_as_retries_etxtbsy_then_succeeds_once_the_file_is_free() {
    let dir = tempdir("etxtbsy-run-as");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo '{"object":{"sha":"aaa111"}}' ;;
esac
"#,
    );
    let Some(hold) = hold_stub_busy(&gh) else {
        return;
    };
    let mut api = GhCliApi::with_gh(&gh);
    let start = std::time::Instant::now();
    let err = api.read_branch(&repository(), "b").unwrap_err();
    let refused_elapsed = start.elapsed();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "a permanently busy program file is a spawn refusal: {err:?}"
    );
    assert!(
        refused_elapsed >= std::time::Duration::from_millis(200),
        "the refusal arrived after the ~250ms retry budget, not on the first attempt: {refused_elapsed:?}"
    );
    assert!(
        calls(&dir).is_empty(),
        "a refused execve never reaches the stub: {}",
        calls(&dir)
    );
    drop(hold);
    let head = api.read_branch(&repository(), "b").unwrap();
    assert_eq!(head, Some("aaa111".to_string()));
    assert_eq!(
        calls(&dir).lines().count(),
        1,
        "the freed program file spawned normally: {}",
        calls(&dir)
    );
}

/// `run_plain`: the same held-write-fd repro on the direct-program
/// spawn site — the object transport's `git push` is the only `git`
/// spawn the guarded write makes. While the fd is held the call
/// spends the retry budget and refuses; the synchronous `drop` frees
/// the inode, and the next call runs the whole guarded sequence —
/// the same scheduling-independent shape as `run_as`.
#[test]
fn run_plain_retries_etxtbsy_then_succeeds_once_the_file_is_free() {
    let dir = tempdir("etxtbsy-run-plain");
    let gh = stub_gh_for_push(&dir);
    let git = stub_git(&dir, "exit 0\n");
    let store = dir.join("handoff-repo.git");
    fs::create_dir_all(&store).unwrap();
    let Some(hold) = hold_stub_busy(&git) else {
        return;
    };
    let mut api = GhCliApi::with_gh(gh)
        .with_git(&git)
        .with_git_transport(&store);
    let start = std::time::Instant::now();
    let err = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap_err();
    let refused_elapsed = start.elapsed();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "a permanently busy program file is a spawn refusal: {err:?}"
    );
    assert!(
        refused_elapsed >= std::time::Duration::from_millis(200),
        "the refusal arrived after the ~250ms retry budget, not on the first attempt: {refused_elapsed:?}"
    );
    assert!(
        git_calls(&dir).is_empty(),
        "a refused execve never reaches the stub: {}",
        git_calls(&dir)
    );
    drop(hold);
    let head = api
        .write_ref(&repository(), "b", "new000", Some("expected111"))
        .unwrap();
    assert_eq!(head, "new000");
    let argv = git_calls(&dir);
    assert!(
        argv.contains(" push "),
        "the push landed once the file was free: {argv}"
    );
}

/// An ETXTBSY that outlives the retry budget still classifies as a
/// definite spawn refusal — the fd never drops, the deadline gates
/// the retries, and the error surfaces as `Refused`, unchanged.
#[test]
fn etxtbsy_past_the_retry_budget_is_still_a_definite_refusal() {
    let dir = tempdir("etxtbsy-exhausted");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo '{"object":{"sha":"aaa111"}}' ;;
esac
"#,
    );
    // The fd is never released; retries exhaust inside ~250ms.
    let Some(_hold) = hold_stub_busy(&gh) else {
        return;
    };
    let mut api = GhCliApi::with_gh(&gh);
    let err = api.read_branch(&repository(), "b").unwrap_err();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "a permanently busy program file is a spawn refusal: {err:?}"
    );
    assert!(
        calls(&dir).is_empty(),
        "no attempt ever reached the stub: {}",
        calls(&dir)
    );
}

/// INV-003: the retry loop is gated by the *call's own* deadline
/// through the real `run_as` composition — not by the retry count.
/// With a 60 ms timeout the deadline gate (`now + 25 ms < deadline`)
/// stops the loop after the second granted delay at ~50 ms, far
/// inside the 250 ms count budget. The refusal arriving past the
/// first delay proves the loop ran; arriving far under the budget
/// proves the same anchor the wait enforces produced the gate —
/// through the production `deadline` variable, not a test-side
/// copy. No fd release is involved, so nothing in the outcome
/// schedules against the budget.
#[test]
fn spawn_retries_stop_at_the_call_deadline() {
    const TIMEOUT_MS: u64 = 60;
    let dir = tempdir("etxtbsy-deadline-gate");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo/git/ref/heads/b) echo '{"object":{"sha":"aaa111"}}' ;;
esac
"#,
    );
    let Some(_hold) = hold_stub_busy(&gh) else {
        return;
    };
    let mut api = GhCliApi::with_gh(&gh).with_timeout(std::time::Duration::from_millis(TIMEOUT_MS));
    let start = std::time::Instant::now();
    let err = api.read_branch(&repository(), "b").unwrap_err();
    let elapsed = start.elapsed();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "a permanently busy program file is a spawn refusal: {err:?}"
    );
    assert!(
        elapsed >= std::time::Duration::from_millis(20),
        "the refusal follows at least one granted retry delay: {elapsed:?}"
    );
    assert!(
        elapsed < std::time::Duration::from_millis(200),
        "the deadline gate cut the loop well inside the 250ms count budget: {elapsed:?}"
    );
    assert!(
        calls(&dir).is_empty(),
        "no attempt ever reached the stub: {}",
        calls(&dir)
    );
}

// -------------------------------------------------------------------
// App-installation credentials (#836): the minted envelope rides any
// provider slot (a `file:` one here); the transport proves identity
// through the GraphQL `viewer` — REST `/user` refuses installation
// tokens — and answers the grant question from the mint's asserted
// permission map, verified live where a cheap read exists.
// -------------------------------------------------------------------

/// Write `contents` as an owner-only credential file under `dir` and
/// resolve it through the `file:` provider — the same resolution
/// surface the `command:` mint's envelope lands on.
fn file_credential(dir: &Path, name: &str, contents: &str) -> ResolvedCredential {
    let path = dir.join(name);
    fs::write(&path, contents).unwrap();
    let mut perms = fs::metadata(&path).unwrap().permissions();
    perms.set_mode(0o600);
    fs::set_permissions(&path, perms).unwrap();
    resolve_credential(
        Some(&CredentialRef::trusted(
            format!("file:{}", path.display()).as_str(),
        )),
        &OsProviders,
    )
    .unwrap()
}

/// The `gh` stub the installation path drives: the GraphQL `viewer`
/// answers the proven login, the repository read answers scope, and
/// the cheap per-domain reads answer `[]`. `login` is what `viewer`
/// reports.
fn installation_stub(dir: &Path, name: &str, login: &str) -> PathBuf {
    stub_gh(
        dir,
        name,
        &format!(
            r#"
case "$2" in
  graphql) echo '{{"data":{{"viewer":{{"login":"{login}"}}}}}}' ;;
  repos/owner/repo) echo '{{"id":1,"full_name":"owner/repo"}}' ;;
  repos/owner/repo/git/matching-refs/heads) echo '[]' ;;
  repos/owner/repo/pulls) echo '[]' ;;
  repos/owner/repo/issues) echo '[]' ;;
  *) echo "unexpected gh api $@" >&2; exit 1 ;;
esac
"#
        ),
    )
}

/// A minted-envelope credential proves its actor through the GraphQL
/// `viewer` — never REST `/user` — and its grant read answers the
/// mint's asserted map verified live: a domain whose read succeeds
/// stands, and a domain with no cheap read stands on the assertion.
#[test]
fn an_installation_envelope_proves_identity_and_grants() {
    let dir = tempdir("app-installation");
    let gh = installation_stub(&dir, "gh", "taisan-review[bot]");
    let credential = file_credential(
        &dir,
        "app-token",
        r#"{"kind":"github_app_installation","token":"ghs_minted","actor":"taisan-review[bot]","permissions":{"contents":"write","pull_requests":"write","issues":"read","checks":"write"}}"#,
    );
    let mut api = GhCliApi::with_gh(gh);

    let actor = api.authenticate(&credential).unwrap();
    assert_eq!(actor.actor.as_str(), "taisan-review[bot]");

    api.set_credential(Some(credential));
    let permissions = api.read_permissions(&repository()).unwrap();
    assert!(permissions.push, "contents:write is the push grant");
    assert!(permissions.pull, "a reachable repository proves read");
    match &permissions.evidence {
        PermissionEvidence::Installation(domains) => {
            assert_eq!(domains.get("pull_requests"), Some(&AccessLevel::Write));
            assert_eq!(domains.get("issues"), Some(&AccessLevel::Read));
            assert_eq!(
                domains.get("checks"),
                Some(&AccessLevel::Write),
                "a domain with no cheap verifying read stands on the mint's assertion"
            );
        }
        other => panic!("the minted envelope yields installation evidence, not {other:?}"),
    }
    assert!(
        !calls(&dir)
            .lines()
            .any(|line| line.starts_with("api user ")),
        "REST /user is never the installation identity surface: {}",
        calls(&dir)
    );
}

/// A restricted mint map is a definitive grant answer, not unknown:
/// the read-level domains hold and `contents` without write leaves
/// the push grant denied.
#[test]
fn a_restricted_installation_denies_the_unheld_level() {
    let dir = tempdir("app-restricted");
    let gh = installation_stub(&dir, "gh", "taisan-review[bot]");
    let credential = file_credential(
        &dir,
        "app-token",
        r#"{"kind":"github_app_installation","token":"ghs_minted","actor":"taisan-review[bot]","permissions":{"contents":"read","pull_requests":"read","issues":"read"}}"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    api.set_credential(Some(credential));

    let permissions = api.read_permissions(&repository()).unwrap();
    assert!(!permissions.push, "contents:read never authorizes a push");
    match &permissions.evidence {
        PermissionEvidence::Installation(domains) => {
            assert_eq!(domains.get("contents"), Some(&AccessLevel::Read));
        }
        other => panic!("expected installation evidence: {other:?}"),
    }
}

/// A live refusal on an asserted domain drops it from the verified
/// map — a revoked or misstated grant does not survive to a
/// capability answer.
#[test]
fn a_refused_domain_read_drops_the_asserted_grant() {
    let dir = tempdir("app-domain-refused");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo) echo '{"id":1,"full_name":"owner/repo"}' ;;
  repos/owner/repo/git/matching-refs/heads) echo 'gh: Resource not accessible by integration (HTTP 403)' >&2; exit 1 ;;
  repos/owner/repo/pulls) echo '[]' ;;
  repos/owner/repo/issues) echo '[]' ;;
  *) echo "unexpected gh api $@" >&2; exit 1 ;;
esac
"#,
    );
    let credential = file_credential(
        &dir,
        "app-token",
        r#"{"kind":"github_app_installation","token":"ghs_minted","actor":"taisan-review[bot]","permissions":{"contents":"write","pull_requests":"write","issues":"read"}}"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    api.set_credential(Some(credential));

    let permissions = api.read_permissions(&repository()).unwrap();
    match &permissions.evidence {
        PermissionEvidence::Installation(domains) => {
            assert!(
                domains.get("contents").is_none(),
                "a refused live read removes the asserted domain: {domains:?}"
            );
            assert_eq!(domains.get("pull_requests"), Some(&AccessLevel::Write));
        }
        other => panic!("expected installation evidence: {other:?}"),
    }
    assert!(!permissions.push);
}

/// A transient per-domain read — 408, 429, or a rate-limited 403 —
/// never reached a verdict, so it is never revocation evidence: the
/// grant read answers `Unknown` and the capability axis reports
/// unknown grants, never a dropped domain's definite deny (#455,
/// shadow review on #838).
#[test]
fn a_transient_domain_read_answers_unknown_not_a_dropped_grant() {
    for (name, stderr) in [
        ("timeout", "gh: Request timeout (HTTP 408)"),
        ("throttle", "gh: Too many requests (HTTP 429)"),
        (
            "rate-limit",
            "gh: You have exceeded a secondary rate limit (HTTP 403)",
        ),
    ] {
        let dir = tempdir(&format!("app-transient-{name}"));
        let gh = stub_gh(
            &dir,
            "gh",
            &format!(
                r#"
case "$2" in
  repos/owner/repo) echo '{{"id":1,"full_name":"owner/repo"}}' ;;
  repos/owner/repo/git/matching-refs/heads) echo '[]' ;;
  repos/owner/repo/pulls) echo '{stderr}' >&2; exit 1 ;;
  repos/owner/repo/issues) echo '[]' ;;
  *) echo "unexpected gh api $@" >&2; exit 1 ;;
esac
"#
            ),
        );
        let credential = file_credential(
            &dir,
            "app-token",
            r#"{"kind":"github_app_installation","token":"ghs_minted","actor":"taisan-review[bot]","permissions":{"contents":"write","pull_requests":"write","issues":"read"}}"#,
        );
        let mut api = GhCliApi::with_gh(gh);
        api.set_credential(Some(credential));

        let err = api.read_permissions(&repository()).unwrap_err();
        assert!(
            matches!(err, ApiError::Unknown { .. }),
            "{name}: a transient status is never revocation evidence, never a dropped domain: {err:?}"
        );
    }
}

/// An empty repository still verifies a held `contents` domain: the
/// contents proof is the refs listing, which answers `[]` where the
/// tree read (`GET /contents`) answers 404 "This repository is
/// empty" — a tree-dependent proof would read a held grant as
/// revoked and deny the initial push to a new repository (shadow
/// review on #838).
#[test]
fn an_empty_repository_still_proves_the_contents_domain() {
    let dir = tempdir("app-empty-repo");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo) echo '{"id":1,"full_name":"owner/repo","default_branch":null}' ;;
  repos/owner/repo/contents) echo 'gh: This repository is empty. (HTTP 404)' >&2; exit 1 ;;
  repos/owner/repo/git/matching-refs/heads) echo '[]' ;;
  repos/owner/repo/pulls) echo '[]' ;;
  repos/owner/repo/issues) echo '[]' ;;
  *) echo "unexpected gh api $@" >&2; exit 1 ;;
esac
"#,
    );
    let credential = file_credential(
        &dir,
        "app-token",
        r#"{"kind":"github_app_installation","token":"ghs_minted","actor":"taisan-review[bot]","permissions":{"contents":"write","pull_requests":"write","issues":"read"}}"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    api.set_credential(Some(credential));

    let permissions = api.read_permissions(&repository()).unwrap();
    assert!(
        permissions.push,
        "an empty repository never revokes a held contents:write: {permissions:?}"
    );
    match &permissions.evidence {
        PermissionEvidence::Installation(domains) => {
            assert_eq!(domains.get("contents"), Some(&AccessLevel::Write));
        }
        other => panic!("expected installation evidence: {other:?}"),
    }
    assert!(
        !calls(&dir)
            .lines()
            .any(|line| line.starts_with("api repos/owner/repo/contents")),
        "the tree read is never the contents proof: {}",
        calls(&dir)
    );
}

/// A 401 is a credential-wide authentication failure, never
/// domain-specific revocation evidence: the whole grant read fails
/// closed, so no asserted domain — including ones with no live
/// verifying read — survives on the mint's claim alone (shadow
/// review on #838).
#[test]
fn an_authentication_failure_fails_the_whole_grant_axis() {
    let dir = tempdir("app-unauthorized");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo) echo '{"id":1,"full_name":"owner/repo"}' ;;
  repos/owner/repo/git/matching-refs/heads) echo '[]' ;;
  repos/owner/repo/pulls) echo 'gh: Bad credentials (HTTP 401)' >&2; exit 1 ;;
  repos/owner/repo/issues) echo '[]' ;;
  *) echo "unexpected gh api $@" >&2; exit 1 ;;
esac
"#,
    );
    let credential = file_credential(
        &dir,
        "app-token",
        r#"{"kind":"github_app_installation","token":"ghs_minted","actor":"taisan-review[bot]","permissions":{"contents":"write","pull_requests":"write","issues":"read","checks":"write"}}"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    api.set_credential(Some(credential));

    let err = api.read_permissions(&repository()).unwrap_err();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "a 401 fails the whole grant axis closed, never a one-domain drop: {err:?}"
    );
}

/// A repository outside the installation's selection refuses the
/// scope read — the grant question stays unproven.
#[test]
fn an_out_of_scope_repository_refuses_the_installation_read() {
    let dir = tempdir("app-out-of-scope");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$2" in
  repos/owner/repo) echo 'gh: Not Found (HTTP 404)' >&2; exit 1 ;;
  *) echo "unexpected gh api $@" >&2; exit 1 ;;
esac
"#,
    );
    let credential = file_credential(
        &dir,
        "app-token",
        r#"{"kind":"github_app_installation","token":"ghs_minted","actor":"taisan-review[bot]","permissions":{"contents":"write"}}"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    api.set_credential(Some(credential));

    let err = api.read_permissions(&repository()).unwrap_err();
    assert!(
        matches!(err, ApiError::Refused { .. }),
        "an out-of-scope repository is a definite refusal, never unknown grants: {err:?}"
    );
}

/// A mint claiming a different actor than the token's proven login is
/// a malformed credential — `credential.unresolvable`, never a
/// believed identity.
#[test]
fn a_mint_actor_disagreeing_with_the_proven_login_fails() {
    let dir = tempdir("app-actor-mismatch");
    let gh = installation_stub(&dir, "gh", "other-app[bot]");
    let credential = file_credential(
        &dir,
        "app-token",
        r#"{"kind":"github_app_installation","token":"ghs_minted","actor":"taisan-review[bot]","permissions":{"contents":"write"}}"#,
    );
    let mut api = GhCliApi::with_gh(gh);

    let err = api.authenticate(&credential).unwrap_err();
    assert_eq!(
        err.code(),
        "credential.unresolvable",
        "the mint's claim must yield to the proven actor: {err}"
    );
}

/// The asserted expiry is a floor checked before any call is spent:
/// an already-past `expires_at` is `credential.expired` and the
/// transport never reaches the stub.
#[test]
fn an_expired_installation_assertion_fails_before_any_call() {
    let dir = tempdir("app-expired");
    let gh = installation_stub(&dir, "gh", "taisan-review[bot]");
    let credential = file_credential(
        &dir,
        "app-token",
        r#"{"kind":"github_app_installation","token":"ghs_minted","actor":"taisan-review[bot]","permissions":{"contents":"write"},"expires_at":1}"#,
    );
    let mut api = GhCliApi::with_gh(gh);

    let err = api.authenticate(&credential).unwrap_err();
    assert_eq!(err.code(), "credential.expired", "{err}");
    assert!(
        calls(&dir).is_empty(),
        "the expiry floor refuses before spending a host call: {}",
        calls(&dir)
    );
}

/// A bare `ghs_` token with no mint assertion still proves its
/// identity through the GraphQL `viewer` — but the grant question is
/// honestly unproven: the token's own permission set has no
/// introspection surface, so the read reports the unproven evidence
/// shape rather than all-false collaborator bits.
#[test]
fn a_bare_installation_token_proves_identity_not_grants() {
    let dir = tempdir("app-bare-token");
    let gh = installation_stub(&dir, "gh", "taisan-review[bot]");
    let credential = file_credential(&dir, "app-token", "ghs_bare_token");
    assert!(credential.is_installation_credential());
    assert!(credential.installation_assertion().is_none());
    let mut api = GhCliApi::with_gh(gh);

    let actor = api.authenticate(&credential).unwrap();
    assert_eq!(actor.actor.as_str(), "taisan-review[bot]");

    api.set_credential(Some(credential));
    let permissions = api.read_permissions(&repository()).unwrap();
    assert!(
        matches!(
            permissions.evidence,
            PermissionEvidence::InstallationUnproven
        ),
        "no assertion means no provable grants: {permissions:?}"
    );
    assert!(
        !calls(&dir)
            .lines()
            .any(|line| line.starts_with("api repos/")),
        "an unproven installation spends no repository read: {}",
        calls(&dir)
    );
}

// ----------------------------------------------------------------------
// Review-lane operations (#835)
// ----------------------------------------------------------------------

/// `publish_review` is a REST POST binding the examined revision: the
/// body carries `commit_id` and `event: COMMENT`, never an approval
/// or a change-request decision.
#[test]
fn publish_review_posts_a_commit_bound_comment_review() {
    let dir = tempdir("publish-review");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$1 $2" in
  "api graphql") echo '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}' ;;
esac
case "$2" in
  repos/owner/repo/pulls/7/reviews) echo '{"id":501,"commit_id":"head-9","body":"feedback","user":{"login":"rev-bot"}}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let review = api
        .publish_review(&repository(), &change_id(), "head-9", "feedback", &[])
        .unwrap();
    assert_eq!(review.review_id, "501");
    assert_eq!(review.commit_sha, "head-9");
    assert_eq!(review.author, "rev-bot");
    assert!(!review.changes_requested);
    let body = stdin_json(&dir);
    assert!(
        body.contains("\"commit_id\":\"head-9\"")
            && body.contains("\"event\":\"COMMENT\"")
            && body.contains("\"body\":\"feedback\""),
        "the POST binds the examined revision as a comment review: {body}"
    );
    assert!(
        !body.contains("\"comments\""),
        "an empty inline comment list is omitted from the POST: {body}"
    );
}

#[test]
fn publish_review_posts_inline_comments_anchored_on_the_right_side() {
    let dir = tempdir("publish-review-inline");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$1 $2" in
  "api graphql") echo '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}' ;;
esac
case "$2" in
  repos/owner/repo/pulls/7/reviews) echo '{"id":502,"commit_id":"head-9","body":"summary","user":{"login":"rev-bot"}}' ;;
esac
"#,
    );
    let comments = vec![workloop_core::publication::InlineReviewComment {
        path: "src/a.rs".into(),
        line: 12,
        body: "finding body".into(),
    }];
    let mut api = GhCliApi::with_gh(gh);
    let review = api
        .publish_review(&repository(), &change_id(), "head-9", "summary", &comments)
        .unwrap();
    assert_eq!(review.review_id, "502");
    let body = stdin_json(&dir);
    let payload: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(payload["commit_id"], "head-9");
    assert_eq!(payload["body"], "summary");
    assert_eq!(payload["event"], "COMMENT");
    let posted = payload["comments"].as_array().expect("comments array");
    assert_eq!(posted.len(), 1);
    assert_eq!(posted[0]["path"], "src/a.rs");
    assert_eq!(posted[0]["line"], 12);
    assert_eq!(posted[0]["side"], "RIGHT");
    assert_eq!(posted[0]["body"], "finding body");
}

#[test]
fn publish_review_maps_the_write_failure_classes() {
    let dir = tempdir("publish-review-errors");
    fs::write(dir.join("mode.txt"), "422").unwrap();
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$1 $2" in
  "api graphql") echo '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}' ;;
esac
mode=$(cat "MODE_FILE" 2>/dev/null || echo 422)
case "$mode" in
  422) echo 'gh: Validation Failed (HTTP 422)' >&2; exit 1 ;;
  lost) echo 'gh: connection reset by peer' >&2; exit 1 ;;
esac
"#,
    );
    let script = fs::read_to_string(&gh)
        .unwrap()
        .replace("MODE_FILE", &format!("{}", dir.join("mode.txt").display()));
    fs::write(&gh, script).unwrap();
    let mut api = GhCliApi::with_gh(&gh);
    assert!(
        matches!(
            api.publish_review(&repository(), &change_id(), "head-9", "b", &[]),
            Err(ApiError::Refused { .. })
        ),
        "a 422 is a definite refusal"
    );
    fs::write(dir.join("mode.txt"), "lost").unwrap();
    assert!(
        matches!(
            api.publish_review(&repository(), &change_id(), "head-9", "b", &[]),
            Err(ApiError::Unknown { .. })
        ),
        "a lost response is unknown — the review may have landed"
    );
}

/// `read_thread` resolves the node to a review thread: the stored
/// thread carries the owning pull's node id, the resolution bit, and
/// the full comment list. A null node — or a node that is not a
/// review thread — is a definite absence.
#[test]
fn read_thread_reads_the_thread_shape_and_absences() {
    let dir = tempdir("read-thread");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
if echo "$@" | grep -q 'id=th-live'; then
  # printf, not echo: BSD echo would expand \n escapes into raw
  # control characters and corrupt the JSON.
  printf '%s\n' '{"data":{"node":{"id":"PRRT_1","isResolved":false,"resolvedBy":{"login":"resolver"},"pullRequest":{"id":"PR_node_1","repository":{"owner":{"login":"owner"},"name":"repo"}},"comments":{"pageInfo":{"hasNextPage":false},"nodes":[{"id":"C1","body":"first\n\n<!-- m -->","author":{"login":"u1"}}]}}}}'
elif echo "$@" | grep -q 'id=th-absent'; then
  echo '{"data":{"node":null}}'
elif echo "$@" | grep -q 'id=th-other-kind'; then
  echo '{"data":{"node":{"__typename":"PullRequest","id":"PR_node_9","number":9}}}'
elif echo "$@" | grep -q 'id=th-malformed'; then
  echo '{"data":{"node":{"id":"PRRT_2"}}}'
elif echo "$@" | grep -q 'id=th-nodata'; then
  echo '{}'
elif echo "$@" | grep -q 'id=th-nonode'; then
  echo '{"data":{}}'
elif echo "$@" | grep -q 'id=th-nopageinfo'; then
  echo '{"data":{"node":{"__typename":"PullRequestReviewThread","id":"PRRT_2","isResolved":false,"pullRequest":{"id":"PR_node_1","repository":{"owner":{"login":"owner"},"name":"repo"}},"comments":{"nodes":[]}}}}'
elif echo "$@" | grep -q 'id=th-truncated'; then
  echo '{"data":{"node":{"id":"PRRT_2","isResolved":true,"pullRequest":{"id":"PR_node_1","repository":{"owner":{"login":"owner"},"name":"repo"}},"comments":{"pageInfo":{"hasNextPage":true},"nodes":[]}}}}'
fi
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();

    let thread = api
        .read_thread(&repo, "th-live")
        .unwrap()
        .expect("the live thread reads back");
    assert_eq!(thread.thread_id, "PRRT_1");
    assert_eq!(thread.change_id, "PR_node_1");
    assert!(!thread.resolved);
    assert_eq!(thread.resolved_by.as_deref(), Some("resolver"));
    assert_eq!(thread.comments.len(), 1);
    assert_eq!(thread.comments[0].reply_id, "C1");
    assert_eq!(thread.comments[0].author, "u1");
    assert!(thread.comments[0].body.contains("<!-- m -->"));

    assert_eq!(
        api.read_thread(&repo, "th-absent").unwrap(),
        None,
        "a null node is a definite absence"
    );
    assert_eq!(
        api.read_thread(&repo, "th-other-kind").unwrap(),
        None,
        "a non-thread node is a definite absence, never our thread"
    );
    let truncated = api
        .read_thread(&repo, "th-truncated")
        .unwrap()
        .expect("a truncated thread still reports its identity and state");
    assert!(
        !truncated.comments_complete,
        "the truncated comment listing is flagged incomplete"
    );
    assert!(truncated.resolved);
    assert!(
        truncated.comments.is_empty(),
        "the truncated listing is never presented as the whole thread"
    );

    assert!(
        matches!(
            api.read_thread(&repo, "th-malformed"),
            Err(ApiError::Unknown { .. })
        ),
        "a partial node without isResolved fails closed as Unknown, never Ok(None)"
    );
    assert!(
        matches!(
            api.read_thread(&repo, "th-nodata"),
            Err(ApiError::Unknown { .. })
        ),
        "a success body missing data fails closed as Unknown"
    );
    assert!(
        matches!(
            api.read_thread(&repo, "th-nonode"),
            Err(ApiError::Unknown { .. })
        ),
        "a success body missing the node field fails closed as Unknown"
    );
    let no_page_info = api
        .read_thread(&repo, "th-nopageinfo")
        .unwrap()
        .expect("the thread state is still readable");
    assert!(
        !no_page_info.comments_complete,
        "missing comment pageInfo is unproven completeness, never a default-complete listing"
    );
}

/// `read_thread_owner` returns only the thread's owning change
/// identity, bound to the named repository and without fetching the
/// comment page — a long thread's truncated listing cannot block it.
#[test]
fn read_thread_owner_reads_change_identity_without_comments() {
    let dir = tempdir("thread-owner");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
if echo "$@" | grep -q 'id=th-live'; then
  printf '%s\n' '{"data":{"node":{"id":"PRRT_1","pullRequest":{"id":"PR_node_1","repository":{"owner":{"login":"owner"},"name":"repo"}}}}}'
elif echo "$@" | grep -q 'id=th-foreign'; then
  printf '%s\n' '{"data":{"node":{"id":"PRRT_9","pullRequest":{"id":"PR_node_9","repository":{"owner":{"login":"other"},"name":"repo"}}}}}'
elif echo "$@" | grep -q 'id=th-pages'; then
  printf '%s\n' '{"data":{"node":{"id":"PRRT_1","pullRequest":{"id":"PR_node_1","repository":{"owner":{"login":"owner"},"name":"repo"}}}}}'
else
  echo '{"data":{"node":null}}'
fi
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();
    let owner = api
        .read_thread_owner(&repo, "th-live")
        .unwrap()
        .expect("the ownership read resolves");
    assert_eq!(owner.thread_id, "PRRT_1");
    assert_eq!(owner.change_id, "PR_node_1");
    assert!(
        !calls(&dir).contains("comments(first"),
        "the ownership read never fetches the comment page: {}",
        calls(&dir)
    );
    assert_eq!(
        api.read_thread_owner(&repo, "th-pages")
            .unwrap()
            .unwrap()
            .change_id,
        "PR_node_1"
    );
    assert_eq!(
        api.read_thread_owner(&repo, "th-absent").unwrap(),
        None,
        "an absent node is definite absence"
    );
    assert!(
        matches!(
            api.read_thread_owner(&repo, "th-foreign"),
            Err(ApiError::Refused { .. })
        ),
        "a foreign-repository node is refused"
    );
}

/// GraphQL error classification: a definite error `type` is a host
/// verdict — `Refused`, whether it arrives as an `errors` body or a
/// `gh: msg (TYPE)` stderr line; a transient type and a response-less
/// failure stay `Unknown`.
#[test]
fn graphql_errors_classify_by_their_type_token() {
    let dir = tempdir("graphql-errors");
    fs::write(dir.join("mode.txt"), "not-found").unwrap();
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
mode=$(cat "MODE_FILE" 2>/dev/null || echo not-found)
case "$mode" in
  not-found) echo '{"errors":[{"type":"NOT_FOUND","message":"Could not resolve to a node"}]}' ; exit 1 ;;
  forbidden-line) echo 'gh: Resource not accessible by integration (FORBIDDEN)' >&2; exit 1 ;;
  forbidden-in-message) echo 'gh: upstream said FORBIDDEN while retrying (INTERNAL)' >&2; exit 1 ;;
  not-found-in-message) echo 'gh: could not find NOT_FOUND cache entry (RATE_LIMITED)' >&2; exit 1 ;;
  internal) echo '{"errors":[{"type":"INTERNAL","message":"boom"}]}' ; exit 1 ;;
  untyped-success) echo '{"errors":[{"message":"boom"}]}' ; exit 0 ;;
  untyped-failure) echo '{"errors":[{"message":"boom"}]}' ; exit 1 ;;
  lost) echo 'gh: connection reset by peer' >&2; exit 1 ;;
esac
"#,
    );
    let script = fs::read_to_string(&gh)
        .unwrap()
        .replace("MODE_FILE", &format!("{}", dir.join("mode.txt").display()));
    fs::write(&gh, script).unwrap();
    let mut api = GhCliApi::with_gh(&gh);
    let repo = repository();
    assert!(
        matches!(
            api.read_thread(&repo, "th-1"),
            Err(ApiError::Refused { .. })
        ),
        "NOT_FOUND is a definite verdict"
    );
    fs::write(dir.join("mode.txt"), "forbidden-line").unwrap();
    assert!(
        matches!(
            api.read_thread(&repo, "th-1"),
            Err(ApiError::Refused { .. })
        ),
        "a definite type in the stderr rendering is still a verdict"
    );
    fs::write(dir.join("mode.txt"), "forbidden-in-message").unwrap();
    assert!(
        matches!(
            api.read_thread(&repo, "th-1"),
            Err(ApiError::Unknown { .. })
        ),
        "a definite token inside the message text is not the trailing type"
    );
    fs::write(dir.join("mode.txt"), "not-found-in-message").unwrap();
    assert!(
        matches!(
            api.read_thread(&repo, "th-1"),
            Err(ApiError::Unknown { .. })
        ),
        "only the trailing (TYPE) token classifies the failure"
    );
    fs::write(dir.join("mode.txt"), "internal").unwrap();
    assert!(
        matches!(
            api.read_thread(&repo, "th-1"),
            Err(ApiError::Unknown { .. })
        ),
        "a transient type is unknown — the effect cannot be ruled out"
    );
    fs::write(dir.join("mode.txt"), "untyped-success").unwrap();
    assert!(
        matches!(
            api.read_thread(&repo, "th-1"),
            Err(ApiError::Unknown { .. })
        ),
        "a typed-less errors body on a success exit is unclassifiable, never Ok"
    );
    fs::write(dir.join("mode.txt"), "untyped-failure").unwrap();
    assert!(
        matches!(
            api.read_thread(&repo, "th-1"),
            Err(ApiError::Unknown { .. })
        ),
        "a typed-less errors body on a failed exit is unknown, never Ok"
    );
    fs::write(dir.join("mode.txt"), "lost").unwrap();
    assert!(
        matches!(
            api.read_thread(&repo, "th-1"),
            Err(ApiError::Unknown { .. })
        ),
        "a lost response is unknown"
    );
}

/// `reply_on_thread` wraps the body in the marker envelope and cites
/// the remote-issued comment identity.
#[test]
fn reply_on_thread_posts_the_marker_envelope() {
    let dir = tempdir("thread-reply");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$*" in
  *addPullRequestReviewThreadReply*)
    printf '%s\n' '{"data":{"addPullRequestReviewThreadReply":{"comment":{"id":"RC_1","body":"answered\n\n<!-- workloop:r1 -->","author":{"login":"u1"}}}}}' ;;
  *)
    printf '%s\n' '{"data":{"node":{"id":"PRRT_1","isResolved":false,"resolvedBy":null,"pullRequest":{"id":"PR_node_1","repository":{"owner":{"login":"owner"},"name":"repo"}},"comments":{"pageInfo":{"hasNextPage":false},"nodes":[]}}}}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let reply = api
        .reply_on_thread(&repository(), "PRRT_1", "workloop:r1", "answered")
        .unwrap();
    assert_eq!(reply.reply_id, "RC_1");
    assert_eq!(reply.author, "u1");
    let log = calls(&dir);
    assert!(
        log.contains("-f thread=PRRT_1"),
        "the mutation binds the thread id: {log}"
    );
    assert!(
        log.contains("<!-- workloop:r1 -->"),
        "the posted body carries the marker envelope: {log}"
    );
    // An unsafe marker refuses before any subprocess.
    assert!(matches!(
        api.reply_on_thread(&repository(), "PRRT_1", "x-->", "b"),
        Err(ApiError::Refused { .. })
    ));
    assert!(matches!(
        api.reply_on_thread(&repository(), "", "m", "b"),
        Err(ApiError::Refused { .. })
    ));
}

/// Request-supplied GraphQL strings ride as raw `-f` fields, never
/// `-F`: `gh` treats an `@`-prefixed `-F` value as a filename and
/// type-coerces numeric/boolean-looking strings, so a reply body
/// beginning with `@` would read a host file into the mutation.
#[test]
fn graphql_string_variables_are_raw_fields_never_file_typed() {
    let dir = tempdir("thread-reply-raw");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$*" in
  *addPullRequestReviewThreadReply*)
    printf '%s\n' '{"data":{"addPullRequestReviewThreadReply":{"comment":{"id":"RC_1","body":"@/etc/hosts\n\n<!-- workloop:r1 -->","author":{"login":"u1"}}}}}' ;;
  *)
    printf '%s\n' '{"data":{"node":{"id":"PRRT_1","isResolved":false,"resolvedBy":null,"pullRequest":{"id":"PR_node_1","repository":{"owner":{"login":"owner"},"name":"repo"}},"comments":{"pageInfo":{"hasNextPage":false},"nodes":[]}}}}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    api.reply_on_thread(&repository(), "PRRT_1", "workloop:r1", "@/etc/hosts")
        .unwrap();
    let log = calls(&dir);
    assert!(
        log.contains("-f body=@/etc/hosts"),
        "the body is a raw string field, never an @-file reference: {log}"
    );
    assert!(
        !log.contains("-F "),
        "no GraphQL variable may use the file/type-interpreting -F field: {log}"
    );
    assert!(
        !log.contains("--field "),
        "the long form of -F is equally file/type-interpreting: {log}"
    );
}

#[test]
fn resolve_and_ready_mutations_bind_their_node_ids() {
    let dir = tempdir("resolve-ready");
    fs::write(dir.join("mode.txt"), "ok").unwrap();
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
mode=$(cat "MODE_FILE" 2>/dev/null || echo ok)
case "$mode" in
  ok)
    if echo "$@" | grep -q 'PullRequestReviewThread'; then
      echo '{"data":{"node":{"id":"PRRT_1","isResolved":false,"resolvedBy":null,"pullRequest":{"id":"PR_node_1","repository":{"owner":{"login":"owner"},"name":"repo"}},"comments":{"pageInfo":{"hasNextPage":false},"nodes":[]}}}}'
    elif echo "$@" | grep -q 'resolveReviewThread'; then
      echo '{"data":{"resolveReviewThread":{"thread":{"id":"PRRT_1","isResolved":true}}}}'
    elif echo "$@" | grep -q 'markPullRequestReadyForReview'; then
      echo '{"data":{"markPullRequestReadyForReview":{"pullRequest":{"id":"PR_node_1","isDraft":false}}}}'
    elif echo "$@" | grep -q 'on PullRequest { number'; then
      echo '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}'
    fi ;;
  scopes) echo '{"errors":[{"type":"INSUFFICIENT_SCOPES","message":"no scope"}]}' ; exit 1 ;;
esac
"#,
    );
    let script = fs::read_to_string(&gh)
        .unwrap()
        .replace("MODE_FILE", &format!("{}", dir.join("mode.txt").display()));
    fs::write(&gh, script).unwrap();
    let mut api = GhCliApi::with_gh(&gh);
    let repo = repository();
    api.resolve_thread(&repo, "PRRT_1").unwrap();
    assert!(calls(&dir).contains("-f id=PRRT_1"), "{}", calls(&dir));
    api.mark_pull_ready(&repo, &change_id()).unwrap();
    let log = calls(&dir);
    assert!(
        log.contains("-f id=PR_node_1"),
        "the ready mutation binds the pull's node id, not a number: {log}"
    );
    // A definite mutation refusal classifies the same on either op.
    fs::write(dir.join("mode.txt"), "scopes").unwrap();
    assert!(matches!(
        api.resolve_thread(&repo, "PRRT_1"),
        Err(ApiError::Refused { .. })
    ));
    assert!(matches!(
        api.mark_pull_ready(&repo, &change_id()),
        Err(ApiError::Refused { .. })
    ));
    // Unsafe identities refuse before any subprocess.
    assert!(matches!(
        api.resolve_thread(&repo, ""),
        Err(ApiError::Refused { .. })
    ));
    assert!(matches!(
        api.read_thread(&repo, ""),
        Err(ApiError::Refused { .. })
    ));
}

/// GraphQL thread operations bind the global node id to the named
/// repository before reading or mutating: a foreign-repository thread
/// is refused and no mutation reaches the host.
#[test]
fn thread_operations_refuse_a_foreign_repository_node() {
    let dir = tempdir("thread-foreign-repo");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
printf '%s\n' '{"data":{"node":{"id":"PRRT_9","isResolved":false,"resolvedBy":null,"pullRequest":{"id":"PR_node_9","repository":{"owner":{"login":"other"},"name":"repo"}},"comments":{"pageInfo":{"hasNextPage":false},"nodes":[]}}}}'
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();
    assert!(
        matches!(
            api.read_thread(&repo, "PRRT_9"),
            Err(ApiError::Refused { .. })
        ),
        "a foreign-repository thread read is refused"
    );
    assert!(
        matches!(
            api.reply_on_thread(&repo, "PRRT_9", "m", "b"),
            Err(ApiError::Refused { .. })
        ),
        "a foreign-repository thread reply is refused before mutation"
    );
    assert!(
        matches!(
            api.resolve_thread(&repo, "PRRT_9"),
            Err(ApiError::Refused { .. })
        ),
        "a foreign-repository thread resolve is refused before mutation"
    );
    let log = calls(&dir);
    assert!(
        !log.contains("addPullRequestReviewThreadReply") && !log.contains("resolveReviewThread"),
        "no mutation reached the foreign thread: {log}"
    );
}

/// The reply/resolve ownership pre-check is a minimal node query: a
/// thread whose comment page is truncated (100+ comments) still
/// accepts a reply instead of being misreported as not found.
#[test]
fn reply_on_thread_succeeds_on_a_thread_with_truncated_comments() {
    let dir = tempdir("thread-reply-truncated");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
if echo "$@" | grep -q 'addPullRequestReviewThreadReply'; then
  printf '%s\n' '{"data":{"addPullRequestReviewThreadReply":{"comment":{"id":"RC_1","body":"answered\n\n<!-- workloop:r1 -->","author":{"login":"u1"}}}}}'
elif echo "$@" | grep -q 'comments(first'; then
  printf '%s\n' '{"data":{"node":{"id":"PRRT_1","isResolved":false,"resolvedBy":null,"pullRequest":{"id":"PR_node_1","repository":{"owner":{"login":"owner"},"name":"repo"}},"comments":{"pageInfo":{"hasNextPage":true},"nodes":[]}}}}'
else
  printf '%s\n' '{"data":{"node":{"id":"PRRT_1","pullRequest":{"id":"PR_node_1","repository":{"owner":{"login":"owner"},"name":"repo"}}}}}'
fi
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let reply = api
        .reply_on_thread(&repository(), "PRRT_1", "workloop:r1", "answered")
        .unwrap();
    assert_eq!(reply.reply_id, "RC_1");
    let log = calls(&dir);
    assert!(
        !log.contains("comments(first"),
        "the ownership pre-check never fetches the comment page: {log}"
    );
    assert!(log.contains("addPullRequestReviewThreadReply"));
}

/// `mark_pull_ready` binds the pull node id to the repository before
/// mutating it: a foreign-repository pull node is refused and the
/// ready mutation never runs.
#[test]
fn mark_pull_ready_refuses_a_foreign_repository_node() {
    let dir = tempdir("ready-foreign-repo");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
printf '%s\n' '{"data":{"node":{"number":9,"repository":{"owner":{"login":"other"},"name":"repo"}}}}'
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    assert!(matches!(
        api.mark_pull_ready(&repository(), &change_id()),
        Err(ApiError::Refused { .. })
    ));
    let log = calls(&dir);
    assert!(
        !log.contains("markPullRequestReadyForReview"),
        "no ready mutation reached the foreign pull: {log}"
    );
}

/// `pull_ready_actor` reads the latest ready-for-review timeline
/// actor and binds the node to the named repository.
#[test]
fn pull_ready_actor_reads_the_timeline_and_binds_repository() {
    let dir = tempdir("ready-actor");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
if echo "$@" | grep -q 'id=PR_node_1'; then
  printf '%s\n' '{"data":{"node":{"repository":{"owner":{"login":"owner"},"name":"repo"},"timelineItems":{"nodes":[{"actor":{"login":"first"}},{"actor":{"login":"second"}}]}}}}'
elif echo "$@" | grep -q 'id=PR_node_9'; then
  printf '%s\n' '{"data":{"node":{"repository":{"owner":{"login":"other"},"name":"repo"},"timelineItems":{"nodes":[]}}}}'
fi
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();
    assert_eq!(
        api.pull_ready_actor(&repo, &change_id()).unwrap(),
        ReadyAttribution::Actor("second".to_string()),
        "the latest ready event actor is reported"
    );
    assert!(
        matches!(
            api.pull_ready_actor(&repo, &ChangeRequestId::trusted("PR_node_9")),
            Err(ApiError::Refused { .. })
        ),
        "a foreign-repository pull node is refused"
    );
}

/// Only the latest ready-for-review event attributes the current
/// transition: an unreported latest actor yields None instead of
/// falling back to an older event's actor.
#[test]
fn pull_ready_actor_does_not_fall_back_to_an_older_ready_event() {
    let dir = tempdir("ready-actor-latest");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
printf '%s\n' '{"data":{"node":{"repository":{"owner":{"login":"owner"},"name":"repo"},"timelineItems":{"nodes":[{"actor":{"login":"own"}},{"actor":null}]}}}}'
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    assert_eq!(
        api.pull_ready_actor(&repository(), &change_id()).unwrap(),
        ReadyAttribution::Unattributable,
        "an unreported latest actor never borrows an older event's actor"
    );
}

/// `remote_pull` parses the draft bit: a present `draft` reports the
/// real bit; an absent field stays `None` — unreported, never a
/// guessed draft.
#[test]
fn read_pull_reports_the_draft_bit_or_none() {
    let dir = tempdir("pull-draft");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
case "$1 $2" in
  "api graphql")
    if echo "$@" | grep -q 'id=PR_node_1'; then
      echo '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}'
    elif echo "$@" | grep -q 'id=PR_node_2'; then
      echo '{"data":{"node":{"number":8,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}'
    fi ;;
esac
case "$2" in
  repos/owner/repo/pulls/7) echo '{"node_id":"PR_node_1","number":7,"state":"open","merged":false,"draft":true,"title":"t","body":"b","head":{"sha":"h9","ref":"feature/x"},"base":{"ref":"main"}}' ;;
  repos/owner/repo/pulls/8) echo '{"node_id":"PR_node_2","number":8,"state":"open","merged":false,"title":"t","body":"b","head":{"sha":"h9","ref":"feature/x"},"base":{"ref":"main"}}' ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();
    let draft = api
        .read_pull(&repo, &ChangeRequestId::trusted("PR_node_1"))
        .unwrap();
    assert_eq!(draft.draft, Some(true));
    let unreported = api
        .read_pull(&repo, &ChangeRequestId::trusted("PR_node_2"))
        .unwrap();
    assert_eq!(
        unreported.draft, None,
        "an unreported draft bit is None, never a guessed value"
    );
}

/// #936 — the verified-fixed lifecycle transport reads: review threads
/// parse thread/comments/resolution state bound to the named pull, a
/// truncated thread listing is `Unknown` (never a false absence), and
/// compare files parse bounded `path`/`patch` entries with definite
/// refusals for invalid revisions or over-bound responses.
#[test]
fn review_threads_and_compare_files_parse_bounded_evidence() {
    let dir = tempdir("verified-fixed-transport");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
if echo "$@" | grep -q 'pullRequest(number: 7)'; then
  printf '%s\n' '{"data":{"repository":{"pullRequest":{"id":"PR_node_1","reviewThreads":{"pageInfo":{"hasNextPage":false},"nodes":[{"id":"th-1","isResolved":true,"resolvedBy":{"login":"review-bot[bot]"},"comments":{"pageInfo":{"hasNextPage":false},"nodes":[{"id":"c-1","body":"own marker body","author":{"login":"review-bot[bot]"}}]}}]}}}}}'
elif echo "$@" | grep -q 'pullRequest(number: 8)'; then
  printf '%s\n' '{"data":{"repository":{"pullRequest":{"id":"PR_node_2","reviewThreads":{"pageInfo":{"hasNextPage":true},"nodes":[]}}}}}'
elif echo "$@" | grep -q 'pullRequest(number: 9)'; then
  printf '%s\n' '{"data":{"repository":{"pullRequest":{"id":"PR_node_3","reviewThreads":{"pageInfo":{"hasNextPage":false},"nodes":[]}}}}}'
elif echo "$@" | grep -q 'node(id: PR_node_'; then
  printf '%s\n' '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}'
elif echo "$@" | grep -q 'id=PR_node_1'; then
  printf '%s\n' '{"data":{"node":{"number":7,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}'
elif echo "$@" | grep -q 'id=PR_node_2'; then
  printf '%s\n' '{"data":{"node":{"number":8,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}'
elif echo "$@" | grep -q 'id=PR_node_3'; then
  printf '%s\n' '{"data":{"node":{"number":9,"repository":{"owner":{"login":"owner"},"name":"repo"}}}}'
fi
case "$2" in
  repos/owner/repo/pulls/7|repos/owner/repo/pulls/8|repos/owner/repo/pulls/9)
    printf '%s\n' '{"node_id":"PR_node_1","number":7,"state":"open","merged":false,"title":"t","body":"b","head":{"sha":"h9","ref":"feature/x"},"base":{"ref":"main"}}' ;;
  repos/owner/repo/compare/a...b)
    printf '%s\n' '{"files":[{"filename":"src/lib.rs","patch":"@@ -1,1 +1,1 @@\n-old\n+new"},{"filename":"docs/a.md"}]}' ;;
  repos/owner/repo/compare/a...huge)
    printf '%s\n' '{"files":[{"filename":"src/lib.rs","patch":"@@ -1 +1 @@\n-x\n+y"}]}' ;;
  repos/owner/repo/compare/a...rate)
    echo 'gh: Too Many Requests (HTTP 429)' >&2; exit 1 ;;
  repos/owner/repo/compare/a...timeout)
    echo 'gh: Request Timeout (HTTP 408)' >&2; exit 1 ;;
  repos/owner/repo/compare/a...denied)
    echo 'gh: Forbidden (HTTP 403)' >&2; exit 1 ;;
esac
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let repo = repository();
    let threads = api.review_threads(&repo, &change_id()).unwrap();
    assert_eq!(threads.len(), 1);
    assert_eq!(threads[0].thread_id, "th-1");
    assert!(threads[0].resolved);
    assert_eq!(threads[0].resolved_by.as_deref(), Some("review-bot[bot]"));
    assert_eq!(threads[0].comments.len(), 1);
    assert_eq!(threads[0].comments[0].author, "review-bot[bot]");
    assert!(threads[0].comments_complete);

    // A truncated reviewThreads page is indeterminate, never "no such thread".
    assert!(matches!(
        api.review_threads(&repo, &ChangeRequestId::trusted("PR_node_2")),
        Err(ApiError::Unknown { .. })
    ));
    // An empty complete page is an empty listing.
    assert!(
        api.review_threads(&repo, &ChangeRequestId::trusted("PR_node_3"))
            .unwrap()
            .is_empty()
    );

    let files = api.compare_files(&repo, "a", "b").unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].path, "src/lib.rs");
    assert!(files[0].patch.contains("-old"));
    assert!(matches!(
        api.compare_files(&repo, "not a revision", "b"),
        Err(ApiError::Refused { .. })
    ));
    // Transient HTTP statuses are Unknown, never a definite refusal;
    // an ordinary 403 remains Refused.
    assert!(matches!(
        api.compare_files(&repo, "a", "rate"),
        Err(ApiError::Unknown { .. })
    ));
    assert!(matches!(
        api.compare_files(&repo, "a", "timeout"),
        Err(ApiError::Unknown { .. })
    ));
    assert!(matches!(
        api.compare_files(&repo, "a", "denied"),
        Err(ApiError::Refused { .. })
    ));
}

// -------------------------------------------------------------------
// #422: transport capability probe and CLI usage-error classification
// -------------------------------------------------------------------

#[test]
fn probe_refuses_a_gh_that_does_not_advertise_slurp() {
    let dir = tempdir("probe-missing-slurp");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
if [ "$1" = "--version" ]; then
  echo "gh version 2.45.0 (2024-04-01 Ubuntu 2.45.0)"
  exit 0
fi
if [ "$1" = "api" ] && [ "$2" = "--help" ]; then
  echo "Usage: gh api [flags]"
  echo "      --paginate"
  echo "  -X, --method string"
  exit 0
fi
echo "unexpected probe invocation: $@" >&2
exit 1
"#,
    );
    let api = GhCliApi::with_gh(gh);
    let error = api.probe_transport().unwrap_err();
    assert_eq!(error.gh_version, "2.45.0");
    assert_eq!(error.missing_features, vec!["--slurp".to_string()]);
    let rendered = error.to_string();
    assert!(
        rendered.contains("gh 2.45.0") && rendered.contains("--slurp"),
        "diagnostic names observed version and missing capability: {rendered}"
    );
    let log = calls(&dir);
    assert!(log.contains("--version"), "{log}");
    assert!(log.contains("api --help"), "{log}");
    assert!(
        !log.contains("repos/") && !log.contains("graphql"),
        "probe never touches a network endpoint: {log}"
    );
}

#[test]
fn probe_is_feature_based_not_a_version_floor() {
    let dir = tempdir("probe-feature-based");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
if [ "$1" = "--version" ]; then
  echo "gh version 2.0.0 (distro build)"
  exit 0
fi
if [ "$1" = "api" ] && [ "$2" = "--help" ]; then
  echo "  -p, --paginate"
  echo "      --slurp"
  exit 0
fi
exit 1
"#,
    );
    let api = GhCliApi::with_gh(gh);
    api.probe_transport()
        .expect("an older version advertising both flags is compatible");
}

#[test]
fn probe_uses_no_credential_and_never_injects_the_bound_token() {
    let dir = tempdir("probe-no-credential");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
if [ -n "$GH_TOKEN" ] || [ -n "$GITHUB_TOKEN" ]; then
  echo "credential leaked into probe child" >&2
  exit 9
fi
if [ "$1" = "--version" ]; then
  echo "gh version 2.105.0"
  exit 0
fi
if [ "$1" = "api" ] && [ "$2" = "--help" ]; then
  echo "  --paginate"
  echo "  --slurp"
  exit 0
fi
exit 1
"#,
    );
    let credential = file_credential(&dir, "token", "ghp_probe_secret");
    let mut api = GhCliApi::with_gh(gh);
    api.set_credential(Some(credential));
    api.probe_transport()
        .expect("probe is credential-free even with a bound credential");
    let log = calls(&dir);
    assert!(
        !log.contains("user") && !log.contains("repos/"),
        "only local help/version commands run: {log}"
    );
}

#[test]
fn probe_is_bounded_by_the_subprocess_timeout() {
    let dir = tempdir("probe-timeout");
    let gh = stub_gh(&dir, "gh", "sleep 30\nexit 0\n");
    let api = GhCliApi::with_gh(gh).with_timeout(std::time::Duration::from_millis(200));
    let started = std::time::Instant::now();
    let error = api.probe_transport().unwrap_err();
    assert!(
        started.elapsed() < std::time::Duration::from_secs(5),
        "probe must not outlive its subprocess bound: {:?}",
        started.elapsed()
    );
    assert!(
        error.to_string().contains("timed out") || error.to_string().contains("probe failed"),
        "{error}"
    );
}

#[test]
fn list_call_usage_error_is_transport_unsupported_refusal_never_unknown() {
    let dir = tempdir("usage-error-list");
    let gh = stub_gh(
        &dir,
        "gh",
        r#"
if [ "$2" = "repos/owner/repo/pulls" ]; then
  echo "unknown flag: --slurp" >&2
  exit 1
fi
echo "[]"
exit 0
"#,
    );
    let mut api = GhCliApi::with_gh(gh);
    let err = api
        .list_pulls_on_branch(&repository(), "feature/x", Some("want1"))
        .unwrap_err();
    match err {
        ApiError::Refused { reason } => {
            assert!(
                reason.starts_with("transport.unsupported:"),
                "usage error carries the transport class: {reason}"
            );
            assert!(reason.contains("--slurp"), "{reason}");
        }
        other => panic!("a CLI usage error must be a definite Refused, got {other:?}"),
    }
}
