package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const sampleRecording = `{
  "version": 1,
  "repository": "example/smoke",
  "interactions": [
    {
      "request": {
        "method": "POST", "target": "/repos/example/smoke/pulls",
        "body": {"head":"smoke","base":"main","title":"Fixture","body":"Description"}
      },
      "response": {"status": 201, "body": {"number":17,"head":{"sha":"0123"}}}
    },
    {
      "request": {"method":"GET","target":"/repos/example/smoke/commits/0123/check-runs?page=1"},
      "response": {"status":200,"body":{"check_runs":[{"head_sha":"0123","conclusion":"success"}]}}
    }
  ]
}`

func TestRealGh(t *testing.T) {
	if _, err := exec.LookPath("gh"); err != nil {
		t.Skip("real gh is required for the HTTP replay test")
	}
	path := filepath.Join(t.TempDir(), "recording.json")
	if err := os.WriteFile(path, []byte(sampleRecording), 0600); err != nil {
		t.Fatal(err)
	}

	post := `gh api --hostname github.com --method POST --input - repos/example/smoke/pulls`
	body := `{"head":"smoke","base":"main","title":"Fixture","body":"Description"}`
	postMatching := `printf '%s' '` + body + `' | ` + post
	checks := `gh api --hostname github.com 'repos/example/smoke/commits/0123/check-runs?page=1'`
	cases := []struct {
		name  string
		shell string
		want  string
	}{
		{
			name: "recorded PR and checks",
			shell: `set -eu; test "$(` + postMatching + `)" = '{"number":17,"head":{"sha":"0123"}}'; ` +
				`test "$(` + checks + `)" = '{"check_runs":[{"head_sha":"0123","conclusion":"success"}]}'`,
		},
		{
			name: "wrong head survives a zero scenario exit",
			shell: `if ` + strings.Replace(postMatching, `"head":"smoke"`, `"head":"different"`, 1) +
				`; then exit 1; fi`,
			want: "interaction 1: POST /repos/example/smoke/pulls matches no recorded request",
		},
		{
			name:  "wrong check head in target",
			shell: postMatching + ` >/dev/null && ` + strings.Replace(checks, "0123", "0042", 1),
			want:  "interaction 2: GET /repos/example/smoke/commits/0042/check-runs?page=1 matches no recorded request",
		},
		{
			// Poll counts drift run to run — consuming a strict
			// prefix of the recording is not required.
			name:  "unconsumed recording",
			shell: postMatching,
			want:  "",
		},
		{
			// Repeating a recorded poll serves its latest answer.
			name:  "repeated poll",
			shell: postMatching + ` && ` + checks + ` && ` + checks + ` >/dev/null`,
			want:  "",
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			err := run(path, nil, []string{"sh", "-c", test.shell}, "")
			if test.want == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got %v, want %q", err, test.want)
			}
		})
	}
}

// A ref check reads 404 until the bound ref exists: the recorded 200
// needs `{produced_head}`, which only resolves once the scenario's push
// lands in the local stand-in — before that the replay falls back to
// the earlier recorded answer, the "not yet" the live host gave.
func TestEvolvingRefFallback(t *testing.T) {
	if _, err := exec.LookPath("gh"); err != nil {
		t.Skip("real gh is required for the HTTP replay test")
	}
	repo := t.TempDir()
	git("init", "-q", repo)
	rec := `{
  "version": 1,
  "repository": "example/smoke",
  "interactions": [
    {
      "request": {"method":"GET","target":"/repos/example/smoke/git/ref/heads/work/w-1"},
      "response": {"status":404,"body":{"message":"Not Found"}}
    },
    {
      "request": {"method":"GET","target":"/repos/example/smoke/git/ref/heads/work/w-1"},
      "response": {"status":200,"body":{"ref":"refs/heads/work/w-1","object":{"sha":"{produced_head}"}}}
    }
  ]
}`
	path := filepath.Join(t.TempDir(), "recording.json")
	if err := os.WriteFile(path, []byte(rec), 0600); err != nil {
		t.Fatal(err)
	}
	binds := []bind{{name: "produced_head", git: repo, ref: "refs/heads/work/w-1"}}
	check := `gh api --hostname github.com repos/example/smoke/git/ref/heads/work/w-1`
	script := `set -eu
if ` + check + ` 2>/dev/null; then exit 1; fi
git -C "` + repo + `" -c user.name=s -c user.email=s@l commit -qm x --allow-empty
git -C "` + repo + `" branch work/w-1
test "$(` + check + `)" = '{"ref":"refs/heads/work/w-1","object":{"sha":"'"$(git -C "` + repo + `" rev-parse work/w-1)"'"}}'`
	if err := run(path, binds, []string{"sh", "-c", script}, ""); err != nil {
		t.Fatal(err)
	}
}

// sanitize rewrites produced SHAs inside the recorded Link header as
// well as the body, so the replay must substitute it too: while the
// bound ref is absent the tokenized entry is skipped and the earlier
// recorded answer serves the "not yet"; once the push lands the header
// carries the resolved commit.
func TestLinkHeaderSubstitution(t *testing.T) {
	repo := t.TempDir()
	git("init", "-q", repo)
	git("-C", repo, "-c", "user.name=s", "-c", "user.email=s@l",
		"commit", "-qm", "x", "--allow-empty")
	entries := []interaction{
		{Request: recordedRequest{Method: "GET", Target: "/repos/example/smoke/pulls"},
			Response: recordedResponse{Status: 200,
				Link: `</repos/example/smoke/pulls?page=1>; rel="prev"`,
				Body: []byte(`{"page":1}`)}},
		{Request: recordedRequest{Method: "GET", Target: "/repos/example/smoke/pulls"},
			Response: recordedResponse{Status: 200,
				Link: `</repos/example/smoke/commits/{produced_head}>; rel="next"`,
				Body: []byte(`{"page":2}`)}},
	}
	binds := []bind{{name: "produced_head", git: repo, ref: "refs/heads/work/w-1"}}
	ask := func() (recordedResponse, error) {
		player := &replay{entries: entries, binds: binds}
		req := httptest.NewRequest("GET", "https://api.github.com/repos/example/smoke/pulls", nil)
		res, _, err := player.match(httptest.NewRecorder(), req)
		return res, err
	}

	res, err := ask()
	if err != nil || string(res.Body) != `{"page":1}` {
		t.Fatalf("pre-push = %+v, %v; want the earlier recorded page", res, err)
	}
	git("-C", repo, "branch", "work/w-1")
	head, err := exec.Command("git", "-C", repo, "rev-parse", "work/w-1").Output()
	if err != nil {
		t.Fatal(err)
	}
	res, err = ask()
	want := "</repos/example/smoke/commits/" + strings.TrimSpace(string(head)) + `>; rel="next"`
	if err != nil || res.Link != want {
		t.Fatalf("post-push = %+v, %v; want Link %q", res, err, want)
	}
}

// A sanitized fixture names the volatile work branch by token in both
// raw and URL-escaped positions. The replay binds it to the branch the
// current coordinator actually submitted, so no decoy work is needed
// to reproduce an older work/w-N recording.
func TestWorkBranchTokensAndServedReport(t *testing.T) {
	player := &replay{
		entries: []interaction{{
			Request:  recordedRequest{Method: "GET", Target: "/repos/example/smoke/pulls?head=owner%3A{work_branch_url}"},
			Response: recordedResponse{Status: 200, Body: []byte(`[{"head":{"ref":"{work_branch}"}}]`)},
		}},
		binds: []bind{
			{name: "work_branch", literal: "work/w-1"},
			{name: "work_branch_url", literal: "work%2Fw-1"},
		},
	}
	req := httptest.NewRequest("GET", "https://api.github.com/repos/example/smoke/pulls?head=owner%3Awork%2Fw-1", nil)
	w := httptest.NewRecorder()
	player.ServeHTTP(w, req)
	if w.Code != 200 || !strings.Contains(w.Body.String(), `"ref":"work/w-1"`) {
		t.Fatalf("response = %d %q", w.Code, w.Body.String())
	}
	served := player.servedReport()
	if len(served) != 1 || served[0].Interaction != 1 || served[0].URI != req.URL.RequestURI() {
		t.Fatalf("served report = %+v", served)
	}
}

// A comment write's request body carries a run-computed marker the
// fixture cannot pre-render: the `{"*":true}` sentinel matches it by
// (method, target) alone, and `{request_body}` echoes the posted
// `body` member back so the adapter's payload digest reconciles the
// write as its own.
func TestWildcardBodyAndRequestEcho(t *testing.T) {
	player := &replay{
		entries: []interaction{{
			Request:  recordedRequest{Method: "POST", Target: "/repos/example/smoke/issues/9/comments", Body: []byte("{\n  \"*\": true\n}")},
			Response: recordedResponse{Status: 201, Body: []byte(`{"id":42,"body":"{request_body}"}`)},
		}},
	}
	posted := `{"body":"verdict\n\n<!-- wl-review-verdict-pub-0123 -->"}`
	req := httptest.NewRequest(
		"POST",
		"https://api.github.com/repos/example/smoke/issues/9/comments",
		strings.NewReader(posted),
	)
	w := httptest.NewRecorder()
	player.ServeHTTP(w, req)
	if w.Code != 201 {
		t.Fatalf("response = %d %q", w.Code, w.Body.String())
	}
	var reply struct {
		ID   int    `json:"id"`
		Body string `json:"body"`
	}
	if err := json.NewDecoder(w.Body).Decode(&reply); err != nil {
		t.Fatalf("response is not valid JSON: %v (%q)", err, w.Body.String())
	}
	want := `verdict\n\n<!-- wl-review-verdict-pub-0123 -->`
	if reply.ID != 42 || reply.Body != strings.Replace(want, `\n`, "\n", -1) {
		t.Fatalf("echo = %+v", reply)
	}

	// A POST body without a `body` member cannot resolve the echo:
	// the entry is skipped and the request refuses like any other
	// unmatched call.
	req = httptest.NewRequest(
		"POST",
		"https://api.github.com/repos/example/smoke/issues/9/comments",
		strings.NewReader(`{"other":1}`),
	)
	w = httptest.NewRecorder()
	player.ServeHTTP(w, req)
	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("response = %d %q", w.Code, w.Body.String())
	}
}

func TestSubstituteTokens(t *testing.T) {
	repo := t.TempDir()
	git := func(args ...string) string {
		out, err := exec.Command("git", append([]string{"-C", repo}, args...)...).Output()
		if err != nil {
			t.Fatalf("git %v: %v", args, err)
		}
		return strings.TrimSpace(string(out))
	}
	// Pin the branch the binds assert on — a host whose
	// init.defaultBranch resolves to `master` (stock ubuntu-24.04)
	// must not leave refs/heads/main unresolvable.
	git("init", "-q", "-b", "main")
	git("-c", "user.name=smoke", "-c", "user.email=smoke@localhost", "commit", "-qm", "init", "--allow-empty")
	head := git("rev-parse", "HEAD")
	binds := []bind{
		{name: "produced_head", git: repo, ref: "refs/heads/main"},
		{name: "literal", literal: "l1t"},
	}
	got, err := substitute(
		[]byte(`/repos/o/r/commits/{produced_head}/check-runs/{literal}`), binds)
	if err != nil {
		t.Fatal(err)
	}
	want := "/repos/o/r/commits/" + head + "/check-runs/l1t"
	if string(got) != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestSubstituteUnresolvedRef(t *testing.T) {
	repo := t.TempDir()
	git("init", "-q", repo)
	binds := []bind{{name: "produced_head", git: repo, ref: "refs/heads/absent"}}
	_, err := substitute([]byte("/x/{produced_head}"), binds)
	if err == nil || !strings.Contains(err.Error(), "ref not yet available") {
		t.Fatalf("got %v, want unresolved-ref diagnostic", err)
	}
}

func git(args ...string) {
	if err := exec.Command("git", args...).Run(); err != nil {
		panic(err)
	}
}

func TestParseBind(t *testing.T) {
	if b, err := parseBind("produced_head=gitref:/repo:refs/heads/work/w-1"); err != nil ||
		b.git != "/repo" || b.ref != "refs/heads/work/w-1" {
		t.Fatalf("gitref bind: %+v %v", b, err)
	}
	if b, err := parseBind("x=literal:a=b"); err != nil || b.literal != "a=b" {
		t.Fatalf("literal bind: %+v %v", b, err)
	}
	for _, bad := range []string{"", "x", "=y", "x=other:1", "{x}=literal:1"} {
		if _, err := parseBind(bad); err == nil {
			t.Fatalf("expected refusal for %q", bad)
		}
	}
}

func TestCaptureScope(t *testing.T) {
	c := &capture{repo: "shimpeiws/coding-worker-smoke"}
	for _, ok := range []string{
		"/user",
		"/repos/shimpeiws/coding-worker-smoke",
		"/repos/shimpeiws/coding-worker-smoke/pulls",
		"/repos/shimpeiws/coding-worker-smoke/pulls?state=open",
		"/repos/shimpeiws/coding-worker-smoke/commits/0123/check-runs?per_page=100",
	} {
		if !c.allowed(ok) {
			t.Fatalf("expected %q inside the scope", ok)
		}
	}
	for _, outside := range []string{
		"/graphql",
		"/repos/other/repo/pulls",
		"/repos/shimpeiws/coding-worker-smoke-fork/pulls",
		"/rate_limit",
		"/user/repos",
		"/notifications",
	} {
		if c.allowed(outside) {
			t.Fatalf("expected %q refused", outside)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

// A redirect is a capture anomaly: it is refused in place, recorded as
// a refusal, and never written as a 3xx interaction the loader would
// reject later.
func TestCaptureRefusesRedirect(t *testing.T) {
	c := &capture{
		repo: "example/smoke",
		upstream: &http.Client{
			// Same policy as runCapture: never follow a Location — the
			// forwarded Authorization must not leave this host, and the
			// 30x itself is refused below.
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: 302,
					Header:     http.Header{"Location": []string{"https://example.invalid/elsewhere"}},
					Body:       io.NopCloser(strings.NewReader("")),
					Request:    req,
				}, nil
			}),
		},
	}
	w := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "https://api.github.com/repos/example/smoke/pulls", nil)
	c.ServeHTTP(w, req)
	if w.Code != http.StatusUnprocessableEntity || !strings.Contains(w.Body.String(), "redirect 302") {
		t.Fatalf("redirect response = %d %q", w.Code, w.Body.String())
	}
	if len(c.entries) != 0 {
		t.Fatalf("redirect was recorded: %+v", c.entries)
	}
	if err := c.result(); err == nil || !strings.Contains(err.Error(), "redirect 302") {
		t.Fatalf("result = %v, want redirect refusal", err)
	}
}

func TestSanitize(t *testing.T) {
	raw := recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{
			{
				Request: recordedRequest{
					Method: "POST", Target: "/repos/example/smoke/pulls",
					Body: []byte(`{"head":"work/w-1","base":"main","title":"t","body":"## Intent\n\nsee work: w-12\n\nwork: w-1"}`),
				},
				Response: recordedResponse{
					Status: 201,
					Body:   []byte(`{"node_id":"PR_1","number":9,"state":"open","head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","ref":"work/w-1","repo":{"clone_url":"secret"}},"base":{"ref":"main","sha":"b"},"user":{"login":"s","token":"x"},"html_url":"u"}`),
				},
			},
			{
				Request: recordedRequest{
					Method: "GET",
					Target: "/repos/example/smoke/commits/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa/check-runs?per_page=100",
				},
				Response: recordedResponse{
					Status: 200,
					Body:   []byte(`{"total_count":1,"check_runs":[{"id":5,"name":"verify","status":"completed","conclusion":"success","head_sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","app":{"slug":"ci","token":"x"},"secret":"drop"}],"extra":"drop"}`),
				},
			},
		},
	}
	shas := detectProducedSHAs(raw)
	if len(shas) != 1 || shas[0] != "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" {
		t.Fatalf("produced sha detection: %v", shas)
	}
	out, err := sanitize(raw, shas)
	if err != nil {
		t.Fatal(err)
	}
	create := out.Interactions[0]
	if !strings.Contains(string(create.Request.Body), `work: {work_id}`) {
		t.Fatalf("create request body not rebound: %s", create.Request.Body)
	}
	if !strings.Contains(string(create.Request.Body), `work: w-12`) {
		t.Fatalf("free-form work id mention rewritten: %s", create.Request.Body)
	}
	if !strings.Contains(string(create.Response.Body), `"node_id":"PR_1"`) ||
		!strings.Contains(string(create.Response.Body), `{produced_head}`) ||
		!strings.Contains(string(create.Response.Body), `{work_branch}`) {
		t.Fatalf("create response: %s", create.Response.Body)
	}
	if strings.Contains(string(create.Response.Body), "secret") ||
		strings.Contains(string(create.Response.Body), "clone_url") ||
		strings.Contains(string(create.Response.Body), "html_url") ||
		strings.Contains(string(create.Response.Body), "aaaaaaaa") {
		t.Fatalf("unsanitized field survived: %s", create.Response.Body)
	}
	check := out.Interactions[1]
	if !strings.Contains(check.Request.Target, "{produced_head}") {
		t.Fatalf("target not rebound: %s", check.Request.Target)
	}
	if strings.Contains(string(check.Response.Body), "extra") ||
		strings.Contains(string(check.Response.Body), `"token"`) ||
		!strings.Contains(string(check.Response.Body), `"slug":"ci"`) {
		t.Fatalf("check-runs filtering: %s", check.Response.Body)
	}
}

// The smoke repository reuses work/w-N head names across lanes — a
// pull list carrying another run's closed PR on the same ref must drop
// it: ownership keys on the create response's node_id/number, not the
// ref.
func TestSanitizeForeignPullsDropped(t *testing.T) {
	raw := recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{
			{
				Request: recordedRequest{
					Method: "POST", Target: "/repos/example/smoke/pulls",
					Body: []byte(`{"head":"work/w-1","base":"main","title":"t"}`),
				},
				Response: recordedResponse{
					Status: 201,
					Body:   []byte(`{"node_id":"PR_self","number":9,"state":"open","head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","ref":"work/w-1"}}`),
				},
			},
			{
				Request: recordedRequest{Method: "GET", Target: "/repos/example/smoke/pulls?state=all"},
				Response: recordedResponse{
					Status: 200,
					Body: []byte(`[
						{"node_id":"PR_self","number":9,"state":"open","head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","ref":"work/w-1"}},
						{"node_id":"PR_other","number":77,"state":"closed","head":{"sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","ref":"work/w-1"}},
						{"node_id":"PR_other2","number":56,"state":"closed","head":{"ref":"work/w-1"}}
					]`),
				},
			},
		},
	}
	out, err := sanitize(raw, detectProducedSHAs(raw))
	if err != nil {
		t.Fatal(err)
	}
	list := string(out.Interactions[1].Response.Body)
	if !strings.Contains(list, "PR_self") || strings.Contains(list, "PR_other") ||
		!strings.Contains(list, "{work_branch}") {
		t.Fatalf("foreign pulls on the reused ref survived: %s", list)
	}
}

func TestSanitizeUnknownTarget(t *testing.T) {
	raw := recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{{
			Request:  recordedRequest{Method: "GET", Target: "/repos/example/smoke/languages"},
			Response: recordedResponse{Status: 200, Body: []byte(`{"Go":1}`)},
		}},
	}
	if _, err := sanitize(raw, nil); err == nil ||
		!strings.Contains(err.Error(), "no allowlist class") {
		t.Fatalf("got %v, want unclassified-target error", err)
	}
}

// The class gate is what makes "an unrecognized target fails" true —
// it must apply even when the response carries nothing to filter. An
// unclassified target with an empty 2xx body cannot ride through.
func TestSanitizeUnclassifiedEmptyBody(t *testing.T) {
	raw := recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{{
			Request:  recordedRequest{Method: "GET", Target: "/repos/example/smoke/languages"},
			Response: recordedResponse{Status: 204},
		}},
	}
	if _, err := sanitize(raw, nil); err == nil ||
		!strings.Contains(err.Error(), "no allowlist class") {
		t.Fatalf("got %v, want unclassified-target error", err)
	}
}

// Same for a non-2xx response on an unclassified target: the
// message/errors trim is a filter for *classified* endpoints, not a
// pass for targets the table does not know.
func TestSanitizeUnclassifiedErrorStatus(t *testing.T) {
	raw := recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{{
			Request:  recordedRequest{Method: "GET", Target: "/repos/example/smoke/languages"},
			Response: recordedResponse{Status: 404, Body: []byte(`{"message":"Not Found"}`)},
		}},
	}
	if _, err := sanitize(raw, nil); err == nil ||
		!strings.Contains(err.Error(), "no allowlist class") {
		t.Fatalf("got %v, want unclassified-target error", err)
	}
}

// The request side is bound too: method, query parameters, and
// request-body fields must all be admitted by the target's class —
// recorded requests are refused, never edited, so the fixture body
// stays identical to what a live client must send at replay.
func TestSanitizeRequestShape(t *testing.T) {
	cases := []struct {
		name  string
		entry interaction
		want  string
	}{
		{
			name: "method not admitted",
			entry: interaction{
				Request:  recordedRequest{Method: "DELETE", Target: "/repos/example/smoke/pulls/1"},
				Response: recordedResponse{Status: 204},
			},
			want: "not an admitted method",
		},
		{
			name: "query parameter not admitted",
			entry: interaction{
				Request:  recordedRequest{Method: "GET", Target: "/repos/example/smoke/pulls?access_token=x"},
				Response: recordedResponse{Status: 200, Body: []byte(`[]`)},
			},
			want: `query parameter "access_token" is not admitted`,
		},
		{
			name: "request field not admitted",
			entry: interaction{
				Request: recordedRequest{
					Method: "POST", Target: "/repos/example/smoke/pulls",
					Body: []byte(`{"head":"work/w-1","base":"main","token":"x"}`),
				},
				Response: recordedResponse{Status: 201, Body: []byte(`{"number":9}`)},
			},
			want: `request field "token" is not admitted`,
		},
		{
			name: "body on a class that admits none",
			entry: interaction{
				Request: recordedRequest{
					Method: "GET", Target: "/repos/example/smoke",
					Body: []byte(`{"x":1}`),
				},
				Response: recordedResponse{Status: 200, Body: []byte(`{"id":1}`)},
			},
			want: `request field "x" is not admitted`,
		},
		{
			name: "non-JSON request body",
			entry: interaction{
				Request: recordedRequest{
					Method: "POST", Target: "/repos/example/smoke/pulls",
					Body: []byte(`not json`),
				},
				Response: recordedResponse{Status: 201, Body: []byte(`{"number":9}`)},
			},
			want: "request body is not JSON",
		},
		{
			name: "non-object request body",
			entry: interaction{
				Request: recordedRequest{
					Method: "POST", Target: "/repos/example/smoke/pulls",
					Body: []byte(`["head"]`),
				},
				Response: recordedResponse{Status: 201, Body: []byte(`{"number":9}`)},
			},
			want: "request body is not a JSON object",
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			raw := recording{
				Version:      1,
				Repository:   "example/smoke",
				Interactions: []interaction{test.entry},
			}
			_, err := sanitize(raw, nil)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("got %v, want %q", err, test.want)
			}
		})
	}
}

// The replayed scenario's environment must bind every credential name
// the coordinator could resolve to the dummy — a replay launched from
// a shell still exporting the capture PAT cannot carry it through.
func TestScenarioEnvScrubsCredentials(t *testing.T) {
	env := scenarioEnv([]string{
		"SMOKE_GH_TOKEN=live-pat",
		"GH_TOKEN=live-pat",
		"GITHUB_TOKEN=live-pat",
		"HTTPS_PROXY=http://proxy.invalid:3128",
		"HOME=/home/operator",
	}, "/cfg")
	joined := strings.Join(env, "\n")
	if strings.Contains(joined, "live-pat") || strings.Contains(joined, "proxy.invalid") {
		t.Fatalf("ambient credential/proxy survived: %q", joined)
	}
	for _, want := range []string{
		"SMOKE_GH_TOKEN=replay-dummy",
		"GH_TOKEN=replay-dummy",
		"HOME=/home/operator",
		"GH_CONFIG_DIR=/cfg",
	} {
		if !slices.Contains(env, want) {
			t.Fatalf("scenario env missing %q: %q", want, env)
		}
	}
}

// JSON numbers compare at their exact digits: decoding through
// float64 collapses adjacent integers above 2^53 into equality.
func TestSameBodyNumericFidelity(t *testing.T) {
	if sameBody([]byte(`{"n":9007199254740993}`), []byte(`{"n":9007199254740992}`)) {
		t.Fatal("adjacent integers above 2^53 compared equal")
	}
	if !sameBody([]byte(`{"n":9007199254740993}`), []byte(`{"n":9007199254740993}`)) {
		t.Fatal("identical large integers compared unequal")
	}
	if !sameBody([]byte(`{"a":1,"b":[2,3]}`), []byte(`{ "b" : [2,3], "a" : 1 }`)) {
		t.Fatal("key order/whitespace changed the comparison")
	}
	if sameBody([]byte(`{"n":1}`), []byte(`{"n":1} trailing`)) {
		t.Fatal("trailing garbage accepted")
	}
}

// The repository response is filtered to the fields the adapter
// reads — the repository's own identity fields are not publishable
// metadata.
func TestSanitizeRepositoryFields(t *testing.T) {
	raw := recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{
			{
				Request: recordedRequest{Method: "GET", Target: "/repos/example/smoke"},
				Response: recordedResponse{Status: 200, Body: []byte(
					`{"id":1422793811,"node_id":"R_kg","name":"smoke","full_name":"example/smoke",` +
						`"default_branch":"main","private":true,"permissions":{"push":true,"pull":true}}`)},
			},
			{
				Request: recordedRequest{
					Method: "POST", Target: "/repos/example/smoke/pulls",
					Body: []byte(`{"head":"work/w-1","base":"main","title":"t"}`),
				},
				Response: recordedResponse{
					Status: 201,
					Body:   []byte(`{"node_id":"PR_1","number":9,"head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},"base":{"ref":"main","sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}`),
				},
			},
		},
	}
	out, err := sanitize(raw, detectProducedSHAs(raw))
	if err != nil {
		t.Fatal(err)
	}
	body := string(out.Interactions[0].Response.Body)
	if !strings.Contains(body, `"default_branch":"main"`) ||
		!strings.Contains(body, `"permissions"`) {
		t.Fatalf("consumed fields dropped: %s", body)
	}
	for _, dropped := range []string{"1422793811", "R_kg", "full_name", "private"} {
		if strings.Contains(body, dropped) {
			t.Fatalf("repository identity field survived: %s", body)
		}
	}
}

// A single-object `/pulls/{n}` response gets the same ownership gate
// as the list: a pull this run did not create fails the sanitize.
func TestSanitizeForeignSinglePull(t *testing.T) {
	raw := recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{
			{
				Request: recordedRequest{
					Method: "POST", Target: "/repos/example/smoke/pulls",
					Body: []byte(`{"head":"work/w-1","base":"main","title":"t"}`),
				},
				Response: recordedResponse{
					Status: 201,
					Body:   []byte(`{"node_id":"PR_self","number":9,"head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}`),
				},
			},
			{
				Request: recordedRequest{Method: "GET", Target: "/repos/example/smoke/pulls/77"},
				Response: recordedResponse{Status: 200, Body: []byte(
					`{"node_id":"PR_other","number":77,"title":"other lane","head":{"sha":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}}`)},
			},
		},
	}
	if _, err := sanitize(raw, detectProducedSHAs(raw)); err == nil ||
		!strings.Contains(err.Error(), "did not create") {
		t.Fatalf("got %v, want foreign-pull refusal", err)
	}
	// The owned pull passes the same gate.
	raw.Interactions[1].Request.Target = "/repos/example/smoke/pulls/9"
	raw.Interactions[1].Response.Body = []byte(
		`{"node_id":"PR_self","number":9,"title":"ours","head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}}`)
	out, err := sanitize(raw, detectProducedSHAs(raw))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out.Interactions[1].Response.Body), `"title":"ours"`) {
		t.Fatalf("owned pull was dropped: %s", out.Interactions[1].Response.Body)
	}
}

// The captured base head is rebound as `{base_head}` like the
// produced head: the fixture can never pin a base commit the replay
// did not stand up.
func TestSanitizeBaseHeadToken(t *testing.T) {
	base := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	raw := recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{
			{
				Request: recordedRequest{
					Method: "POST", Target: "/repos/example/smoke/pulls",
					Body: []byte(`{"head":"work/w-1","base":"main","title":"t"}`),
				},
				Response: recordedResponse{
					Status: 201,
					Body: []byte(`{"node_id":"PR_1","number":9,` +
						`"head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},` +
						`"base":{"ref":"main","sha":"` + base + `"}}`),
				},
			},
			{
				Request: recordedRequest{Method: "GET", Target: "/repos/example/smoke/git/ref/heads/main"},
				Response: recordedResponse{Status: 200, Body: []byte(
					`{"ref":"refs/heads/main","object":{"sha":"` + base + `","type":"commit"}}`)},
			},
		},
	}
	if got := detectBaseSHAs(raw); len(got) != 1 || got[0] != base {
		t.Fatalf("base sha detection: %v", got)
	}
	out, err := sanitize(raw, detectProducedSHAs(raw))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out.Interactions[0].Response.Body), `{base_head}`) ||
		!strings.Contains(string(out.Interactions[1].Response.Body), `{base_head}`) {
		t.Fatalf("base head not rebound: %s / %s",
			out.Interactions[0].Response.Body, out.Interactions[1].Response.Body)
	}
	if strings.Contains(string(out.Interactions[1].Response.Body), base) {
		t.Fatalf("captured base literal survived: %s", out.Interactions[1].Response.Body)
	}
}

// Overwriting an existing wider-mode file must still leave the raw
// recording at 0600 — WriteFile's mode is create-only.
func TestWriteRecordingForcesMode(t *testing.T) {
	path := filepath.Join(t.TempDir(), "recording.raw.json")
	if err := os.WriteFile(path, []byte("{}"), 0644); err != nil {
		t.Fatal(err)
	}
	rec := recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{{
			Request:  recordedRequest{Method: "GET", Target: "/user"},
			Response: recordedResponse{Status: 200, Body: []byte(`{"login":"s"}`)},
		}},
	}
	if err := writeRecording(path, rec); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0600 {
		t.Fatalf("mode = %o, want 0600", info.Mode().Perm())
	}
}

// --produced-sha is a 40-hex commit id: length alone is not the
// contract — non-hex must refuse at flag validation.
func TestProducedShaValidation(t *testing.T) {
	for _, tc := range []struct {
		sha  string
		want bool
	}{
		{strings.Repeat("a", 40), true},
		{strings.Repeat("0123456789abcdef", 2) + "01234567", true},
		{strings.Repeat("z", 40), false},
		{strings.Repeat("A", 40), false},
		{strings.Repeat("a", 39), false},
		{strings.Repeat("a", 41), false},
		{"", false},
	} {
		if got := isHex40(tc.sha); got != tc.want {
			t.Fatalf("isHex40(%q) = %v, want %v", tc.sha, got, tc.want)
		}
	}
	// And the flag path enforces it before any replay output exists.
	dir := t.TempDir()
	raw := filepath.Join(dir, "raw.json")
	if err := writeRecording(raw, recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{{
			Request:  recordedRequest{Method: "GET", Target: "/user"},
			Response: recordedResponse{Status: 200, Body: []byte(`{"login":"s"}`)},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	err := sanitizeMain([]string{
		"--in", raw, "--out", filepath.Join(dir, "fixture.json"),
		"--produced-sha", strings.Repeat("z", 40)})
	if err == nil || !strings.Contains(err.Error(), "40-hex") {
		t.Fatalf("sanitize --produced-sha non-hex: got %v, want 40-hex refusal", err)
	}
}

// Both minted publish-ref generations are adopted: the legacy
// `work/w-<digits>` and the namespaced `work/<install-id>/w-<digits>`
// where the install-id slot may carry the same `.`/`_`/`-` charset the
// scenario's store_id gate admits after an alphanumeric lead.
func TestPublishRefShapeAcceptedShapes(t *testing.T) {
	for _, head := range []string{
		"work/w-1",
		"work/w-145",
		"work/w-9223372036854775807",
		"work/store-abc123/w-1",
		"work/store.abc_1/w-42",
		"work/A0/w-7",
	} {
		if !publishRefShape(head) {
			t.Fatalf("publishRefShape(%q) = false, want true", head)
		}
	}
}

// The namespaced publish ref `work/<install-id>/<work-id>` (#470) is a
// volatile branch name all the same — sanitize must tokenize both
// generations of the publish-ref shape, and a pull create whose head
// is not a publish branch still fails the fixture.
func TestSanitizeNamespacedWorkBranch(t *testing.T) {
	raw := recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{
			{
				Request: recordedRequest{
					Method: "POST", Target: "/repos/example/smoke/pulls",
					Body: []byte(`{"head":"work/store-abc123/w-1","base":"main","title":"t","body":"## Intent\n\nwork: w-1"}`),
				},
				Response: recordedResponse{
					Status: 201,
					Body:   []byte(`{"node_id":"PR_1","number":9,"state":"open","head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","ref":"work/store-abc123/w-1"},"base":{"ref":"main"}}`),
				},
			},
			{
				Request:  recordedRequest{Method: "GET", Target: "/repos/example/smoke/git/ref/heads/work/store-abc123/w-1"},
				Response: recordedResponse{Status: 200, Body: []byte(`{"ref":"refs/heads/work/store-abc123/w-1","object":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","type":"commit"}}`)},
			},
			{
				Request:  recordedRequest{Method: "GET", Target: "/repos/example/smoke/pulls?head=owner%3Awork%2Fstore-abc123%2Fw-1"},
				Response: recordedResponse{Status: 200, Body: []byte(`[]`)},
			},
		},
	}
	out, err := sanitize(raw, detectProducedSHAs(raw))
	if err != nil {
		t.Fatal(err)
	}
	create := out.Interactions[0]
	if !strings.Contains(string(create.Request.Body), `{work_branch}`) ||
		!strings.Contains(string(create.Response.Body), `"ref":"{work_branch}"`) {
		t.Fatalf("namespaced head not tokenized: %s / %s",
			create.Request.Body, create.Response.Body)
	}
	if !strings.Contains(string(create.Request.Body), `work: {work_id}`) {
		t.Fatalf("namespaced work id not rebound: %s", create.Request.Body)
	}
	if got := out.Interactions[1].Request.Target; !strings.Contains(got, "heads/{work_branch}") {
		t.Fatalf("ref target not rebound: %s", got)
	}
	if got := out.Interactions[2].Request.Target; !strings.Contains(got, "{work_branch_url}") {
		t.Fatalf("escaped head not rebound: %s", got)
	}
	for _, e := range out.Interactions {
		if strings.Contains(
			e.Request.Target+string(e.Request.Body)+string(e.Response.Body),
			"store-abc123") {
			t.Fatalf("captured install id survived: %+v", e)
		}
	}
}

// A pull create whose head is not a publish branch cannot be rebound
// at replay — the fixture fails instead of producing an unusable
// recording.
func TestSanitizeNonPublishHeadRefused(t *testing.T) {
	raw := recording{
		Version:    1,
		Repository: "example/smoke",
		Interactions: []interaction{{
			Request: recordedRequest{
				Method: "POST", Target: "/repos/example/smoke/pulls",
				Body: []byte(`{"head":"feat-not-a-work","base":"main","title":"t"}`),
			},
			Response: recordedResponse{
				Status: 201,
				Body:   []byte(`{"node_id":"PR_1","number":9,"head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","ref":"feat-not-a-work"},"base":{"ref":"main"}}`),
			},
		}},
	}
	if _, err := sanitize(raw, detectProducedSHAs(raw)); err == nil ||
		!strings.Contains(err.Error(), "no pull-request create head branch") {
		t.Fatalf("got %v, want missing-owned-branch error", err)
	}
}

// A `work/*` head that is not a publish-ref shape is not the run's
// own branch: the work-id component always carries the `w-` prefix,
// so a foreign `work/` ref must fail the fixture the same way a
// non-`work/` head does.
func TestSanitizeNonPublishWorkPrefixedHeadRefused(t *testing.T) {
	for _, head := range []string{
		"work/not-a-work",
		"work/store-abc123/x-1",
		"work//w-1",
		"work/a/b/w-1",
		"work/",
		// git-ref-invalid install-id slots: a `..` sequence, a
		// leading dot, a trailing dot, a `.lock` suffix.
		"work/../w-1",
		"work/.hidden/w-1",
		"work/foo.lock/w-1",
		"work/a..b/w-1",
		"work/store./w-1",
		"work/a./w-1",
		// a foreign `w-*` work id — the store mints `w-<digits>` only.
		"work/w-any",
		"work/store-abc123/w-1x",
		// non-minted work-id spellings: the store's alloc_id("w")
		// counter starts at 1 and formats an i64, so `w-0`, leading
		// zeros, and digits beyond the counter range are never minted.
		"work/w-0",
		"work/w-00",
		"work/w-01",
		"work/store-abc123/w-01",
		"work/w-0000000000000000000001",
		"work/store-abc123/w-99999999999999999999",
		"work/w-",
	} {
		raw := recording{
			Version:    1,
			Repository: "example/smoke",
			Interactions: []interaction{{
				Request: recordedRequest{
					Method: "POST", Target: "/repos/example/smoke/pulls",
					Body: []byte(fmt.Sprintf(`{"head":%q,"base":"main","title":"t"}`, head)),
				},
				Response: recordedResponse{
					Status: 201,
					Body:   []byte(`{"node_id":"PR_1","number":9,"head":{"sha":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","ref":"main"},"base":{"ref":"main"}}`),
				},
			}},
		}
		if _, err := sanitize(raw, detectProducedSHAs(raw)); err == nil ||
			!strings.Contains(err.Error(), "no pull-request create head branch") {
			t.Fatalf("head %q: got %v, want missing-owned-branch error", head, err)
		}
	}
}
