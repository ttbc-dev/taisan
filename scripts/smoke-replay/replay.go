// replay runs a smoke scenario with gh's HTTP requests routed to a recording.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"
)

// A `{name}` token binding. `literal` values resolve at load; `gitref`
// resolves lazily — the produced commit exists only after the scenario
// pushes it to the local repository stand-in.
type bind struct {
	name     string
	git      string
	ref      string
	literal  string
	resolved *string
}

func (b *bind) resolve() (string, error) {
	if b.resolved != nil {
		return *b.resolved, nil
	}
	if b.git == "" {
		b.resolved = &b.literal
		return b.literal, nil
	}
	out, err := exec.Command("git", "-C", b.git, "rev-parse", "--verify", b.ref+"^{commit}").Output()
	if err != nil {
		return "", fmt.Errorf("%s: ref not yet available", b.ref)
	}
	value := strings.TrimSpace(string(out))
	if len(value) != 40 {
		return "", fmt.Errorf("%s resolved to %q, not a commit id", b.ref, value)
	}
	b.resolved = &value
	return value, nil
}

func parseBind(spec string) (bind, error) {
	name, spec, found := strings.Cut(spec, "=")
	if !found || name == "" || strings.ContainsAny(name, "{}") {
		return bind{}, fmt.Errorf("invalid --bind %q", spec)
	}
	result := bind{name: name}
	if rest, ok := strings.CutPrefix(spec, "gitref:"); ok {
		repo, ref, found := strings.Cut(rest, ":")
		if !found || repo == "" || ref == "" {
			return bind{}, fmt.Errorf("invalid gitref binding %q", spec)
		}
		result.git, result.ref = repo, ref
		return result, nil
	}
	if rest, ok := strings.CutPrefix(spec, "literal:"); ok {
		result.literal = rest
		return result, nil
	}
	return bind{}, fmt.Errorf("invalid --bind %q: expected gitref:REPO:REF or literal:VALUE", spec)
}

// Requests are answered by (method, target) rather than by recording
// position. The coordinator's call *order* is not reproducible run to
// run — how many passes elapse before the endpoint reaches each state
// transition depends on wall-clock timing — while the set of calls and
// their logical dependency order is reproducible: the coordinator
// cannot ask about a pull request it has not created, or a commit it
// has not pushed. Within one (method, target) the recorded responses
// are candidates in reverse order, so an evolving endpoint (a ref
// check that reads 404 until the push lands) serves its latest
// state — and a response whose `{token}` substitution cannot resolve
// yet falls back to an earlier recorded answer for the same target,
// which is exactly the "not yet" answer the live host gave.
type replay struct {
	mu         sync.Mutex
	entries    []interaction
	binds      []bind
	served     int
	servedReqs []servedRequest
	failure    error
}

// servedRequest is the run-time evidence that a recorded response was
// actually consumed by this replay, not merely present in the fixture.
type servedRequest struct {
	Index       int    `json:"index"`
	Interaction int    `json:"interaction"`
	Method      string `json:"method"`
	URI         string `json:"uri"`
	Status      int    `json:"status"`
}

func (r *replay) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if r.failure != nil {
		http.Error(w, "HTTP replay already refused a request", http.StatusUnprocessableEntity)
		return
	}

	entry, matched, err := r.match(w, req)
	if err != nil {
		r.failure = err
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if entry.Link != "" {
		w.Header().Set("Link", entry.Link)
	}
	w.WriteHeader(entry.Status)
	if _, err := w.Write(entry.Body); err != nil {
		r.failure = fmt.Errorf("interaction %d: could not write recorded response", r.served+1)
		return
	}
	r.served++
	r.servedReqs = append(r.servedReqs, servedRequest{
		Index:       r.served,
		Interaction: matched + 1,
		Method:      req.Method,
		URI:         req.URL.RequestURI(),
		Status:      entry.Status,
	})
}

func (r *replay) match(w http.ResponseWriter, req *http.Request) (recordedResponse, int, error) {
	index := r.served + 1
	if req.Host != apiHost {
		return recordedResponse{}, -1, fmt.Errorf("interaction %d: unexpected HTTP host", index)
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, maxBody))
	if err != nil {
		return recordedResponse{}, -1, fmt.Errorf("interaction %d: could not read bounded request body", index)
	}
	uri := req.URL.RequestURI()

	// Latest recorded state wins: candidates are tried newest-first so
	// an endpoint that evolved during capture serves its final answer.
	for i := len(r.entries) - 1; i >= 0; i-- {
		entry := r.entries[i]
		if req.Method != entry.Request.Method {
			continue
		}
		target, err := substitute([]byte(entry.Request.Target), r.binds)
		if err != nil || uri != string(target) {
			continue
		}
		expected, err := substitute(entry.Request.Body, r.binds)
		if err != nil || !sameBody(body, expected) {
			continue
		}
		response := entry.Response
		if response.Body, err = substitute(response.Body, r.binds); err != nil {
			continue
		}
		// `{request_body}` echoes the request body's `body` member into
		// the recorded answer — a write whose reply mirrors the posted
		// payload (the comment body carries a run-computed marker the
		// fixture cannot pre-render). Like an unresolvable `{token}`,
		// a request without the member falls back to an earlier entry.
		if bytes.Contains(response.Body, []byte("{request_body}")) {
			echo, ok := requestBodyMember(body)
			if !ok {
				continue
			}
			response.Body = bytes.ReplaceAll(
				response.Body,
				[]byte("{request_body}"),
				[]byte(escapeJSONString(echo)),
			)
		}
		// sanitize rewrites volatile values inside the Link header too —
		// an unresolvable token there is the same "not yet" answer.
		link, err := substitute([]byte(response.Link), r.binds)
		if err != nil {
			continue
		}
		response.Link = string(link)
		return response, i, nil
	}
	return recordedResponse{}, -1, fmt.Errorf("interaction %d: %s %s matches no recorded request", index, req.Method, uri)
}

// sameBody compares request bodies semantically: object key order and
// whitespace are client serialization details, not part of the call.
// Numbers keep their exact digits — decoding through float64 would
// let adjacent integers above 2^53 compare equal. A non-JSON body (gh
// never sends one) compares byte-exact. The sentinel `{"*":true}`
// records a request whose body carries a run-computed value the
// fixture cannot pre-render — matching it by (method, target) alone.
// (The sentinel is a JSON object, never a bare string: scenario.sh's
// recording scan `json.loads` every string body.)
func sameBody(actual, expected []byte) bool {
	if len(actual) == 0 || len(expected) == 0 {
		return len(actual) == len(expected)
	}
	decode := func(data []byte) (any, bool) {
		var value any
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.UseNumber()
		if err := decoder.Decode(&value); err != nil {
			return nil, false
		}
		if decoder.Decode(new(any)) != io.EOF {
			return nil, false
		}
		return value, true
	}
	expectedJSON, okE := decode(expected)
	if okE {
		if object, isMap := expectedJSON.(map[string]any); isMap && len(object) == 1 {
			if sentinel, found := object["*"]; found && sentinel == true {
				return true
			}
		}
	}
	actualJSON, okA := decode(actual)
	if !okA || !okE {
		return bytes.Equal(actual, expected)
	}
	return reflect.DeepEqual(actualJSON, expectedJSON)
}

// requestBodyMember reads the `body` string member of a JSON request
// body — the payload field `{request_body}` echoes back.
func requestBodyMember(request []byte) (string, bool) {
	var object map[string]json.RawMessage
	if json.Unmarshal(request, &object) != nil {
		return "", false
	}
	var value string
	raw, ok := object["body"]
	if !ok || json.Unmarshal(raw, &value) != nil {
		return "", false
	}
	return value, true
}

// escapeJSONString renders s as the interior of a JSON string —
// `{request_body}` tokens sit inside recorded string values, so the
// substitution keeps the fixture valid JSON.
func escapeJSONString(s string) string {
	data, err := json.Marshal(s)
	if err != nil || len(data) < 2 {
		return s
	}
	return string(data[1 : len(data)-1])
}

func (r *replay) result() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.failure
}

func (r *replay) servedReport() []servedRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.servedReqs)
}

func writeServed(path string, entries []servedRequest) error {
	data, err := json.MarshalIndent(map[string]any{"served": entries}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(path, append(data, '\n'), 0600); err != nil {
		return err
	}
	// WriteFile's mode applies only at creation — force it so an
	// existing file with a wider mode is never left behind.
	return os.Chmod(path, 0600)
}

func scenarioEnv(ambient []string, dir string) []string {
	env := slices.DeleteFunc(slices.Clone(ambient), func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		key = strings.ToUpper(key)
		return strings.HasPrefix(key, "GH_") || slices.Contains([]string{
			"GITHUB_TOKEN", "GITHUB_ENTERPRISE_TOKEN", "SMOKE_GH_TOKEN",
			"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY",
		}, key)
	})
	return append(env,
		"GH_CONFIG_DIR="+dir,
		"GH_TOKEN=replay-dummy",
		// The coordinator's env:SMOKE_GH_TOKEN credential provider
		// resolves from this environment — bind it to the dummy so a
		// replay launched from a shell that still exports the capture
		// PAT cannot carry it into the run.
		"SMOKE_GH_TOKEN=replay-dummy",
		"GH_PROMPT_DISABLED=1",
		"GH_NO_UPDATE_NOTIFIER=1",
		"GH_NO_EXTENSION_UPDATE_NOTIFIER=1",
		// Dead proxies make any off-socket GitHub dial fail closed.
		// Loopback stays direct: the scenario's real git push targets
		// the local stand-in remote, and the unix socket needs no
		// proxy entry at all.
		"HTTP_PROXY=http://127.0.0.1:0",
		"HTTPS_PROXY=http://127.0.0.1:0",
		"NO_PROXY=127.0.0.1,localhost,::1",
		"no_proxy=127.0.0.1,localhost,::1",
	)
}

func run(path string, binds []bind, args []string, servedPath string) error {
	capture, err := loadRecording(path)
	if err != nil {
		return err
	}
	dir, err := os.MkdirTemp("/tmp", "taisan-replay-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)

	socket := filepath.Join(dir, "http.sock")
	config := fmt.Sprintf("http_unix_socket: %q\ntelemetry: disabled\n", socket)
	if err := os.WriteFile(filepath.Join(dir, "config.yml"), []byte(config), 0600); err != nil {
		return err
	}
	listener, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	player := &replay{entries: capture.Interactions, binds: binds}
	server := &http.Server{
		Handler:           player,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
	}
	go server.Serve(listener)
	defer server.Close()

	scenario := exec.Command(args[0], args[1:]...)
	scenario.Env = scenarioEnv(os.Environ(), dir)
	scenario.Stdin, scenario.Stdout, scenario.Stderr = os.Stdin, os.Stdout, os.Stderr
	scenarioResult := scenario.Run()
	var reportErr error
	if servedPath != "" {
		reportErr = writeServed(servedPath, player.servedReport())
	}
	return errors.Join(player.result(), scenarioResult, reportErr)
}

func replayMain(args []string) error {
	usage := "usage: replay RECORDING [--bind NAME=gitref:REPO:REF | --bind NAME=literal:VALUE]... [--served FILE] -- COMMAND [ARG ...]"
	if len(args) < 1 {
		return errors.New(usage)
	}
	recordingPath := args[0]
	args = args[1:]
	var binds []bind
	var servedPath string
	for len(args) > 0 && args[0] != "--" {
		if args[0] == "--served" && len(args) >= 2 {
			servedPath = args[1]
			args = args[2:]
			continue
		}
		if args[0] != "--bind" || len(args) < 2 {
			return errors.New(usage)
		}
		b, err := parseBind(args[1])
		if err != nil {
			return err
		}
		binds = append(binds, b)
		args = args[2:]
	}
	if len(args) < 2 || args[0] != "--" {
		return errors.New(usage)
	}
	return run(recordingPath, binds, args[1:], servedPath)
}
