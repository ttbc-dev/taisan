// capture records a live run's GitHub HTTP traffic by forwarding gh's
// unix-socket exchange to the real API. Only requests inside the
// declared repository scope are forwarded; anything else is refused —
// a refusal never reaches the host and fails the capture.
package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// Request headers forwarded to the real API verbatim. `Authorization`
// reaches the host but is never recorded; response headers are relayed
// selectively so pagination links keep working.
var forwardHeaders = []string{
	"Accept", "Authorization", "Content-Type", "User-Agent", "X-Github-Api-Version",
}

var relayHeaders = []string{"Content-Type", "Link"}

type capture struct {
	mu       sync.Mutex
	upstream *http.Client
	repo     string
	api      string
	entries  []interaction
	refusals []string
}

// allowed reports whether a request target stays inside the recorded
// scenario's scope: the configured repository's REST surface and the
// actor lookup. This fixture uses REST only; GraphQL and every other
// API surface are refused before they can leave the socket.
func (c *capture) allowed(target string) bool {
	// Normalize before the prefix test: `..` segments in the raw
	// RequestURI would pass a textual prefix match while the
	// upstream server resolves them outside the recorded scope.
	clean := path.Clean(strings.SplitN(target, "?", 2)[0])
	if clean == "/user" {
		return true
	}
	repo := "/repos/" + c.repo
	return clean == repo || strings.HasPrefix(clean, repo+"/")
}

func (c *capture) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Host != apiHost {
		c.refuse(w, fmt.Sprintf("unexpected HTTP host %q", req.Host))
		return
	}
	if !c.allowed(req.URL.RequestURI()) {
		c.refuse(w, fmt.Sprintf("request target %q is outside the recorded scope", req.URL.RequestURI()))
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, maxBody))
	if err != nil {
		c.refuse(w, "could not read bounded request body")
		return
	}

	upstream, err := http.NewRequest(req.Method, c.api+req.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		c.refuse(w, fmt.Sprintf("could not build upstream request: %v", err))
		return
	}
	for _, name := range forwardHeaders {
		if value := req.Header.Get(name); value != "" {
			upstream.Header.Set(name, value)
		}
	}
	// Recorded bodies must be plaintext for sanitization: identity
	// encoding is requested explicitly.
	upstream.Header.Set("Accept-Encoding", "identity")

	response, err := c.upstream.Do(upstream)
	if err != nil {
		c.refuse(w, fmt.Sprintf("upstream request failed: %v", err))
		return
	}
	defer response.Body.Close()
	// Redirects are not recorded: loadRecording rejects 3xx by design,
	// so storing one would only produce a raw capture that sanitize
	// cannot accept. Refuse in place and fail the capture instead.
	if response.StatusCode >= 300 && response.StatusCode < 400 {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, maxBody))
		c.refuse(w, fmt.Sprintf("upstream returned redirect %d; capture refuses to record redirects", response.StatusCode))
		return
	}
	payload, err := io.ReadAll(io.LimitReader(response.Body, maxBody+1))
	if err != nil || len(payload) > maxBody {
		c.refuse(w, "could not read bounded upstream response")
		return
	}

	for _, name := range relayHeaders {
		if value := response.Header.Get(name); value != "" {
			w.Header().Set(name, value)
		}
	}
	w.WriteHeader(response.StatusCode)
	w.Write(payload)

	entry := interaction{
		Request:  recordedRequest{Method: req.Method, Target: req.URL.RequestURI()},
		Response: recordedResponse{Status: response.StatusCode, Link: response.Header.Get("Link")},
	}
	if len(body) > 0 {
		entry.Request.Body = body
	}
	if len(payload) > 0 {
		entry.Response.Body = payload
	}
	c.mu.Lock()
	c.entries = append(c.entries, entry)
	c.mu.Unlock()
}

func (c *capture) refuse(w http.ResponseWriter, reason string) {
	c.mu.Lock()
	c.refusals = append(c.refusals, reason)
	c.mu.Unlock()
	http.Error(w, "HTTP capture refused the request: "+reason, http.StatusUnprocessableEntity)
}

func (c *capture) result() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.refusals) > 0 {
		return fmt.Errorf("HTTP capture refused %d request(s), first: %s", len(c.refusals), c.refusals[0])
	}
	if len(c.entries) == 0 {
		return errors.New("HTTP capture recorded no interactions")
	}
	return nil
}

// Capture leaves the ambient credential environment alone — the
// coordinator's own credential binding injects the token — but still
// pins `gh` onto the recording socket. Proxies pass through: the
// upstream API must be reachable.
func captureEnv(ambient []string, dir string) []string {
	env := slices.DeleteFunc(slices.Clone(ambient), func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return strings.ToUpper(key) == "GH_CONFIG_DIR"
	})
	return append(env,
		"GH_CONFIG_DIR="+dir,
		"GH_PROMPT_DISABLED=1",
		"GH_NO_UPDATE_NOTIFIER=1",
		"GH_NO_EXTENSION_UPDATE_NOTIFIER=1",
	)
}

func runCapture(outPath, repo string, args []string) error {
	dir, err := os.MkdirTemp("/tmp", "taisan-capture-")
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
	recorder := &capture{
		// Redirects are never followed upstream: the scope check binds
		// this client to api.github.com, and silently following a
		// Location would carry the forwarded Authorization to an
		// unvetted host. A 30x is then refused as a capture anomaly
		// rather than recorded into an unloadable fixture.
		upstream: &http.Client{
			Timeout: 60 * time.Second,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		repo: repo,
		api:  "https://api.github.com",
	}
	server := &http.Server{
		Handler:           recorder,
		ReadHeaderTimeout: 10 * time.Second,
	}
	go server.Serve(listener)
	defer server.Close()

	scenario := exec.Command(args[0], args[1:]...)
	scenario.Env = captureEnv(os.Environ(), dir)
	scenario.Stdin, scenario.Stdout, scenario.Stderr = os.Stdin, os.Stdout, os.Stderr
	scenarioResult := scenario.Run()
	if err := recorder.result(); err != nil {
		return errors.Join(err, scenarioResult)
	}
	if scenarioResult != nil {
		return scenarioResult
	}
	return writeRecording(outPath, recording{
		Version:      1,
		Repository:   repo,
		Interactions: recorder.entries,
	})
}

func captureMain(args []string) error {
	usage := "usage: capture RECORDING --repo OWNER/NAME -- COMMAND [ARG ...]"
	if len(args) < 1 {
		return errors.New(usage)
	}
	outPath := args[0]
	args = args[1:]
	var repo string
	for len(args) > 0 && args[0] != "--" {
		if args[0] == "--repo" && len(args) >= 2 {
			repo = args[1]
			args = args[2:]
			continue
		}
		return errors.New(usage)
	}
	if repo == "" || len(strings.Split(repo, "/")) != 2 {
		return errors.New("capture requires --repo OWNER/NAME")
	}
	if len(args) < 2 || args[0] != "--" {
		return errors.New(usage)
	}
	return runCapture(outPath, repo, args[1:])
}
