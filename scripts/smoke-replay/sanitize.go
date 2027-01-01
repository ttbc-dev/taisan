// sanitize turns a raw capture into a publishable fixture: every
// recorded response is filtered to the field allowlist the real
// adapter actually reads, the produced commit id becomes a
// `{produced_head}` token the replay binds to the candidate's own
// pushed ref, and the captured publish head branch becomes
// `{work_branch}`/`{work_branch_url}` tokens the replay binds to the
// work branch the current coordinator actually owns.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
)

// The per-endpoint allowlist. Each class names one admitted request
// shape — the methods, query parameters, and request-body fields the
// scenario may record for that path — plus the response fields
// `GhCliApi`'s parsers read (crates/workloop-github/src/gh_cli.rs).
// Anything else in a real response is dropped, and any request shape
// the table does not admit is an error, which is what makes the
// fixture publishable: no auth material, no ambient metadata, only the
// values the adapter consumed. An unclassified target is an error, not
// a pass-through — extending the set is a reviewed change.
type class struct {
	name    string
	match   func(path, repo string) bool
	methods []string // admitted HTTP methods
	query   []string // admitted query parameter names
	request []string // admitted request-body fields; nil admits no body
	fields  []string
}

func exact(target string) func(path, _ string) bool {
	return func(path, _ string) bool { return path == target }
}

var classes = []class{
	{
		name:    "actor",
		match:   exact("/user"),
		methods: []string{"GET"},
		fields:  []string{"login", "id", "node_id"},
	},
	{
		name:    "pulls",
		match:   func(path, repo string) bool { return path == "/repos/"+repo+"/pulls" },
		methods: []string{"GET", "POST"},
		query: []string{
			"head", "base", "state", "sort", "direction",
			"per_page", "page", "creator", "assignee",
		},
		request: []string{
			"head", "base", "title", "body", "draft",
			"maintainer_can_modify", "issue",
		},
		fields: []string{
			"node_id", "number", "state", "title", "body",
			"merged", "merged_at", "mergeable", "mergeable_state",
			"conflicting_paths", "head", "base",
		},
	},
	{
		name:    "pull-reviews",
		match:   func(path, repo string) bool { return matchSub(path, repo, "/pulls/", "/reviews") },
		methods: []string{"GET", "POST"},
		query:   []string{"per_page", "page"},
		request: []string{"commit_id", "event", "body", "comments"},
		fields: []string{
			"id", "node_id", "commit_id", "user", "body", "state", "submitted_at",
		},
	},
	{
		name:    "pull-comments",
		match:   func(path, repo string) bool { return matchSub(path, repo, "/pulls/", "/comments") },
		methods: []string{"GET", "POST"},
		query:   []string{"sort", "direction", "since", "per_page", "page"},
		request: []string{
			"body", "commit_id", "in_reply_to", "path", "position",
			"side", "line", "start_line", "start_side", "subject_type",
		},
		fields: []string{
			"id", "pull_request_review_id", "commit_id", "original_commit_id",
			"body", "user",
		},
	},
	{
		name:    "pull",
		match:   func(path, repo string) bool { return matchSub(path, repo, "/pulls/", "") },
		methods: []string{"GET", "PATCH"},
		request: []string{"title", "body", "state", "base", "maintainer_can_modify"},
		fields: []string{
			"node_id", "number", "state", "title", "body",
			"merged", "merged_at", "mergeable", "mergeable_state",
			"conflicting_paths", "head", "base",
		},
	},
	{
		name:    "issue-comments",
		match:   func(path, repo string) bool { return matchSub(path, repo, "/issues/", "/comments") },
		methods: []string{"GET", "POST"},
		query:   []string{"since", "per_page", "page"},
		request: []string{"body"},
		fields:  []string{"id", "body", "user"},
	},
	{
		name:    "issue",
		match:   func(path, repo string) bool { return matchSub(path, repo, "/issues/", "") },
		methods: []string{"GET", "PATCH"},
		request: []string{
			"title", "body", "state", "state_reason",
			"labels", "assignees", "milestone",
		},
		fields: []string{
			"number", "state", "title", "body", "updated_at",
		},
	},
	{
		name:    "check-runs",
		match:   func(path, repo string) bool { return matchSub(path, repo, "/commits/", "/check-runs") },
		methods: []string{"GET"},
		query:   []string{"check_name", "status", "filter", "per_page", "page"},
		fields: []string{
			"total_count", "check_runs",
		},
	},
	{
		name:    "compare",
		match:   func(path, repo string) bool { return matchSub(path, repo, "/compare/", "") },
		methods: []string{"GET"},
		fields: []string{
			"status", "ahead_by", "behind_by", "total_commits",
		},
	},
	{
		name: "git-ref",
		match: func(path, repo string) bool {
			base := "/repos/" + repo
			return strings.HasPrefix(path, base+"/git/ref/") ||
				strings.HasPrefix(path, base+"/git/refs/")
		},
		methods: []string{"GET", "POST", "PATCH"},
		request: []string{"ref", "sha", "force"},
		fields: []string{
			"ref", "object", "url",
		},
	},
	{
		name:    "repository",
		match:   func(path, repo string) bool { return path == "/repos/"+repo },
		methods: []string{"GET"},
		// Only what `GhCliApi` reads — `default_branch` and the
		// permissions object. The repository's identity fields
		// (id/node_id/name/private) are publishable-in-name-only and
		// are dropped entirely.
		fields: []string{"default_branch", "permissions"},
	},
}

// Nested allowlists for object-valued fields.
var nested = map[string][]string{
	"head":        {"sha", "ref"},
	"base":        {"ref", "sha"},
	"object":      {"sha", "type"},
	"user":        {"login"},
	"app":         {"slug"},
	"permissions": {"push", "pull"},
	"repository":  {"owner", "name"},
	"owner":       {"login"},
	"errors":      {"message", "type"},
	"check_runs": {
		"id", "name", "status", "conclusion", "head_sha", "app",
	},
}

func matchSub(path, repo, mid, suffix string) bool {
	prefix := "/repos/" + repo + mid
	if !strings.HasPrefix(path, prefix) {
		return false
	}
	rest := strings.TrimPrefix(path, prefix)
	if suffix == "" {
		return !strings.Contains(rest, "/")
	}
	return strings.HasSuffix(rest, suffix) && !strings.Contains(strings.TrimSuffix(rest, suffix), "/")
}

func filter(value any, fields []string) (any, error) {
	if fields == nil {
		return value, nil
	}
	switch v := value.(type) {
	case map[string]any:
		out := make(map[string]any, len(fields))
		for _, field := range fields {
			item, ok := v[field]
			if !ok {
				continue
			}
			inner, err := filter(item, nested[field])
			if err != nil {
				return nil, err
			}
			out[field] = inner
		}
		return out, nil
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			filtered, err := filter(item, fields)
			if err != nil {
				return nil, err
			}
			out[i] = filtered
		}
		return out, nil
	default:
		return value, nil
	}
}

func classify(path, repo string) *class {
	for i := range classes {
		if classes[i].match(path, repo) {
			return &classes[i]
		}
	}
	return nil
}

// publishRefShape reports whether head is a publish-ref shape the
// coordinator mints — the namespaced `work/<install-id>/<work-id>`
// (#470) or the legacy `work/<work-id>` recordings predate it. Both
// components carry the coordinator's own mint shape (a git-ref-valid
// install-id component and the store's `w-<digits>` work id), so a
// `work/*` branch that is not a publish ref (a maintenance ref,
// another tool's name) is not adopted as the run's own branch.
func publishRefShape(head string) bool {
	rest, ok := strings.CutPrefix(head, "work/")
	if !ok {
		return false
	}
	parts := strings.Split(rest, "/")
	switch len(parts) {
	case 1:
		return workIDShape(parts[0])
	case 2:
		return refComponent(parts[0]) && workIDShape(parts[1])
	}
	return false
}

// workIDShape reports whether s is a Work id — the store's
// alloc_id("w") mint, `w-` followed by a decimal counter. The
// counter starts at 1 and formats an i64, so a minted id is
// canonical positive decimal: `w-0`, leading-zero spellings like
// `w-01`, and digit strings beyond the i64 counter range are never
// minted and are foreign. A foreign `w-*` name is not a publish ref.
func workIDShape(s string) bool {
	rest, ok := strings.CutPrefix(s, "w-")
	if !ok || rest == "" {
		return false
	}
	if rest[0] == '0' {
		return false
	}
	for i := 0; i < len(rest); i++ {
		if rest[i] < '0' || rest[i] > '9' {
			return false
		}
	}
	if _, err := strconv.ParseInt(rest, 10, 64); err != nil {
		return false
	}
	return true
}

// refComponent reports whether s is a git-ref-valid component — the
// install-id slot in a namespaced publish ref. It mirrors the gate
// scenario.sh applies to the store's install id
// (^[A-Za-z0-9][A-Za-z0-9._-]*$) plus the git ref-component rules that
// gate does not spell out: no `..` sequence, no trailing `.`, and no
// `.lock` suffix.
func refComponent(s string) bool {
	if s == "" || strings.Contains(s, "..") ||
		strings.HasSuffix(s, ".") || strings.HasSuffix(s, ".lock") {
		return false
	}
	if !asciiAlnum(s[0]) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case asciiAlnum(c), c == '.', c == '_', c == '-':
		default:
			return false
		}
	}
	return true
}

func asciiAlnum(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// ownedBranch reads the head branch named by the pull-request create
// request. The fixture rebinds that volatile name at replay time so a
// fresh coordinator can run as its own publish ref without decoy
// works. Only coordinator-minted publish-ref shapes are recognized —
// a `work/*` head that is not a publish ref leaves the recording
// without an owned branch and the fixture refuses.
func ownedBranch(rec recording) string {
	for _, e := range rec.Interactions {
		path := strings.SplitN(e.Request.Target, "?", 2)[0]
		if e.Request.Method != "POST" || !strings.HasSuffix(path, "/pulls") {
			continue
		}
		var b struct {
			Head string `json:"head"`
		}
		if json.Unmarshal(e.Request.Body, &b) == nil && publishRefShape(b.Head) {
			return b.Head
		}
	}
	return ""
}

// ownedPulls collects the change-request identities this run owns:
// the node_id and number of every pull its create response returned.
// The smoke repository reuses `work/*` head branch names across lanes
// — legacy `work/w-N` names collide outright, and a namespaced ref
// still proves nothing about which run created it — so a branch name
// alone does not prove ownership: a closed PR from another run can
// carry the same ref. List responses are trimmed to the identities
// this run actually created: the fixture never publishes another
// lane's pull metadata.
func ownedPulls(rec recording) (nodes map[string]bool, numbers map[float64]bool) {
	nodes, numbers = map[string]bool{}, map[float64]bool{}
	for _, e := range rec.Interactions {
		path := strings.SplitN(e.Request.Target, "?", 2)[0]
		if e.Request.Method != "POST" || !strings.HasSuffix(path, "/pulls") {
			continue
		}
		var b struct {
			NodeID string  `json:"node_id"`
			Number float64 `json:"number"`
		}
		if json.Unmarshal(e.Response.Body, &b) != nil {
			continue
		}
		if b.NodeID != "" {
			nodes[b.NodeID] = true
		}
		if b.Number != 0 {
			numbers[b.Number] = true
		}
	}
	return nodes, numbers
}

// keepOwnedPulls drops list elements that are not a pull this run
// itself created, keyed on node_id/number — identity fields a reused
// branch name cannot forge. Field filtering already ran, so both
// survive in each element.
func keepOwnedPulls(arr []any, nodes map[string]bool, numbers map[float64]bool) []any {
	keep := make([]any, 0, len(arr))
	for _, el := range arr {
		m, ok := el.(map[string]any)
		if !ok {
			continue
		}
		node, _ := m["node_id"].(string)
		num, _ := m["number"].(float64)
		if nodes[node] || numbers[num] {
			keep = append(keep, el)
		}
	}
	return keep
}

func sanitize(rec recording, producedSHAs []string) (recording, error) {
	nodes, numbers := ownedPulls(rec)
	branch := ownedBranch(rec)
	out := recording{Version: 1, Repository: rec.Repository}
	for i, entry := range rec.Interactions {
		path, rawQuery, _ := strings.Cut(entry.Request.Target, "?")
		// The class gate binds the request, not just the response: an
		// unclassified target — or an admitted path carrying an
		// unadmitted method, parameter, or request field — is an
		// error even when the response carries nothing to filter.
		class := classify(path, rec.Repository)
		if class == nil {
			return out, fmt.Errorf("interaction %d: no allowlist class for %s", i+1, path)
		}
		if !slices.Contains(class.methods, entry.Request.Method) {
			return out, fmt.Errorf("interaction %d: %s %s is not an admitted method",
				i+1, entry.Request.Method, path)
		}
		if rawQuery != "" {
			params, err := url.ParseQuery(rawQuery)
			if err != nil {
				return out, fmt.Errorf("interaction %d: malformed request target query", i+1)
			}
			for key := range params {
				if !slices.Contains(class.query, key) {
					return out, fmt.Errorf("interaction %d: query parameter %q is not admitted on %s",
						i+1, key, path)
				}
			}
		}
		if len(entry.Request.Body) > 0 {
			var request any
			if err := json.Unmarshal(entry.Request.Body, &request); err != nil {
				return out, fmt.Errorf("interaction %d: request body is not JSON", i+1)
			}
			object, ok := request.(map[string]any)
			if !ok {
				return out, fmt.Errorf("interaction %d: request body is not a JSON object", i+1)
			}
			for field := range object {
				if !slices.Contains(class.request, field) {
					return out, fmt.Errorf("interaction %d: request field %q is not admitted on %s %s",
						i+1, field, entry.Request.Method, path)
				}
			}
		}
		var body any
		if len(entry.Response.Body) > 0 {
			if err := json.Unmarshal(entry.Response.Body, &body); err != nil {
				return out, fmt.Errorf("interaction %d: response is not JSON", i+1)
			}
		}
		var filtered any = body
		if body != nil && entry.Response.Status >= 200 && entry.Response.Status < 300 {
			var err error
			filtered, err = filter(body, class.fields)
			if err != nil {
				return out, fmt.Errorf("interaction %d: %w", i+1, err)
			}
			// `/pulls` list responses can carry other lanes'
			// pulls — including closed ones on the same reused
			// work/* head name; keep only what this run created.
			// A create's single-object response is never an array.
			if arr, ok := filtered.([]any); ok && class.name == "pulls" {
				filtered = keepOwnedPulls(arr, nodes, numbers)
			}
			// A single-pull response gets the same ownership gate as
			// the list: a `/pulls/{n}` object naming a pull this run
			// did not create is another lane's metadata — refuse the
			// fixture rather than publish it.
			if obj, ok := filtered.(map[string]any); ok && class.name == "pull" {
				node, _ := obj["node_id"].(string)
				num, _ := obj["number"].(float64)
				if !nodes[node] && !numbers[num] {
					return out, fmt.Errorf(
						"interaction %d: %s names a pull this run did not create",
						i+1, path)
				}
			}
		} else if body != nil {
			// Refusals and errors keep only the diagnostic message.
			filtered, _ = filter(body, []string{"message", "errors"})
		}
		var sanitized json.RawMessage
		if filtered != nil {
			data, err := json.Marshal(filtered)
			if err != nil {
				return out, err
			}
			sanitized = data
		}
		entry.Response.Body = sanitized
		out.Interactions = append(out.Interactions, entry)
	}
	// Every recording this tool publishes carries exactly one pull
	// create — checked after classification so an unclassified target
	// reports its own error rather than a missing branch.
	if branch == "" {
		return recording{}, errors.New("recording has no pull-request create head branch")
	}
	// Rebind volatile run identity: every literal produced SHA becomes
	// `{produced_head}`, the captured base head becomes `{base_head}`
	// — the replay resolves it against the seeded stand-in's base ref
	// rather than asserting a captured commit the replay never stood
	// up — and the captured work branch becomes `{work_branch}` — or
	// `{work_branch_url}` where the client had already URL-escaped it
	// in a request target. The replay resolves both against the branch
	// the current coordinator actually owns.
	replacements := [][2]string{}
	for _, sha := range producedSHAs {
		replacements = append(replacements, [2]string{sha, "{produced_head}"})
	}
	for _, sha := range detectBaseSHAs(rec) {
		replacements = append(replacements, [2]string{sha, "{base_head}"})
	}
	replacements = append(replacements,
		[2]string{url.QueryEscape(branch), "{work_branch_url}"},
		[2]string{branch, "{work_branch}"},
	)
	// The rendered change-request body ends with `work: w-N`; rebind that
	// work id too so a future capture on another work number still replays
	// under the coordinator's assigned id.
	if rest, ok := strings.CutPrefix(branch, "work/"); ok && rest != "" {
		// A namespaced publish ref (`work/<install-id>/<work-id>`) ends
		// in the work id, exactly as the legacy `work/<work-id>` form
		// does; the rendered body names only that trailing id.
		workID := rest
		if slash := strings.LastIndex(rest, "/"); slash >= 0 {
			workID = rest[slash+1:]
		}
		if workID != "" {
			// Anchor on the JSON-escaped blank line and closing quote so
			// free-form intent/title text mentioning `work: w-N` is untouched
			// and a longer work id is never partially rewritten.
			replacements = append(replacements,
				[2]string{"\\n\\nwork: " + workID + "\"", "\\n\\nwork: {work_id}\""},
			)
		}
	}
	for i := range out.Interactions {
		for _, pair := range replacements {
			literal, token := []byte(pair[0]), []byte(pair[1])
			out.Interactions[i].Request.Target = string(
				bytes.ReplaceAll([]byte(out.Interactions[i].Request.Target), literal, token))
			out.Interactions[i].Request.Body = json.RawMessage(
				bytes.ReplaceAll(out.Interactions[i].Request.Body, literal, token))
			out.Interactions[i].Response.Body = json.RawMessage(
				bytes.ReplaceAll(out.Interactions[i].Response.Body, literal, token))
			out.Interactions[i].Response.Link = strings.ReplaceAll(
				out.Interactions[i].Response.Link, pair[0], pair[1])
		}
	}
	return out, nil
}

// detectBaseSHAs finds the base head the run's pull requests were
// opened against: the `base.sha` of every PR-create response — the
// remote's recorded base-branch head, rebound as `{base_head}` so the
// replay's seeded stand-in answers for it.
func detectBaseSHAs(rec recording) []string {
	var shas []string
	for _, entry := range rec.Interactions {
		if entry.Request.Method != "POST" ||
			!strings.HasSuffix(entry.Request.Target, "/pulls") ||
			entry.Response.Status != 201 {
			continue
		}
		var body struct {
			Base struct {
				SHA string `json:"sha"`
			} `json:"base"`
		}
		if json.Unmarshal(entry.Response.Body, &body) == nil && len(body.Base.SHA) == 40 {
			shas = append(shas, body.Base.SHA)
		}
	}
	return shas
}

// detectProducedSHAs finds the produced commit ids a run published:
// the `head.sha` of every PR-create response in the recording.
func detectProducedSHAs(rec recording) []string {
	var shas []string
	for _, entry := range rec.Interactions {
		if entry.Request.Method != "POST" ||
			!strings.HasSuffix(entry.Request.Target, "/pulls") ||
			entry.Response.Status != 201 {
			continue
		}
		var body struct {
			Head struct {
				SHA string `json:"sha"`
			} `json:"head"`
		}
		if json.Unmarshal(entry.Response.Body, &body) == nil && len(body.Head.SHA) == 40 {
			shas = append(shas, body.Head.SHA)
		}
	}
	return shas
}

// isHex40 enforces the --produced-sha contract at flag validation —
// a 40-char non-hex string must refuse here, not surface later as an
// opaque replay mismatch.
func isHex40(s string) bool {
	if len(s) != 40 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !('0' <= c && c <= '9' || 'a' <= c && c <= 'f') {
			return false
		}
	}
	return true
}

func sanitizeMain(args []string) error {
	usage := "usage: sanitize --in RAW --out FIXTURE [--produced-sha HEX40]"
	var inPath, outPath, sha string
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--in":
			i++
			if i < len(args) {
				inPath = args[i]
			}
		case "--out":
			i++
			if i < len(args) {
				outPath = args[i]
			}
		case "--produced-sha":
			i++
			if i < len(args) {
				sha = args[i]
			}
		default:
			return errors.New(usage)
		}
	}
	if inPath == "" || outPath == "" {
		return errors.New(usage)
	}
	raw, err := loadRecording(inPath)
	if err != nil {
		return err
	}
	if raw.Repository == "" {
		return errors.New("raw recording has no repository identity")
	}
	shas := detectProducedSHAs(raw)
	if sha != "" {
		if !isHex40(sha) {
			return errors.New("--produced-sha must be a 40-hex commit id")
		}
		shas = append(shas, sha)
	}
	if len(shas) == 0 {
		return errors.New("recording has no PR-create response: produced commit id cannot be bound")
	}
	fixture, err := sanitize(raw, shas)
	if err != nil {
		return err
	}
	return writeRecording(outPath, fixture)
}
