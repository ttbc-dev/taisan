package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
)

const (
	apiHost      = "api.github.com"
	maxBody      = 4 << 20
	maxRecording = 16 << 20
)

// The recorded exchange between the real `gh` client and GitHub's REST
// surface. Bodies are raw JSON; `target` is the request URI (path plus
// query) exactly as the client sent it. Volatile values the scenario
// rebinds per run are written as `{name}` tokens — see binds in
// replay.go.
type recording struct {
	Version      int           `json:"version"`
	Repository   string        `json:"repository"`
	Interactions []interaction `json:"interactions"`
}

type interaction struct {
	Request  recordedRequest  `json:"request"`
	Response recordedResponse `json:"response"`
}

// Request headers are deliberately not part of the recorded contract:
// `Accept`/`X-GitHub-Api-Version` are uniform client-version
// decoration with no per-request semantics, and `Authorization` never
// reaches the fixture (forwarded upstream in capture, a forced dummy
// in replay). Matching is (method, target, body) — see README
// "Replay matching semantics".
type recordedRequest struct {
	Method string          `json:"method"`
	Target string          `json:"target"`
	Body   json.RawMessage `json:"body,omitempty"`
}

type recordedResponse struct {
	Status int             `json:"status"`
	Link   string          `json:"link,omitempty"`
	Body   json.RawMessage `json:"body,omitempty"`
}

func loadRecording(path string) (recording, error) {
	var result recording
	file, err := os.Open(path)
	if err != nil {
		return result, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxRecording+1))
	if err != nil {
		return result, err
	}
	if len(data) > maxRecording {
		return result, errors.New("HTTP recording exceeds size limit")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&result); err != nil {
		return result, errors.New("invalid HTTP recording")
	}
	if err := decoder.Decode(new(json.RawMessage)); err != io.EOF {
		return result, errors.New("data after HTTP recording")
	}
	if result.Version != 1 || len(result.Interactions) == 0 {
		return result, errors.New("expected a nonempty version 1 HTTP recording")
	}
	for i, entry := range result.Interactions {
		switch entry.Request.Method {
		case http.MethodGet, http.MethodPost, http.MethodPatch, http.MethodPut, http.MethodDelete:
		default:
			return result, fmt.Errorf("interaction %d has an unsupported method", i+1)
		}
		status := entry.Response.Status
		if !strings.HasPrefix(entry.Request.Target, "/") ||
			strings.HasPrefix(entry.Request.Target, "//") ||
			strings.ContainsAny(entry.Response.Link, "\r\n") ||
			status < 200 || status > 599 ||
			status >= 300 && status < 400 ||
			len(entry.Request.Body) > maxBody ||
			len(entry.Response.Body) > maxBody {
			return result, fmt.Errorf("invalid request or response at interaction %d", i+1)
		}
	}
	return result, nil
}

func writeRecording(path string, rec recording) error {
	data, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	if err := os.WriteFile(path, data, 0600); err != nil {
		return err
	}
	// WriteFile's mode applies only at creation — an existing file
	// keeps its mode, so force it: a raw capture carries private
	// repository data and must never stay world-readable.
	return os.Chmod(path, 0600)
}

// substitute replaces every `{name}` token in data with the bound
// value. Bodies stay valid JSON because tokens only ever appear inside
// recorded string values.
func substitute(data []byte, binds []bind) ([]byte, error) {
	for i := range binds {
		token := "{" + binds[i].name + "}"
		if !bytes.Contains(data, []byte(token)) {
			continue
		}
		value, err := binds[i].resolve()
		if err != nil {
			return nil, fmt.Errorf("could not resolve {%s}: %w", binds[i].name, err)
		}
		data = bytes.ReplaceAll(data, []byte(token), []byte(value))
	}
	return data, nil
}
