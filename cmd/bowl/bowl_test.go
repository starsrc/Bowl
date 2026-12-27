package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/control/api"
)

type recordedReq struct {
	Method string
	Path   string
	Query  string
	Body   []byte
}

func runCLI(t *testing.T, args []string, stdin io.Reader, env map[string]string) (int, string, string) {
	t.Helper()
	return runCLIWithDeps(t, args, Deps{
		Stdin: stdin,
		Getenv: func(k string) string {
			if env == nil {
				return ""
			}
			return env[k]
		},
	})
}

func runCLIWithDeps(t *testing.T, args []string, deps Deps) (int, string, string) {
	t.Helper()
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	if deps.Stdin == nil {
		deps.Stdin = bytes.NewReader(nil)
	}
	deps.Stdout = &stdout
	deps.Stderr = &stderr
	if deps.Getenv == nil {
		deps.Getenv = func(string) string { return "" }
	}
	code := RunWithDeps(context.Background(), args, deps)
	return code, stdout.String(), stderr.String()
}

func writeJSONResp(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func TestUDSAndEnvAddressing(t *testing.T) {
	sockDir := t.TempDir()
	sockPath := filepath.Join(sockDir, "bowld.sock")

	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer ln.Close()

	srv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/health" {
				http.NotFound(w, r)
				return
			}
			writeJSONResp(w, http.StatusOK, api.HealthResponse{
				Status:         "ok",
				Driver:         "mock",
				Database:       "ok",
				EgressEnabled:  true,
				IngressEnabled: true,
				SandboxDomain:  "sandbox.local",
			})
		}),
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	defer srv.Close()

	code, stdout, stderr := runCLI(t, []string{"--socket", sockPath, "health"}, nil, nil)
	if code != ExitOK {
		t.Fatalf("expected exit 0, got %d, stderr=%q", code, stderr)
	}
	if stderr != "" {
		t.Fatalf("expected empty stderr, got %q", stderr)
	}
	if !strings.Contains(stdout, "STATUS") || !strings.Contains(stdout, "mock") || !strings.Contains(stdout, "sandbox.local") {
		t.Fatalf("unexpected health output: %q", stdout)
	}

	code, stdout, stderr = runCLI(t, []string{"-q", "health"}, nil, map[string]string{"BOWL_SOCKET": sockPath})
	if code != ExitOK {
		t.Fatalf("expected exit 0 via BOWL_SOCKET, got %d, stderr=%q", code, stderr)
	}
	if stdout != "ok\n" {
		t.Fatalf("expected quiet status ok\\n, got %q", stdout)
	}

	code, stdout, stderr = runCLI(t, []string{"--socket", sockPath, "-q", "health"}, nil, map[string]string{"BOWL_HOST": "http://127.0.0.1:1"})
	if code != ExitOK || stdout != "ok\n" {
		t.Fatalf("expected explicit --socket to override BOWL_HOST, code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
}

func TestOutputModesTableQuietJSON(t *testing.T) {
	now := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes":
			writeJSONResp(w, http.StatusOK, []api.VolumeInfo{
				{
					ID:            "vol-1",
					Name:          "alpha",
					Kind:          "data",
					DefaultBranch: "main",
					CreatedAt:     now,
					UpdatedAt:     now,
				},
				{
					ID:            "vol-2",
					Name:          "beta",
					Kind:          "rootfs",
					ImageRef:      "alpine:latest",
					DefaultBranch: "main",
					CreatedAt:     now,
					UpdatedAt:     now,
				},
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/images":
			writeJSONResp(w, http.StatusOK, []api.ImageInfo{})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	env := map[string]string{"BOWL_HOST": srv.URL}

	code, stdout, stderr := runCLI(t, []string{"vol", "ls"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("vol ls failed: code=%d stderr=%q", code, stderr)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 table lines, got %d: %q", len(lines), stdout)
	}
	if !strings.HasPrefix(lines[0], "ID") || !strings.Contains(lines[0], "DEFAULT_BRANCH") {
		t.Fatalf("unexpected table header: %q", lines[0])
	}
	if !strings.Contains(lines[1], "vol-1") || !strings.Contains(lines[2], "alpine:latest") {
		t.Fatalf("unexpected table rows: %q", stdout)
	}

	code, stdout, stderr = runCLI(t, []string{"vol", "ls", "-q"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("vol ls -q failed: code=%d stderr=%q", code, stderr)
	}
	if stdout != "vol-1\nvol-2\n" {
		t.Fatalf("expected quiet IDs, got %q", stdout)
	}

	code, stdout, stderr = runCLI(t, []string{"--json", "vol", "ls"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("vol ls --json failed: code=%d stderr=%q", code, stderr)
	}
	var vols []api.VolumeInfo
	if err := json.Unmarshal([]byte(stdout), &vols); err != nil {
		t.Fatalf("invalid json output: %v\n%s", err, stdout)
	}
	if len(vols) != 2 || vols[0].ID != "vol-1" || vols[1].ID != "vol-2" {
		t.Fatalf("unexpected decoded volumes: %+v", vols)
	}

	code, stdout, stderr = runCLI(t, []string{"--json", "img", "ls"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("img ls --json failed: code=%d stderr=%q", code, stderr)
	}
	if strings.TrimSpace(stdout) != "[]" {
		t.Fatalf("expected empty JSON array [], got %q", stdout)
	}
}

func TestVolumeFSCatAndWritePiping(t *testing.T) {
	rawPayload := []byte{0x00, 'h', 'e', 'l', 'l', 'o', 0xff, '\n', 'n', 'o', 'e', 'o', 'l'}
	var receivedBody []byte
	var receivedQuery string
	var receivedDeleteQuery string

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/v1/volumes/vol-1/fs/file":
			receivedQuery = r.URL.RawQuery
			receivedBody, _ = io.ReadAll(r.Body)
			writeJSONResp(w, http.StatusOK, api.BranchInfo{
				VolumeID:            "vol-1",
				Name:                r.URL.Query().Get("branch"),
				CommitID:            "c-base",
				HasUncommittedUpper: true,
				UpperBytes:          int64(len(receivedBody)),
				UpperFiles:          1,
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/volumes/vol-1/fs/path":
			receivedDeleteQuery = r.URL.RawQuery
			writeJSONResp(w, http.StatusOK, api.BranchInfo{
				VolumeID:            "vol-1",
				Name:                r.URL.Query().Get("branch"),
				CommitID:            "c-base",
				HasUncommittedUpper: true,
				UpperBytes:          0,
				UpperFiles:          0,
			})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/fs/file":
			if r.URL.Query().Get("ref") != "feat/io" || r.URL.Query().Get("path") != "/bin/data" {
				writeJSONResp(w, http.StatusBadRequest, api.ErrorResponse{
					Error: api.ErrorBody{Code: api.CodeInvalidInput, Message: "bad query"},
				})
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(rawPayload)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	code, stdout, stderr := runCLI(
		t,
		[]string{"--host", srv.URL, "vol", "fs", "write", "vol-1", "/bin/data", "--branch", "feat/io", "--mode", "0755"},
		bytes.NewReader(rawPayload),
		nil,
	)
	if code != ExitOK || stderr != "" {
		t.Fatalf("vol fs write stdin failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if !bytes.Equal(receivedBody, rawPayload) {
		t.Fatalf("received body mismatch: got %x want %x", receivedBody, rawPayload)
	}
	for _, want := range []string{"branch=feat%2Fio", "mode=0755", "path=%2Fbin%2Fdata"} {
		if !strings.Contains(receivedQuery, want) {
			t.Fatalf("expected %q in write query: %q", want, receivedQuery)
		}
	}
	if !strings.Contains(stdout, "feat/io") || !strings.Contains(stdout, "HAS_UNCOMMITTED_UPPER") || !strings.Contains(stdout, "true") {
		t.Fatalf("expected branch output from vol fs write, got %q", stdout)
	}

	tmpFile := filepath.Join(t.TempDir(), "local.bin")
	fileData := []byte("from-local-file")
	if err := os.WriteFile(tmpFile, fileData, 0o600); err != nil {
		t.Fatalf("write tmp file: %v", err)
	}
	receivedBody = nil
	code, stdout, stderr = runCLI(
		t,
		[]string{"--host", srv.URL, "-q", "vol", "fs", "write", "vol-1", "/bin/data", "--branch", "main", "-f", tmpFile},
		nil,
		nil,
	)
	if code != ExitOK || stderr != "" {
		t.Fatalf("vol fs write -f failed: code=%d stderr=%q", code, stderr)
	}
	if !bytes.Equal(receivedBody, fileData) {
		t.Fatalf("file write mismatch: got %q want %q", receivedBody, fileData)
	}
	if stdout != "main\n" {
		t.Fatalf("expected quiet branch name, got %q", stdout)
	}

	code, stdout, stderr = runCLI(
		t,
		[]string{"--host", srv.URL, "--json", "vol", "fs", "rm", "vol-1", "/bin/data", "--branch", "main"},
		nil,
		nil,
	)
	if code != ExitOK || stderr != "" {
		t.Fatalf("vol fs rm --json failed: code=%d stderr=%q", code, stderr)
	}
	for _, want := range []string{"branch=main", "path=%2Fbin%2Fdata"} {
		if !strings.Contains(receivedDeleteQuery, want) {
			t.Fatalf("expected %q in delete query: %q", want, receivedDeleteQuery)
		}
	}
	var rmBranch api.BranchInfo
	if err := json.Unmarshal([]byte(stdout), &rmBranch); err != nil || rmBranch.Name != "main" || !rmBranch.HasUncommittedUpper {
		t.Fatalf("expected BranchInfo JSON from vol fs rm, err=%v out=%q", err, stdout)
	}

	code, stdout, stderr = runCLI(
		t,
		[]string{"--host", srv.URL, "vol", "fs", "cat", "vol-1", "/bin/data", "--ref", "feat/io"},
		nil,
		nil,
	)
	if code != ExitOK || stderr != "" {
		t.Fatalf("vol fs cat failed: code=%d stderr=%q", code, stderr)
	}
	if !bytes.Equal([]byte(stdout), rawPayload) {
		t.Fatalf("cat output mismatch: got %x want %x", []byte(stdout), rawPayload)
	}
}

func TestSandboxExecPassthroughExitCodesAndTimeout(t *testing.T) {
	var lastReq api.ExecRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/sandboxes/sb-1/exec" {
			http.NotFound(w, r)
			return
		}
		lastReq = api.ExecRequest{}
		_ = json.NewDecoder(r.Body).Decode(&lastReq)

		switch lastReq.Command {
		case "echo-exit":
			writeJSONResp(w, http.StatusOK, api.ExecResponse{
				ExitCode: 7,
				Stdout:   append([]byte("out:"), lastReq.Stdin...),
				Stderr:   []byte("guest-err\n"),
			})
		case "sleep-timeout":
			writeJSONResp(w, http.StatusOK, api.ExecResponse{
				ExitCode: -1,
				Stdout:   []byte("partial"),
				Stderr:   []byte("slow"),
				TimedOut: true,
			})
		default:
			writeJSONResp(w, http.StatusOK, api.ExecResponse{
				ExitCode: 0,
				Stdout:   []byte("ok"),
			})
		}
	}))
	defer srv.Close()

	code, stdout, stderr := runCLIWithDeps(
		t,
		[]string{"--host", srv.URL, "sb", "exec", "sb-1", "--workdir", "/work", "-e", "A=1", "--timeout", "12s", "--", "echo-exit", "-n", "hi"},
		Deps{
			Stdin:      strings.NewReader("piped-in"),
			IsTerminal: func(io.Reader) bool { return false },
		},
	)
	if code != 7 {
		t.Fatalf("expected guest exit code 7, got %d", code)
	}
	if stdout != "out:piped-in" {
		t.Fatalf("expected raw stdout out:piped-in, got %q", stdout)
	}
	if stderr != "guest-err\n" {
		t.Fatalf("expected raw guest stderr without bowl prefix, got %q", stderr)
	}
	if lastReq.WorkDir != "/work" || lastReq.TimeoutMs != 12000 || len(lastReq.Args) != 2 || lastReq.Args[0] != "-n" || lastReq.Args[1] != "hi" {
		t.Fatalf("unexpected exec request: %+v", lastReq)
	}
	if len(lastReq.Env) != 1 || lastReq.Env[0] != "A=1" {
		t.Fatalf("unexpected exec env: %+v", lastReq.Env)
	}

	code, stdout, stderr = runCLIWithDeps(
		t,
		[]string{"--host", srv.URL, "sb", "exec", "sb-1", "--", "echo-exit"},
		Deps{
			Stdin:      strings.NewReader("ignored-on-tty"),
			IsTerminal: func(io.Reader) bool { return true },
		},
	)
	if code != 7 || stdout != "out:" {
		t.Fatalf("expected tty without -i not to read stdin, code=%d stdout=%q", code, stdout)
	}

	code, stdout, stderr = runCLIWithDeps(
		t,
		[]string{"--host", srv.URL, "sb", "exec", "sb-1", "-i", "--", "echo-exit"},
		Deps{
			Stdin:      strings.NewReader("forced-in"),
			IsTerminal: func(io.Reader) bool { return true },
		},
	)
	if code != 7 || stdout != "out:forced-in" {
		t.Fatalf("expected tty with -i to read stdin, code=%d stdout=%q", code, stdout)
	}

	code, stdout, stderr = runCLI(
		t,
		[]string{"--host", srv.URL, "sb", "exec", "sb-1", "--", "sleep-timeout"},
		nil,
		nil,
	)
	if code != ExitTimeout {
		t.Fatalf("expected timeout exit code 124, got %d", code)
	}
	if stdout != "partial" || stderr != "slow" {
		t.Fatalf("expected partial raw stdout/stderr on timeout, stdout=%q stderr=%q", stdout, stderr)
	}

	code, stdout, stderr = runCLI(
		t,
		[]string{"--host", srv.URL, "--json", "sb", "exec", "sb-1", "--", "sleep-timeout"},
		nil,
		nil,
	)
	if code != ExitTimeout || stderr != "" {
		t.Fatalf("expected exit 124 and empty stderr in --json mode, code=%d stderr=%q", code, stderr)
	}
	var execResp api.ExecResponse
	if err := json.Unmarshal([]byte(stdout), &execResp); err != nil || !execResp.TimedOut {
		t.Fatalf("expected ExecResponse JSON with timed_out=true, err=%v out=%q", err, stdout)
	}
}

func TestEgressSecretValueStdin(t *testing.T) {
	var createReq api.CreateEgressSecretRequest
	var updateReq api.UpdateEgressSecretRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/egress/secrets":
			_ = json.NewDecoder(r.Body).Decode(&createReq)
			writeJSONResp(w, http.StatusCreated, api.EgressSecretInfo{
				ID:           "sec-1",
				Name:         createReq.Name,
				Placeholder:  createReq.Placeholder,
				AllowedHosts: createReq.AllowedHosts,
				HeaderNames:  createReq.HeaderNames,
			})
		case r.Method == http.MethodPut && r.URL.Path == "/v1/egress/secrets/sec-1":
			_ = json.NewDecoder(r.Body).Decode(&updateReq)
			writeJSONResp(w, http.StatusOK, api.EgressSecretInfo{
				ID:          "sec-1",
				Name:        updateReq.Name,
				Placeholder: updateReq.Placeholder,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	code, stdout, stderr := runCLI(
		t,
		[]string{
			"--host", srv.URL, "-q",
			"egress", "sec", "create",
			"--name", "openai",
			"--placeholder", "OPENAI_KEY_PLACEHOLDER",
			"--allowed-host", "api.openai.com",
			"--header", "Authorization",
			"--value-stdin",
		},
		strings.NewReader("sk-super-secret-value"),
		nil,
	)
	if code != ExitOK || stderr != "" {
		t.Fatalf("egress secret create --value-stdin failed: code=%d stderr=%q", code, stderr)
	}
	if stdout != "sec-1\n" {
		t.Fatalf("expected quiet secret ID sec-1, got %q", stdout)
	}
	if createReq.Value != "sk-super-secret-value" {
		t.Fatalf("expected secret value from stdin, got %q", createReq.Value)
	}

	code, _, stderr = runCLI(
		t,
		[]string{
			"--host", srv.URL,
			"egress", "secret", "create",
			"--name", "bad",
			"--value", "a",
			"--value-stdin",
		},
		strings.NewReader("b"),
		nil,
	)
	if code != ExitUsage || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected usage error exit 2 for both --value and --value-stdin, got code=%d stderr=%q", code, stderr)
	}

	code, _, stderr = runCLI(
		t,
		[]string{
			"--host", srv.URL,
			"egress", "sec", "update", "sec-1",
			"--name", "openai-v2",
			"--placeholder", "P2",
			"--allowed-host", "api.openai.com",
			"--value-stdin",
		},
		strings.NewReader("sk-rotated"),
		nil,
	)
	if code != ExitOK || stderr != "" {
		t.Fatalf("egress secret update --value-stdin failed: code=%d stderr=%q", code, stderr)
	}
	if updateReq.Value == nil || *updateReq.Value != "sk-rotated" {
		t.Fatalf("expected rotated secret value, got %+v", updateReq.Value)
	}
}

func TestSemanticExitCodesAndMergeConflicts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/volumes/bad":
			writeJSONResp(w, http.StatusBadRequest, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeInvalidInput, Message: "invalid volume id"},
			})
		case "/v1/volumes/missing":
			writeJSONResp(w, http.StatusNotFound, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeNotFound, Message: "volume not found"},
			})
		case "/v1/volumes/vol-1/merge":
			writeJSONResp(w, http.StatusConflict, api.ErrorResponse{
				Error: api.ErrorBody{
					Code:    api.CodeConflict,
					Message: "merge conflict detected",
					Conflicts: []api.MergeConflict{
						{Path: "/etc/app.conf", Reason: "both modified"},
						{Path: "/var/data.txt", Reason: "modify/delete"},
					},
				},
			})
		case "/v1/volumes/vol-1/branch/reset":
			writeJSONResp(w, http.StatusConflict, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeMountActive, Message: "branch mounted rw by sb-1"},
			})
		case "/v1/health":
			writeJSONResp(w, http.StatusInternalServerError, api.ErrorResponse{
				Error: api.ErrorBody{Code: api.CodeInternal, Message: "db down"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	code, stdout, stderr := runCLI(t, []string{"--host", srv.URL, "vol", "inspect", "bad"}, nil, nil)
	if code != ExitUsage || stdout != "" || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected exit 2 on 400, got code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	code, stdout, stderr = runCLI(t, []string{"--host", srv.URL, "vol", "inspect", "missing"}, nil, nil)
	if code != ExitNotFound || stdout != "" || !strings.Contains(stderr, "not_found") {
		t.Fatalf("expected exit 3 on 404, got code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	code, stdout, stderr = runCLI(t, []string{"--host", srv.URL, "vol", "br", "reset", "vol-1", "main", "c0"}, nil, nil)
	if code != ExitConflict || stdout != "" || !strings.Contains(stderr, "mount_active") {
		t.Fatalf("expected exit 4 on 409 mount_active, got code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	code, stdout, stderr = runCLI(t, []string{"--host", srv.URL, "vol", "merge", "vol-1", "--target", "main", "--source", "feat"}, nil, nil)
	if code != ExitConflict || stdout != "" {
		t.Fatalf("expected exit 4 on merge conflict, got code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if !strings.Contains(stderr, "conflict: /etc/app.conf (both modified)") || !strings.Contains(stderr, "conflict: /var/data.txt (modify/delete)") {
		t.Fatalf("expected conflict paths on stderr, got %q", stderr)
	}

	code, stdout, stderr = runCLI(t, []string{"--host", srv.URL, "health"}, nil, nil)
	if code != ExitGeneral || stdout != "" || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected exit 1 on 500, got code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	code, _, stderr = runCLI(t, []string{"--unknown-flag"}, nil, nil)
	if code != ExitUsage || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected exit 2 on unknown flag, got code=%d stderr=%q", code, stderr)
	}

	code, _, stderr = runCLI(t, []string{"vol", "inspect"}, nil, nil)
	if code != ExitUsage || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected exit 2 on missing arg, got code=%d stderr=%q", code, stderr)
	}

	code, _, stderr = runCLI(t, []string{"--host", srv.URL, "vol", "fs", "write", "vol-1", "/a", "--mode", "9999"}, nil, nil)
	if code != ExitUsage || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected exit 2 on invalid octal mode, got code=%d stderr=%q", code, stderr)
	}

	code, _, stderr = runCLI(t, []string{"--host", srv.URL, "sb", "create", "--volume", "v1", "--image", "alpine"}, nil, nil)
	if code != ExitUsage || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected exit 2 on both --volume and --image, got code=%d stderr=%q", code, stderr)
	}

	code, _, stderr = runCLI(t, []string{"--host", srv.URL, "sb", "create", "--volume", "v1", "--expose", "70000"}, nil, nil)
	if code != ExitUsage || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected exit 2 on invalid port, got code=%d stderr=%q", code, stderr)
	}

	code, _, stderr = runCLI(t, []string{"--host", srv.URL, "sb", "create", "--volume", "v1", "-e", "NOEQUALS"}, nil, nil)
	if code != ExitUsage || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected exit 2 on invalid env, got code=%d stderr=%q", code, stderr)
	}
}

func TestCompletionZsh(t *testing.T) {
	code, stdout, stderr := runCLI(t, []string{"completion", "zsh"}, nil, nil)
	if code != ExitOK || stderr != "" {
		t.Fatalf("completion zsh failed: code=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout, "#compdef bowl") {
		t.Fatalf("expected zsh completion script header, got %q", stdout[:min(len(stdout), 120)])
	}
}

func TestFullCommandTreeRouting(t *testing.T) {
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	var seen []recordedReq

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seen = append(seen, recordedReq{
			Method: r.Method,
			Path:   r.URL.Path,
			Query:  r.URL.RawQuery,
			Body:   body,
		})

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/images/pull":
			writeJSONResp(w, http.StatusOK, api.ImageInfo{Digest: "sha256:abc", Platform: "linux/amd64", LayerID: "l1", PulledAt: now})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/images/inspect":
			writeJSONResp(w, http.StatusOK, api.ImageInfo{Digest: "sha256:abc", Platform: "linux/amd64", LayerID: "l1", PulledAt: now})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/images/tag":
			writeJSONResp(w, http.StatusOK, api.ImageTagInfo{Ref: "my:tag", Platform: "linux/amd64", ImageDigest: "sha256:abc", UpdatedAt: now})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/images/tags":
			writeJSONResp(w, http.StatusOK, []api.ImageTagInfo{{Ref: "my:tag", Platform: "linux/amd64", ImageDigest: "sha256:abc", UpdatedAt: now}})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/images":
			writeJSONResp(w, http.StatusOK, api.RemoveImageResponse{Digest: "sha256:abc", Deleted: true})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/images/prune":
			writeJSONResp(w, http.StatusOK, api.PruneImagesResponse{DeletedImages: 1, DeletedLayerIDs: []string{"l2"}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes":
			writeJSONResp(w, http.StatusCreated, api.CreateVolumeResponse{
				Volume: api.VolumeInfo{ID: "vol-1", Name: "data", Kind: "data", DefaultBranch: "main", CreatedAt: now},
				Commit: api.CommitInfo{ID: "c1", CreatedAt: now},
			})
		case r.Method == http.MethodPatch && r.URL.Path == "/v1/volumes/vol-1/quota":
			writeJSONResp(w, http.StatusOK, api.VolumeInfo{ID: "vol-1", Quota: api.QuotaInfo{MaxBytes: 1024, MaxFiles: 10}})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/volumes/vol-1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/branches":
			writeJSONResp(w, http.StatusCreated, api.BranchInfo{VolumeID: "vol-1", Name: "feat/a", CommitID: "c1"})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/branches":
			writeJSONResp(w, http.StatusOK, []api.BranchInfo{{VolumeID: "vol-1", Name: "main", CommitID: "c1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/branch":
			writeJSONResp(w, http.StatusOK, api.BranchInfo{VolumeID: "vol-1", Name: "feat/a", CommitID: "c1"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/branch/reset":
			writeJSONResp(w, http.StatusOK, api.BranchInfo{VolumeID: "vol-1", Name: "feat/a", CommitID: "c0"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/commit":
			writeJSONResp(w, http.StatusCreated, api.CommitInfo{ID: "c4", VolumeID: "vol-1"})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/volumes/vol-1/branch":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/log":
			writeJSONResp(w, http.StatusOK, []api.CommitInfo{{ID: "c2", Message: "m1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/resolve":
			writeJSONResp(w, http.StatusOK, api.CommitInfo{ID: "c2"})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/diff":
			writeJSONResp(w, http.StatusOK, []api.DiffEntryInfo{{Path: "/a", Kind: "added"}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/merge":
			writeJSONResp(w, http.StatusOK, api.MergeResponse{Commit: api.CommitInfo{ID: "c3"}, FastForward: true})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/fs/ls":
			writeJSONResp(w, http.StatusOK, []api.DirEntryInfo{{Name: "etc", Ino: 2, Kind: "dir"}})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/fs/stat":
			writeJSONResp(w, http.StatusOK, api.FileAttrInfo{Ino: 2, Kind: "file", Mode: 0o644, Size: 10})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/volumes/vol-1/fs/path":
			writeJSONResp(w, http.StatusOK, api.BranchInfo{VolumeID: "vol-1", Name: "main", HasUncommittedUpper: true})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/mounts":
			writeJSONResp(w, http.StatusOK, []api.MountInfo{{ID: "m1", Branch: "main", Mode: "rw", HolderID: "sb-1"}})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			writeJSONResp(w, http.StatusCreated, api.SandboxInfo{ID: "sb-1", Status: "running", VolumeID: "vol-1", Branch: "main", VCPUCount: 2, MemSizeMiB: 512})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sandboxes":
			writeJSONResp(w, http.StatusOK, []api.SandboxInfo{{ID: "sb-1", Status: "running", VolumeID: "vol-1", Branch: "main"}})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/sandboxes/sb-1":
			writeJSONResp(w, http.StatusOK, api.SandboxInfo{ID: "sb-1", Status: "running", VolumeID: "vol-1", Branch: "main"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/sb-1/fork":
			writeJSONResp(w, http.StatusCreated, api.SandboxInfo{ID: "sb-2", Status: "running", VolumeID: "vol-1", Branch: "fork-1"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/sb-1/ingress-token":
			writeJSONResp(w, http.StatusOK, api.IngressTokenResponse{
				SandboxID:    "sb-1",
				Token:        "tok-xyz",
				ExpiresAt:    now,
				ExposedPorts: []uint16{8080},
				URLs:         map[uint16]string{8080: "https://8080-sb-1.sandbox.local/_bowl/auth?token=tok-xyz"},
			})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/sandboxes/sb-1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPost && r.URL.Path == "/v1/egress/policies":
			writeJSONResp(w, http.StatusCreated, api.EgressPolicyInfo{ID: "pol-1", Name: "strict", DefaultAction: "deny"})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/egress/policies":
			writeJSONResp(w, http.StatusOK, []api.EgressPolicyInfo{{ID: "pol-1", Name: "strict", DefaultAction: "deny"}})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/egress/policies/pol-1":
			writeJSONResp(w, http.StatusOK, api.EgressPolicyInfo{ID: "pol-1", Name: "strict", DefaultAction: "deny"})
		case r.Method == http.MethodPut && r.URL.Path == "/v1/egress/policies/pol-1":
			writeJSONResp(w, http.StatusOK, api.EgressPolicyInfo{ID: "pol-1", Name: "strict-2", DefaultAction: "deny"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/egress/policies/pol-1/secrets/sec-1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/egress/policies/pol-1/secrets/sec-1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/egress/policies/pol-1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/egress/secrets":
			writeJSONResp(w, http.StatusOK, []api.EgressSecretInfo{{ID: "sec-1", Name: "k1", Placeholder: "P1"}})
		case r.Method == http.MethodGet && r.URL.Path == "/v1/egress/secrets/sec-1":
			writeJSONResp(w, http.StatusOK, api.EgressSecretInfo{ID: "sec-1", Name: "k1", Placeholder: "P1"})
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/egress/secrets/sec-1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodGet && r.URL.Path == "/v1/egress/audit":
			writeJSONResp(w, http.StatusOK, []api.EgressAuditEventInfo{{ID: 10, SandboxID: "sb-1", Decision: "allow", Protocol: "https", Host: "example.com", Port: 443}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	commands := [][]string{
		{"img", "pull", "alpine:latest", "--platform", "linux/amd64", "--policy", "always"},
		{"img", "inspect", "alpine:latest"},
		{"img", "tag", "sha256:abc", "my:tag"},
		{"img", "tags"},
		{"img", "rm", "my:tag", "--force"},
		{"img", "prune"},
		{"vol", "create", "--name", "data", "--kind", "data", "--max-bytes", "1024"},
		{"vol", "quota", "vol-1", "--max-bytes", "1024", "--max-files", "10"},
		{"vol", "br", "create", "vol-1", "feat/a", "main"},
		{"vol", "br", "ls", "vol-1"},
		{"vol", "br", "inspect", "vol-1", "feat/a"},
		{"vol", "br", "reset", "vol-1", "feat/a", "c0", "--prune"},
		{"vol", "commit", "vol-1", "--branch", "main", "-m", "snap", "--author", "alice"},
		{"vol", "br", "rm", "vol-1", "feat/a"},
		{"vol", "log", "vol-1", "--ref", "main", "--limit", "5"},
		{"vol", "resolve", "vol-1", "--ref", "main"},
		{"vol", "diff", "vol-1", "c1", "c2", "--subpath", "/a"},
		{"vol", "merge", "vol-1", "--target", "main", "--source", "feat/a", "--strategy", "ours", "--no-ff"},
		{"vol", "fs", "ls", "vol-1", "/"},
		{"vol", "fs", "stat", "vol-1", "/a", "--ref", "main"},
		{"vol", "fs", "rm", "vol-1", "/a", "--branch", "main"},
		{"vol", "mounts", "vol-1"},
		{"vol", "rm", "vol-1"},
		{"sb", "create", "--volume", "vol-1", "--branch", "main", "--vcpu", "2", "--mem", "512", "--expose", "8080", "--ingress-public", "-e", "FOO=bar"},
		{"sb", "create", "--image", "alpine:latest", "--volume-name", "root-v", "--max-bytes", "2048", "--max-files", "100"},
		{"sb", "ls", "-a"},
		{"sb", "inspect", "sb-1"},
		{"sb", "fork", "sb-1", "--branch", "fork-1", "--ro", "--expose", "8080", "-e", "K=V"},
		{"sb", "ingress-token", "sb-1", "--ttl", "10m"},
		{"sb", "rm", "sb-1"},
		{"egress", "pol", "create", "--name", "strict", "--default-action", "deny", "--allow-domain", "example.com", "--allowed-port", "443"},
		{"egress", "pol", "ls"},
		{"egress", "pol", "inspect", "pol-1"},
		{"egress", "pol", "update", "pol-1", "--name", "strict-2", "--default-action", "deny"},
		{"egress", "pol", "bind", "pol-1", "sec-1"},
		{"egress", "pol", "unbind", "pol-1", "sec-1"},
		{"egress", "pol", "rm", "pol-1"},
		{"egress", "sec", "ls"},
		{"egress", "sec", "inspect", "sec-1"},
		{"egress", "sec", "rm", "sec-1"},
		{"egress", "audit", "--sandbox", "sb-1", "--decision", "allow", "--limit", "10"},
	}

	env := map[string]string{"BOWL_HOST": srv.URL}
	for _, args := range commands {
		code, _, stderr := runCLI(t, args, nil, env)
		if code != ExitOK || stderr != "" {
			t.Fatalf("command %v failed: code=%d stderr=%q", args, code, stderr)
		}
	}

	if len(seen) != len(commands) {
		t.Fatalf("expected %d HTTP requests, got %d", len(commands), len(seen))
	}
}

func TestSandboxExposeSetsPrivateIngressDefault(t *testing.T) {
	var createReqs []api.CreateSandboxRequest
	var forkReqs []api.ForkSandboxRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			var req api.CreateSandboxRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			createReqs = append(createReqs, req)
			writeJSONResp(w, http.StatusCreated, api.SandboxInfo{ID: "sb-1", Status: "running", VolumeID: "vol-1", Branch: "main"})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes/sb-1/fork":
			var req api.ForkSandboxRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			forkReqs = append(forkReqs, req)
			writeJSONResp(w, http.StatusCreated, api.SandboxInfo{ID: "sb-2", Status: "running", VolumeID: "vol-1", Branch: req.NewBranch})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	env := map[string]string{"BOWL_HOST": srv.URL}

	code, _, stderr := runCLI(t, []string{"sb", "create", "--volume", "vol-1", "--branch", "main", "--expose", "8080"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("sb create --expose failed: code=%d stderr=%q", code, stderr)
	}
	code, _, stderr = runCLI(t, []string{"sb", "create", "--volume", "vol-1", "--branch", "main"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("sb create without --expose failed: code=%d stderr=%q", code, stderr)
	}
	code, _, stderr = runCLI(t, []string{"sb", "fork", "sb-1", "--branch", "fork-1", "--expose", "8080"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("sb fork --expose failed: code=%d stderr=%q", code, stderr)
	}
	code, _, stderr = runCLI(t, []string{"sb", "fork", "sb-1", "--branch", "fork-2"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("sb fork without --expose failed: code=%d stderr=%q", code, stderr)
	}

	if len(createReqs) != 2 {
		t.Fatalf("expected 2 create requests, got %d", len(createReqs))
	}
	if createReqs[0].Ingress == nil || createReqs[0].Ingress.Public {
		t.Fatalf("expected non-nil private Ingress on sb create --expose, got %+v", createReqs[0].Ingress)
	}
	if createReqs[1].Ingress != nil {
		t.Fatalf("expected nil Ingress on sb create without --expose, got %+v", createReqs[1].Ingress)
	}

	if len(forkReqs) != 2 {
		t.Fatalf("expected 2 fork requests, got %d", len(forkReqs))
	}
	if forkReqs[0].Ingress == nil || forkReqs[0].Ingress.Public {
		t.Fatalf("expected non-nil private Ingress on sb fork --expose, got %+v", forkReqs[0].Ingress)
	}
	if forkReqs[1].Ingress != nil {
		t.Fatalf("expected nil Ingress on sb fork without --expose, got %+v", forkReqs[1].Ingress)
	}

	code, stdout, stderr := runCLI(t, []string{"img", "pull", "--help"}, nil, nil)
	if code != ExitOK || stderr != "" {
		t.Fatalf("img pull --help failed: code=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout, "Pull policy (if_not_present, always)") {
		t.Fatalf("unexpected img pull --help policy text: %q", stdout)
	}
}

func TestConfigYAMLSearchPathsAndPrecedence(t *testing.T) {
	sockDir, err := os.MkdirTemp("/tmp", "bowl-cfg-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	sockPath := filepath.Join(sockDir, "bowld.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Fatalf("listen unix: %v", err)
	}
	defer ln.Close()

	udsSrv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeJSONResp(w, http.StatusOK, api.HealthResponse{
				Status: "ok-uds",
				Driver: "mock",
			})
		}),
	}
	go func() {
		_ = udsSrv.Serve(ln)
	}()
	defer udsSrv.Close()

	httpSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeJSONResp(w, http.StatusOK, api.HealthResponse{
			Status: "ok-http",
			Driver: "mock",
		})
	}))
	defer httpSrv.Close()

	cfgDir1 := t.TempDir()
	cfgDir2 := t.TempDir()
	sharedYAML := filepath.Join(cfgDir2, "bowl.yaml")
	if err := os.WriteFile(sharedYAML, []byte("unix_socket: "+sockPath+"\nclient:\n  quiet: true\n"), 0o600); err != nil {
		t.Fatalf("write shared bowl.yaml: %v", err)
	}
	hostYAML := filepath.Join(cfgDir1, "bowl.yaml")
	if err := os.WriteFile(hostYAML, []byte("client:\n  host: "+httpSrv.URL+"\n  json: true\n"), 0o600); err != nil {
		t.Fatalf("write host bowl.yaml: %v", err)
	}

	code, stdout, stderr := runCLIWithDeps(t, []string{"health"}, Deps{
		SearchPaths: []string{cfgDir1, cfgDir2},
	})
	if code != ExitOK || stderr != "" {
		t.Fatalf("search path dir1 failed: code=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout, `"status": "ok-http"`) {
		t.Fatalf("expected JSON from dir1 host YAML, got %q", stdout)
	}

	code, stdout, stderr = runCLIWithDeps(t, []string{"health"}, Deps{
		SearchPaths: []string{cfgDir2},
	})
	if code != ExitOK || stderr != "" {
		t.Fatalf("search path dir2 shared unix_socket failed: code=%d stderr=%q", code, stderr)
	}
	if stdout != "ok-uds\n" {
		t.Fatalf("expected quiet status ok-uds from shared unix_socket, got %q", stdout)
	}

	code, stdout, stderr = runCLIWithDeps(t, []string{"health"}, Deps{
		SearchPaths: []string{cfgDir1},
		Getenv: func(k string) string {
			if k == "BOWL_SOCKET" {
				return sockPath
			}
			if k == "BOWL_JSON" {
				return "false"
			}
			if k == "BOWL_QUIET" {
				return "true"
			}
			return ""
		},
	})
	if code != ExitOK || stderr != "" {
		t.Fatalf("BOWL_SOCKET overriding YAML client.host failed: code=%d stderr=%q", code, stderr)
	}
	if stdout != "ok-uds\n" {
		t.Fatalf("expected BOWL_SOCKET + BOWL_JSON=false + BOWL_QUIET=true to win over YAML, got %q", stdout)
	}

	code, stdout, stderr = runCLIWithDeps(t, []string{"-c", sharedYAML, "--json=true", "--quiet=false", "health"}, Deps{
		Getenv: func(k string) string {
			if k == "BOWL_CONFIG" {
				return hostYAML
			}
			if k == "BOWL_QUIET" {
				return "true"
			}
			return ""
		},
	})
	if code != ExitOK || stderr != "" {
		t.Fatalf("-c and explicit flags failed: code=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout, `"status": "ok-uds"`) {
		t.Fatalf("expected explicit -c + --json=true to override BOWL_CONFIG/BOWL_QUIET, got %q", stdout)
	}

	code, stdout, stderr = runCLIWithDeps(t, []string{"--socket", sockPath, "-q", "health"}, Deps{
		SearchPaths: []string{cfgDir1},
		Getenv: func(k string) string {
			if k == "BOWL_CLIENT_HOST" {
				return "http://127.0.0.1:1"
			}
			return ""
		},
	})
	if code != ExitOK || stderr != "" || stdout != "ok-uds\n" {
		t.Fatalf("explicit --socket should override BOWL_CLIENT_HOST and YAML client.host: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	code, stdout, stderr = runCLIWithDeps(t, []string{"-q", "health"}, Deps{
		Getenv: func(k string) string {
			if k == "BOWL_CLIENT_HOST" {
				return httpSrv.URL
			}
			return ""
		},
	})
	if code != ExitOK || stderr != "" || stdout != "ok-http\n" {
		t.Fatalf("BOWL_CLIENT_HOST failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	badYAML := filepath.Join(t.TempDir(), "bad.yaml")
	if err := os.WriteFile(badYAML, []byte("unknown_key: true\n"), 0o600); err != nil {
		t.Fatalf("write bad.yaml: %v", err)
	}
	code, _, stderr = runCLI(t, []string{"--config", badYAML, "health"}, nil, nil)
	if code != ExitUsage {
		t.Fatalf("expected ExitUsage (%d) for unknown YAML key, got %d (stderr=%q)", ExitUsage, code, stderr)
	}

	code, _, stderr = runCLI(t, []string{"--config", filepath.Join(t.TempDir(), "missing.yaml"), "health"}, nil, nil)
	if code != ExitUsage {
		t.Fatalf("expected ExitUsage (%d) for missing explicit --config, got %d (stderr=%q)", ExitUsage, code, stderr)
	}
}

func TestVolumeMountsTable(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/volumes/vol-1/mounts" {
			writeJSONResp(w, http.StatusOK, []api.MountInfo{
				{ID: "m1", Branch: "main", Mode: "rw", HolderID: "sb-1"},
				{ID: "m2", Branch: "dev", Mode: "ro", HolderID: "sb-2"},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	code, stdout, stderr := runCLI(t, []string{"--host", srv.URL, "vol", "mounts", "vol-1"}, nil, nil)
	if code != ExitOK || stderr != "" {
		t.Fatalf("vol mounts failed: code=%d stderr=%q", code, stderr)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 table lines, got %d:\n%s", len(lines), stdout)
	}
	if got := strings.Join(strings.Fields(lines[0]), " "); got != "ID BRANCH MODE HOLDER_ID EXPIRES_AT" {
		t.Fatalf("unexpected mounts table header: %q", lines[0])
	}
	if !strings.Contains(lines[1], "sb-1") || !strings.Contains(lines[2], "sb-2") {
		t.Fatalf("unexpected rows:\n%s", stdout)
	}
}

func TestVersionFlagAndCommand(t *testing.T) {
	code, stdout, stderr := runCLI(t, []string{"--version"}, nil, nil)
	if code != ExitOK || stderr != "" {
		t.Fatalf("--version failed: code=%d stderr=%q", code, stderr)
	}
	if !strings.HasPrefix(stdout, "bowl ") {
		t.Fatalf("unexpected --version output: %q", stdout)
	}

	code, stdout, stderr = runCLI(t, []string{"version"}, nil, nil)
	if code != ExitOK || stderr != "" {
		t.Fatalf("version cmd failed: code=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout, "VERSION") || !strings.Contains(stdout, "PLATFORM") {
		t.Fatalf("unexpected version table output: %q", stdout)
	}

	code, stdout, stderr = runCLI(t, []string{"--json", "version"}, nil, nil)
	if code != ExitOK || stderr != "" {
		t.Fatalf("version --json failed: code=%d stderr=%q", code, stderr)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(stdout), &parsed); err != nil {
		t.Fatalf("invalid json from version: %v (%q)", err, stdout)
	}
	if parsed["version"] == "" || parsed["go_version"] == "" {
		t.Fatalf("missing fields in version json: %+v", parsed)
	}

	code, stdout, stderr = runCLI(t, []string{"-q", "version"}, nil, nil)
	if code != ExitOK || stderr != "" || strings.TrimSpace(stdout) == "" {
		t.Fatalf("version -q failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
}

func TestSingleIDDeleteOutputModes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/volumes/vol-1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/sandboxes/sb-1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/egress/policies/pol-1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/egress/secrets/sec-1":
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	env := map[string]string{"BOWL_HOST": srv.URL}
	cases := []struct {
		name string
		args []string
		id   string
	}{
		{name: "volume rm", args: []string{"vol", "rm", "vol-1"}, id: "vol-1"},
		{name: "volume remove alias", args: []string{"vol", "remove", "vol-1"}, id: "vol-1"},
		{name: "sandbox rm", args: []string{"sb", "rm", "sb-1"}, id: "sb-1"},
		{name: "sandbox delete alias", args: []string{"sb", "delete", "sb-1"}, id: "sb-1"},
		{name: "egress policy rm", args: []string{"egress", "pol", "rm", "pol-1"}, id: "pol-1"},
		{name: "egress secret rm", args: []string{"egress", "sec", "rm", "sec-1"}, id: "sec-1"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runCLI(t, tc.args, nil, env)
			if code != ExitOK || stderr != "" || stdout != tc.id+"\n" {
				t.Fatalf("default mode failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
			}

			quietArgs := append([]string{"-q"}, tc.args...)
			code, stdout, stderr = runCLI(t, quietArgs, nil, env)
			if code != ExitOK || stderr != "" || stdout != tc.id+"\n" {
				t.Fatalf("quiet mode failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
			}

			jsonArgs := append([]string{"--json"}, tc.args...)
			code, stdout, stderr = runCLI(t, jsonArgs, nil, env)
			if code != ExitOK || stderr != "" {
				t.Fatalf("json mode failed: code=%d stderr=%q", code, stderr)
			}
			var payload map[string]any
			if err := json.Unmarshal([]byte(stdout), &payload); err != nil {
				t.Fatalf("invalid json: %v (%q)", err, stdout)
			}
			if payload["deleted"] != true || payload["id"] != tc.id || len(payload) != 2 {
				t.Fatalf("unexpected json payload: %+v", payload)
			}
		})
	}
}

func TestVolumeBranchDeleteOutputModes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/volumes/vol-1/branch" && r.URL.Query().Get("name") == "feat/a":
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	env := map[string]string{"BOWL_HOST": srv.URL}
	cases := []struct {
		name    string
		args    []string
		refName string
	}{
		{name: "branch rm", args: []string{"vol", "br", "rm", "vol-1", "feat/a"}, refName: "feat/a"},
		{name: "branch delete alias", args: []string{"vol", "br", "delete", "vol-1", "feat/a"}, refName: "feat/a"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runCLI(t, tc.args, nil, env)
			if code != ExitOK || stderr != "" || stdout != tc.refName+"\n" {
				t.Fatalf("default mode failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
			}

			quietArgs := append([]string{"-q"}, tc.args...)
			code, stdout, stderr = runCLI(t, quietArgs, nil, env)
			if code != ExitOK || stderr != "" || stdout != tc.refName+"\n" {
				t.Fatalf("quiet mode failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
			}

			jsonArgs := append([]string{"--json"}, tc.args...)
			code, stdout, stderr = runCLI(t, jsonArgs, nil, env)
			if code != ExitOK || stderr != "" {
				t.Fatalf("json mode failed: code=%d stderr=%q", code, stderr)
			}
			var payload map[string]any
			if err := json.Unmarshal([]byte(stdout), &payload); err != nil {
				t.Fatalf("invalid json: %v (%q)", err, stdout)
			}
			if payload["deleted"] != true || payload["volume_id"] != "vol-1" || payload["branch"] != tc.refName || len(payload) != 3 {
				t.Fatalf("unexpected json payload: %+v", payload)
			}
		})
	}
}

func TestEgressPolicyBindUnbindOutputModes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/egress/policies/pol-1/secrets/sec-1":
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodDelete && r.URL.Path == "/v1/egress/policies/pol-1/secrets/sec-1":
			w.WriteHeader(http.StatusNoContent)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	env := map[string]string{"BOWL_HOST": srv.URL}
	cases := []struct {
		name   string
		args   []string
		status string
	}{
		{name: "bind", args: []string{"egress", "pol", "bind", "pol-1", "sec-1"}, status: "bound"},
		{name: "unbind", args: []string{"egress", "pol", "unbind", "pol-1", "sec-1"}, status: "unbound"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, stdout, stderr := runCLI(t, tc.args, nil, env)
			if code != ExitOK || stderr != "" {
				t.Fatalf("default mode failed: code=%d stderr=%q", code, stderr)
			}
			if !strings.Contains(stdout, "POLICY_ID") || !strings.Contains(stdout, "pol-1") || !strings.Contains(stdout, "SECRET_ID") || !strings.Contains(stdout, "sec-1") || !strings.Contains(stdout, "STATUS") || !strings.Contains(stdout, tc.status) {
				t.Fatalf("unexpected kv output: %q", stdout)
			}

			quietArgs := append([]string{"-q"}, tc.args...)
			code, stdout, stderr = runCLI(t, quietArgs, nil, env)
			if code != ExitOK || stderr != "" || stdout != "sec-1\n" {
				t.Fatalf("quiet mode failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
			}

			jsonArgs := append([]string{"--json"}, tc.args...)
			code, stdout, stderr = runCLI(t, jsonArgs, nil, env)
			if code != ExitOK || stderr != "" {
				t.Fatalf("json mode failed: code=%d stderr=%q", code, stderr)
			}
			var payload map[string]any
			if err := json.Unmarshal([]byte(stdout), &payload); err != nil {
				t.Fatalf("invalid json: %v (%q)", err, stdout)
			}
			if payload[tc.status] != true || payload["policy_id"] != "pol-1" || payload["secret_id"] != "sec-1" || len(payload) != 3 {
				t.Fatalf("unexpected json payload: %+v", payload)
			}
		})
	}
}

func TestListCommandsNullSliceJSONEmptyArray(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("null\n"))
	}))
	defer srv.Close()

	env := map[string]string{"BOWL_HOST": srv.URL}
	commands := [][]string{
		{"egress", "pol", "ls"},
		{"egress", "sec", "ls"},
		{"egress", "audit"},
		{"sb", "ls"},
		{"vol", "ls"},
		{"vol", "br", "ls", "vol-1"},
		{"vol", "log", "vol-1"},
		{"vol", "diff", "vol-1", "c1", "c2"},
		{"vol", "fs", "ls", "vol-1"},
		{"vol", "mounts", "vol-1"},
		{"img", "ls"},
		{"img", "tags"},
	}

	for _, args := range commands {
		jsonArgs := append([]string{"--json"}, args...)
		code, stdout, stderr := runCLI(t, jsonArgs, nil, env)
		if code != ExitOK || stderr != "" {
			t.Fatalf("command %v failed: code=%d stderr=%q", jsonArgs, code, stderr)
		}
		if strings.TrimSpace(stdout) != "[]" {
			t.Fatalf("command %v expected [], got %q", jsonArgs, stdout)
		}

		quietArgs := append([]string{"-q"}, args...)
		code, stdout, stderr = runCLI(t, quietArgs, nil, env)
		if code != ExitOK || stderr != "" || stdout != "" {
			t.Fatalf("command %v quiet failed: code=%d stdout=%q stderr=%q", quietArgs, code, stdout, stderr)
		}
	}
}

func TestVolumeCommitAndSandboxCommitPinCLI(t *testing.T) {
	var commitReqs []api.VolumeCommitRequest
	var createReqs []api.CreateSandboxRequest

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/volumes/vol-1/commit":
			var req api.VolumeCommitRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			commitReqs = append(commitReqs, req)
			writeJSONResp(w, http.StatusCreated, api.CommitInfo{
				ID:       "c-new-1",
				VolumeID: "vol-1",
				Message:  req.Message,
				Author:   req.Author,
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/sandboxes":
			var req api.CreateSandboxRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			createReqs = append(createReqs, req)
			writeJSONResp(w, http.StatusCreated, api.SandboxInfo{
				ID:           "sb-pinned",
				Status:       "running",
				VolumeID:     req.Existing.VolumeID,
				Branch:       req.Existing.Branch,
				BaseCommitID: req.Existing.CommitID,
				ReadOnly:     req.Existing.ReadOnly,
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	env := map[string]string{"BOWL_HOST": srv.URL}

	code, stdout, stderr := runCLI(t, []string{"vol", "commit", "vol-1", "--branch", "dev", "-m", "checkpoint", "--author", "bob"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("vol commit failed: code=%d stderr=%q", code, stderr)
	}
	if !strings.Contains(stdout, "c-new-1") || !strings.Contains(stdout, "checkpoint") {
		t.Fatalf("unexpected vol commit output: %q", stdout)
	}

	code, stdout, stderr = runCLI(t, []string{"-q", "volume", "commit", "vol-1"}, nil, env)
	if code != ExitOK || stderr != "" || stdout != "c-new-1\n" {
		t.Fatalf("volume commit -q failed: code=%d stdout=%q stderr=%q", code, stdout, stderr)
	}

	if len(commitReqs) != 2 || commitReqs[0].Branch != "dev" || commitReqs[0].Message != "checkpoint" || commitReqs[0].Author != "bob" || commitReqs[1].Branch != "" {
		t.Fatalf("unexpected commit requests: %+v", commitReqs)
	}

	code, _, stderr = runCLI(t, []string{"sb", "commit", "sb-1"}, nil, env)
	if code != ExitUsage || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected ExitUsage for removed sb commit command, got code=%d stderr=%q", code, stderr)
	}

	code, _, stderr = runCLI(t, []string{"sb", "create", "--volume", "vol-1", "--commit", "c-1"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("sb create --commit failed: code=%d stderr=%q", code, stderr)
	}

	code, _, stderr = runCLI(t, []string{"sb", "create", "--volume", "vol-1", "--commit", "c-1", "--ro=false"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("sb create --commit --ro=false failed: code=%d stderr=%q", code, stderr)
	}

	code, _, stderr = runCLI(t, []string{"sb", "create", "--volume", "vol-1"}, nil, env)
	if code != ExitOK || stderr != "" {
		t.Fatalf("sb create --volume (default branch) failed: code=%d stderr=%q", code, stderr)
	}

	if len(createReqs) != 3 {
		t.Fatalf("expected 3 sandbox create requests, got %d", len(createReqs))
	}
	if createReqs[0].Existing == nil || createReqs[0].Existing.CommitID != "c-1" || createReqs[0].Existing.Branch != "" || !createReqs[0].Existing.ReadOnly {
		t.Fatalf("expected --commit to default ReadOnly=true with empty branch: %+v", createReqs[0].Existing)
	}
	if createReqs[1].Existing == nil || createReqs[1].Existing.CommitID != "c-1" || createReqs[1].Existing.ReadOnly {
		t.Fatalf("expected explicit --ro=false to pass ReadOnly=false: %+v", createReqs[1].Existing)
	}
	if createReqs[2].Existing == nil || createReqs[2].Existing.Branch != "" || createReqs[2].Existing.CommitID != "" || createReqs[2].Existing.ReadOnly {
		t.Fatalf("expected omitted --branch/--commit to stay empty and RW: %+v", createReqs[2].Existing)
	}

	code, _, stderr = runCLI(t, []string{"sb", "create", "--volume", "vol-1", "--branch", "main", "--commit", "c-1"}, nil, env)
	if code != ExitUsage || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected ExitUsage for both --branch and --commit, got code=%d stderr=%q", code, stderr)
	}
	code, _, stderr = runCLI(t, []string{"sb", "create", "--image", "alpine", "--commit", "c-1"}, nil, env)
	if code != ExitUsage || !strings.Contains(stderr, "bowl:") {
		t.Fatalf("expected ExitUsage for --image and --commit, got code=%d stderr=%q", code, stderr)
	}
}
