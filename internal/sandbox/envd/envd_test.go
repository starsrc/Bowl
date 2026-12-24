package envd

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func encodeConnectFrame(flags byte, v any) []byte {
	payload, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	frame := make([]byte, 5+len(payload))
	frame[0] = flags
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(payload)))
	copy(frame[5:], payload)
	return frame
}

func readAllConnectFrames(t *testing.T, r io.Reader) ([]byte, [][]byte) {
	t.Helper()
	var (
		flagsList []byte
		payloads  [][]byte
	)
	for {
		flags, payload, err := readConnectFrame(r, "")
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("readConnectFrame: %v", err)
		}
		flagsList = append(flagsList, flags)
		payloads = append(payloads, payload)
	}
	return flagsList, payloads
}

func doUnaryRPC(t *testing.T, baseURL, path string, reqBody any, headers map[string]string) (*http.Response, []byte) {
	t.Helper()
	var body io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			t.Fatalf("marshal request: %v", err)
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+path, body)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", connectContentTypeUnary)
	req.Header.Set("Connect-Protocol-Version", "1")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do %s: %v", path, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response %s: %v", path, err)
	}
	return resp, raw
}

func TestHealthAndEnvs(t *testing.T) {
	srv := NewServer(Options{
		BaseEnv: []string{"INITIAL_KEY=v1", "SHARED=from_opts"},
	})
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	resp, err := http.Get(ts.URL + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("GET /health status = %d, want 204", resp.StatusCode)
	}

	postHealth, err := http.Post(ts.URL+"/health", "application/json", nil)
	if err != nil {
		t.Fatalf("POST /health: %v", err)
	}
	postHealth.Body.Close()
	if postHealth.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("POST /health status = %d, want 405", postHealth.StatusCode)
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := range 20 {
			srv.SetBaseEnv([]string{fmt.Sprintf("DYNAMIC=%d", i), "BOWL_ENV=ok"})
		}
	}()
	go func() {
		defer wg.Done()
		for range 20 {
			r, getErr := http.Get(ts.URL + "/envs")
			if getErr != nil {
				t.Errorf("GET /envs: %v", getErr)
				return
			}
			var m map[string]string
			if decErr := json.NewDecoder(r.Body).Decode(&m); decErr != nil {
				t.Errorf("decode /envs: %v", decErr)
			}
			r.Body.Close()
		}
	}()
	wg.Wait()

	srv.SetBaseEnv([]string{"BOWL_FINAL=yes", "HTTP_PROXY=http://127.0.0.1:8080"})
	envResp, err := http.Get(ts.URL + "/envs")
	if err != nil {
		t.Fatalf("GET /envs: %v", err)
	}
	defer envResp.Body.Close()
	if envResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /envs status = %d, want 200", envResp.StatusCode)
	}
	var envs map[string]string
	if err := json.NewDecoder(envResp.Body).Decode(&envs); err != nil {
		t.Fatalf("decode envs: %v", err)
	}
	if envs["BOWL_FINAL"] != "yes" || envs["HTTP_PROXY"] != "http://127.0.0.1:8080" {
		t.Fatalf("unexpected envs: %v", envs)
	}
}

func TestFilesUploadDownload(t *testing.T) {
	tmp := t.TempDir()
	srv := NewServer(Options{DefaultWorkDir: tmp})
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	nestedPath := filepath.Join(tmp, "a", "b", "hello.txt")
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/files?path="+nestedPath, strings.NewReader("hello raw bytes"))
	if err != nil {
		t.Fatalf("new octet-stream request: %v", err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("POST /files octet-stream: %v", err)
	}
	var entries []uploadedFileEntry
	if err := json.NewDecoder(resp.Body).Decode(&entries); err != nil {
		t.Fatalf("decode upload response: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(entries) != 1 || entries[0].Path != nestedPath || entries[0].Name != "hello.txt" || entries[0].Type != "file" {
		t.Fatalf("unexpected upload response status=%d entries=%+v", resp.StatusCode, entries)
	}

	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	_, _ = gw.Write([]byte("compressed payload 12345"))
	_ = gw.Close()
	gzPath := filepath.Join(tmp, "gz", "data.bin")
	gzReq, err := http.NewRequest(http.MethodPost, ts.URL+"/files?path="+gzPath, &gzBuf)
	if err != nil {
		t.Fatalf("new gzip upload request: %v", err)
	}
	gzReq.Header.Set("Content-Type", "application/octet-stream")
	gzReq.Header.Set("Content-Encoding", "gzip")
	gzResp, err := http.DefaultClient.Do(gzReq)
	if err != nil {
		t.Fatalf("POST /files gzip: %v", err)
	}
	gzResp.Body.Close()
	if gzResp.StatusCode != http.StatusOK {
		t.Fatalf("POST /files gzip status = %d, want 200", gzResp.StatusCode)
	}

	var mpBuf bytes.Buffer
	mw := multipart.NewWriter(&mpBuf)
	mpPath1 := filepath.Join(tmp, "batch", "one.txt")
	mpPath2 := filepath.Join(tmp, "batch", "sub", "two.txt")
	p1, err := mw.CreateFormFile("file", mpPath1)
	if err != nil {
		t.Fatalf("create part 1: %v", err)
	}
	_, _ = p1.Write([]byte("content one"))
	p2, err := mw.CreateFormFile("file", mpPath2)
	if err != nil {
		t.Fatalf("create part 2: %v", err)
	}
	_, _ = p2.Write([]byte("content two"))
	_ = mw.Close()

	mpReq, err := http.NewRequest(http.MethodPost, ts.URL+"/files", &mpBuf)
	if err != nil {
		t.Fatalf("new multipart request: %v", err)
	}
	mpReq.Header.Set("Content-Type", mw.FormDataContentType())
	mpResp, err := http.DefaultClient.Do(mpReq)
	if err != nil {
		t.Fatalf("POST /files multipart: %v", err)
	}
	var mpEntries []uploadedFileEntry
	if err := json.NewDecoder(mpResp.Body).Decode(&mpEntries); err != nil {
		t.Fatalf("decode multipart entries: %v", err)
	}
	mpResp.Body.Close()
	if mpResp.StatusCode != http.StatusOK || len(mpEntries) != 2 || mpEntries[0].Path != mpPath1 || mpEntries[1].Path != mpPath2 {
		t.Fatalf("unexpected multipart status=%d entries=%+v", mpResp.StatusCode, mpEntries)
	}

	getResp, err := http.Get(ts.URL + "/files?path=" + gzPath)
	if err != nil {
		t.Fatalf("GET /files: %v", err)
	}
	gotRaw, _ := io.ReadAll(getResp.Body)
	getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK || string(gotRaw) != "compressed payload 12345" {
		t.Fatalf("GET /files status=%d body=%q", getResp.StatusCode, string(gotRaw))
	}

	getGzReq, err := http.NewRequest(http.MethodGet, ts.URL+"/files?path="+mpPath2, nil)
	if err != nil {
		t.Fatalf("new GET gzip request: %v", err)
	}
	getGzReq.Header.Set("Accept-Encoding", "gzip")
	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	getGzResp, err := client.Do(getGzReq)
	if err != nil {
		t.Fatalf("GET /files gzip: %v", err)
	}
	defer getGzResp.Body.Close()
	if getGzResp.Header.Get("Content-Encoding") != "gzip" {
		t.Fatalf("expected Content-Encoding: gzip, got %q", getGzResp.Header.Get("Content-Encoding"))
	}
	gr, err := gzip.NewReader(getGzResp.Body)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	defer gr.Close()
	decompressed, err := io.ReadAll(gr)
	if err != nil {
		t.Fatalf("read gzip body: %v", err)
	}
	if string(decompressed) != "content two" {
		t.Fatalf("decompressed = %q, want %q", string(decompressed), "content two")
	}

	missingResp, err := http.Get(ts.URL + "/files?path=" + filepath.Join(tmp, "does-not-exist"))
	if err != nil {
		t.Fatalf("GET missing file: %v", err)
	}
	missingResp.Body.Close()
	if missingResp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing file status = %d, want 404", missingResp.StatusCode)
	}
}

func TestVerifyFileSignature(t *testing.T) {
	now := time.Unix(1700000000, 0)
	token := "secret-envd-token"
	path := "/workspace/app.py"
	user := "user"

	sign := func(raw string) string {
		sum := sha256.Sum256([]byte(raw))
		return "v1_" + base64.RawStdEncoding.EncodeToString(sum[:])
	}

	sigNoExp := sign(fmt.Sprintf("%s:read:%s:%s", path, user, token))
	if !VerifyFileSignature(token, path, "read", user, sigNoExp, "", now) {
		t.Fatalf("expected valid signature without expiration")
	}
	if VerifyFileSignature(token, path, "write", user, sigNoExp, "", now) {
		t.Fatalf("expected mismatch for wrong operation")
	}
	if VerifyFileSignature("wrong", path, "read", user, sigNoExp, "", now) {
		t.Fatalf("expected mismatch for wrong token")
	}

	futureExp := fmt.Sprintf("%d", now.Unix()+60)
	sigWithExp := sign(fmt.Sprintf("%s:write:%s:%s:%s", path, user, token, futureExp))
	if !VerifyFileSignature(token, path, "write", user, sigWithExp, futureExp, now) {
		t.Fatalf("expected valid signature with future expiration")
	}

	pastExp := fmt.Sprintf("%d", now.Unix()-1)
	sigExpired := sign(fmt.Sprintf("%s:write:%s:%s:%s", path, user, token, pastExp))
	if VerifyFileSignature(token, path, "write", user, sigExpired, pastExp, now) {
		t.Fatalf("expected expired signature to fail")
	}
	if VerifyFileSignature(token, path, "read", user, sigNoExp, "not-a-number", now) {
		t.Fatalf("expected invalid expiration string to fail")
	}
	if VerifyFileSignature("", path, "read", user, sigNoExp, "", now) {
		t.Fatalf("expected empty token to fail")
	}
}

func TestBasicAuthAndKeepaliveHeaders(t *testing.T) {
	srv := NewServer(Options{
		DefaultUser:       "defaultuser",
		KeepaliveInterval: 10 * time.Second,
	})
	defer srv.Close()

	req := httptest.NewRequest(http.MethodPost, "/filesystem.Filesystem/Stat", nil)
	req.Header.Set("Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte("alice:")))
	req.Header.Set("Keepalive-Ping-Interval", "7")

	if got := srv.requestUser(req); got != "alice" {
		t.Fatalf("requestUser = %q, want alice", got)
	}
	if got := srv.parseKeepaliveInterval(req); got != 7*time.Second {
		t.Fatalf("parseKeepaliveInterval = %v, want 7s", got)
	}

	reqDefault := httptest.NewRequest(http.MethodPost, "/filesystem.Filesystem/Stat", nil)
	reqDefault.Header.Set("Keepalive-Ping-Interval", "bad")
	if got := srv.requestUser(reqDefault); got != "defaultuser" {
		t.Fatalf("default requestUser = %q, want defaultuser", got)
	}
	if got := srv.parseKeepaliveInterval(reqDefault); got != 10*time.Second {
		t.Fatalf("default keepalive = %v, want 10s", got)
	}
}

func TestConnectRPCUnimplementedAndInvalidJSON(t *testing.T) {
	srv := NewServer(Options{})
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	resp, raw := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/NoSuchMethod", map[string]any{}, nil)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("status = %d, want 501, body=%s", resp.StatusCode, string(raw))
	}
	var ce ConnectError
	if err := json.Unmarshal(raw, &ce); err != nil || ce.Code != CodeUnimplemented {
		t.Fatalf("unexpected connect error: %s", string(raw))
	}

	req, _ := http.NewRequest(http.MethodPost, ts.URL+"/filesystem.Filesystem/Stat", strings.NewReader("{bad"))
	req.Header.Set("Content-Type", connectContentTypeUnary)
	badResp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do bad json: %v", err)
	}
	defer badResp.Body.Close()
	if badResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad json status = %d, want 400", badResp.StatusCode)
	}
}

func TestFilesystemRPCs(t *testing.T) {
	tmp := t.TempDir()
	srv := NewServer(Options{DefaultWorkDir: tmp})
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	subDir := filepath.Join(tmp, "proj", "src")
	resp, raw := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/MakeDir", map[string]any{"path": subDir}, nil)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("MakeDir status=%d body=%s", resp.StatusCode, string(raw))
	}
	var mkResp makeDirResponse
	if err := json.Unmarshal(raw, &mkResp); err != nil {
		t.Fatalf("unmarshal MakeDir: %v", err)
	}
	if mkResp.Entry.Type != fileTypeDirectory || mkResp.Entry.Name != "src" || mkResp.Entry.Path != subDir || mkResp.Entry.ModifiedTime == "" {
		t.Fatalf("unexpected MakeDir entry: %+v", mkResp.Entry)
	}
	if _, err := time.Parse(time.RFC3339Nano, mkResp.Entry.ModifiedTime); err != nil {
		t.Fatalf("invalid modifiedTime %q: %v", mkResp.Entry.ModifiedTime, err)
	}

	dupResp, dupRaw := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/MakeDir", map[string]any{"path": subDir}, nil)
	if dupResp.StatusCode != http.StatusConflict {
		t.Fatalf("duplicate MakeDir status=%d body=%s", dupResp.StatusCode, string(dupRaw))
	}
	var dupErr ConnectError
	_ = json.Unmarshal(dupRaw, &dupErr)
	if dupErr.Code != CodeAlreadyExists {
		t.Fatalf("duplicate MakeDir code=%q, want already_exists", dupErr.Code)
	}

	filePath := filepath.Join(subDir, "main.go")
	if err := os.WriteFile(filePath, []byte("package main\n"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}
	linkPath := filepath.Join(subDir, "main_link.go")
	if err := os.Symlink(filePath, linkPath); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	brokenLink := filepath.Join(subDir, "broken_link")
	if err := os.Symlink(filepath.Join(subDir, "nope"), brokenLink); err != nil {
		t.Fatalf("broken symlink: %v", err)
	}

	statResp, statRaw := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/Stat", map[string]any{"path": filePath}, nil)
	if statResp.StatusCode != http.StatusOK {
		t.Fatalf("Stat file status=%d body=%s", statResp.StatusCode, string(statRaw))
	}
	var st statResponse
	_ = json.Unmarshal(statRaw, &st)
	if st.Entry.Type != fileTypeFile || st.Entry.Size != int64(len("package main\n")) || st.Entry.Permissions != "rw-r--r--" || st.Entry.IsSymlink {
		t.Fatalf("unexpected file stat: %+v", st.Entry)
	}

	_, linkRaw := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/Stat", map[string]any{"path": linkPath}, nil)
	var linkSt statResponse
	_ = json.Unmarshal(linkRaw, &linkSt)
	if !linkSt.Entry.IsSymlink || linkSt.Entry.SymlinkTarget == nil || *linkSt.Entry.SymlinkTarget != filePath || linkSt.Entry.Type != fileTypeFile {
		t.Fatalf("unexpected symlink stat: %+v", linkSt.Entry)
	}

	_, brokenRaw := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/Stat", map[string]any{"path": brokenLink}, nil)
	var brokenSt statResponse
	_ = json.Unmarshal(brokenRaw, &brokenSt)
	if !brokenSt.Entry.IsSymlink || brokenSt.Entry.Type != fileTypeSymlink {
		t.Fatalf("unexpected broken symlink stat: %+v", brokenSt.Entry)
	}

	missResp, missRaw := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/Stat", map[string]any{"path": filepath.Join(tmp, "missing")}, nil)
	if missResp.StatusCode != http.StatusNotFound {
		t.Fatalf("missing Stat status=%d body=%s", missResp.StatusCode, string(missRaw))
	}
	var missErr ConnectError
	_ = json.Unmarshal(missRaw, &missErr)
	if missErr.Code != CodeNotFound {
		t.Fatalf("missing Stat code=%q, want not_found", missErr.Code)
	}

	_, list1Raw := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/ListDir", map[string]any{"path": filepath.Join(tmp, "proj")}, nil)
	var list1 listDirResponse
	_ = json.Unmarshal(list1Raw, &list1)
	if len(list1.Entries) != 1 || list1.Entries[0].Name != "src" {
		t.Fatalf("ListDir depth=1 unexpected: %+v", list1.Entries)
	}

	_, list2Raw := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/ListDir", map[string]any{"path": filepath.Join(tmp, "proj"), "depth": 2}, nil)
	var list2 listDirResponse
	_ = json.Unmarshal(list2Raw, &list2)
	if len(list2.Entries) != 4 {
		t.Fatalf("ListDir depth=2 len=%d, want 4: %+v", len(list2.Entries), list2.Entries)
	}

	movedPath := filepath.Join(tmp, "moved", "renamed.go")
	mvResp, mvRaw := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/Move", map[string]any{
		"source":      filePath,
		"destination": movedPath,
	}, nil)
	if mvResp.StatusCode != http.StatusOK {
		t.Fatalf("Move status=%d body=%s", mvResp.StatusCode, string(mvRaw))
	}
	var mv moveResponse
	_ = json.Unmarshal(mvRaw, &mv)
	if mv.Entry.Path != movedPath || mv.Entry.Name != "renamed.go" {
		t.Fatalf("unexpected Move entry: %+v", mv.Entry)
	}

	rmResp, rmRaw := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/Remove", map[string]any{"path": filepath.Join(tmp, "proj")}, nil)
	if rmResp.StatusCode != http.StatusOK {
		t.Fatalf("Remove status=%d body=%s", rmResp.StatusCode, string(rmRaw))
	}
	afterRmResp, _ := doUnaryRPC(t, ts.URL, "/filesystem.Filesystem/Stat", map[string]any{"path": filepath.Join(tmp, "proj")}, nil)
	if afterRmResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected removed dir to be not_found, got %d", afterRmResp.StatusCode)
	}
}

func TestFilesystemWatchDir(t *testing.T) {
	tmp := t.TempDir()
	srv := NewServer(Options{
		DefaultWorkDir:    tmp,
		KeepaliveInterval: 80 * time.Millisecond,
	})
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	body := encodeConnectFrame(connectFlagData, map[string]any{
		"path":         tmp,
		"recursive":    true,
		"includeEntry": true,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/filesystem.Filesystem/WatchDir", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new WatchDir req: %v", err)
	}
	req.Header.Set("Content-Type", connectContentTypeStream)
	req.Header.Set("Connect-Protocol-Version", "1")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do WatchDir: %v", err)
	}
	defer resp.Body.Close()

	flags, payload, err := readConnectFrame(resp.Body, "")
	if err != nil {
		t.Fatalf("read first WatchDir frame: %v", err)
	}
	if flags != connectFlagData {
		t.Fatalf("first WatchDir flags=%d, want 0", flags)
	}
	var first watchDirResponse
	if err := json.Unmarshal(payload, &first); err != nil {
		t.Fatalf("unmarshal first WatchDir frame: %v", err)
	}
	if first.Start == nil {
		t.Fatalf("expected start event as first frame, got %s", string(payload))
	}

	targetFile := filepath.Join(tmp, "watched.txt")
	if err := os.WriteFile(targetFile, []byte("abc"), 0o644); err != nil {
		t.Fatalf("create watched file: %v", err)
	}

	var sawCreate, sawKeepalive bool
	for !(sawCreate && sawKeepalive) {
		f, p, readErr := readConnectFrame(resp.Body, "")
		if readErr != nil {
			t.Fatalf("read WatchDir stream: %v (sawCreate=%v sawKeepalive=%v)", readErr, sawCreate, sawKeepalive)
		}
		if f == connectFlagEndStream {
			t.Fatalf("unexpected early end stream: %s", string(p))
		}
		var ev watchDirResponse
		if err := json.Unmarshal(p, &ev); err != nil {
			t.Fatalf("unmarshal WatchDir event: %v", err)
		}
		if ev.Keepalive != nil {
			sawKeepalive = true
		}
		if ev.Filesystem != nil && ev.Filesystem.Name == "watched.txt" && ev.Filesystem.Type == eventTypeCreate {
			sawCreate = true
			if ev.Filesystem.Entry == nil || ev.Filesystem.Entry.Name != "watched.txt" {
				t.Fatalf("expected includeEntry populated, got %+v", ev.Filesystem)
			}
		}
	}
	cancel()
}

func TestProcessStartStdoutStderrEnvAndExitCode(t *testing.T) {
	srv := NewServer(Options{
		BaseEnv: []string{"BASE_VAR=from_base", "OVERRIDE_ME=base"},
	})
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	body := encodeConnectFrame(connectFlagData, map[string]any{
		"process": map[string]any{
			"cmd":  "/bin/sh",
			"args": []string{"-c", "printf 'out:%s:%s' \"$BASE_VAR\" \"$OVERRIDE_ME\"; printf 'err-msg' >&2; exit 7"},
			"envs": map[string]string{"OVERRIDE_ME": "per_cmd"},
		},
	})
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/process.Process/Start", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new Start req: %v", err)
	}
	req.Header.Set("Content-Type", connectContentTypeStream)
	req.Header.Set("Connect-Protocol-Version", "1")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do Start: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK || !isConnectStreamContentType(resp.Header.Get("Content-Type")) {
		t.Fatalf("unexpected status=%d ct=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}

	flagsList, payloads := readAllConnectFrames(t, resp.Body)
	if len(payloads) < 3 {
		t.Fatalf("expected at least 3 frames, got %d", len(payloads))
	}
	if flagsList[len(flagsList)-1] != connectFlagEndStream {
		t.Fatalf("last frame flags = %d, want end stream", flagsList[len(flagsList)-1])
	}

	var first processEventEnvelope
	if err := json.Unmarshal(payloads[0], &first); err != nil {
		t.Fatalf("unmarshal start frame: %v", err)
	}
	if first.Event.Start == nil || first.Event.Start.PID == 0 {
		t.Fatalf("first frame must be event.start with pid > 0, got %s", string(payloads[0]))
	}

	var stdoutBuf, stderrBuf bytes.Buffer
	var endEv *ProcessEndEvent
	for i := 1; i < len(payloads)-1; i++ {
		var env processEventEnvelope
		if err := json.Unmarshal(payloads[i], &env); err != nil {
			t.Fatalf("unmarshal frame %d: %v", i, err)
		}
		if env.Event.Data != nil {
			stdoutBuf.Write(env.Event.Data.Stdout)
			stderrBuf.Write(env.Event.Data.Stderr)
		}
		if env.Event.End != nil {
			endEv = env.Event.End
		}
	}

	if stdoutBuf.String() != "out:from_base:per_cmd" {
		t.Fatalf("stdout = %q, want %q", stdoutBuf.String(), "out:from_base:per_cmd")
	}
	if stderrBuf.String() != "err-msg" {
		t.Fatalf("stderr = %q, want %q", stderrBuf.String(), "err-msg")
	}
	if endEv == nil || endEv.ExitCode != 7 || !endEv.Exited {
		t.Fatalf("unexpected end event: %+v", endEv)
	}
}

func TestProcessSendInputStreamInputCloseStdinAndList(t *testing.T) {
	srv := NewServer(Options{})
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	tag := "cat-proc"
	startBody := encodeConnectFrame(connectFlagData, map[string]any{
		"process": map[string]any{
			"cmd": "/bin/cat",
		},
		"tag":   tag,
		"stdin": true,
	})
	req, err := http.NewRequest(http.MethodPost, ts.URL+"/process.Process/Start", bytes.NewReader(startBody))
	if err != nil {
		t.Fatalf("new Start req: %v", err)
	}
	req.Header.Set("Content-Type", connectContentTypeStream)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do Start: %v", err)
	}
	defer resp.Body.Close()

	_, firstPayload, err := readConnectFrame(resp.Body, "")
	if err != nil {
		t.Fatalf("read start frame: %v", err)
	}
	var startEnv processEventEnvelope
	_ = json.Unmarshal(firstPayload, &startEnv)
	if startEnv.Event.Start == nil || startEnv.Event.Start.PID == 0 {
		t.Fatalf("expected start pid, got %s", string(firstPayload))
	}
	pid := startEnv.Event.Start.PID

	listResp, listRaw := doUnaryRPC(t, ts.URL, "/process.Process/List", map[string]any{}, nil)
	if listResp.StatusCode != http.StatusOK {
		t.Fatalf("List status=%d body=%s", listResp.StatusCode, string(listRaw))
	}
	var listed listProcessesResponse
	_ = json.Unmarshal(listRaw, &listed)
	if len(listed.Processes) != 1 || listed.Processes[0].PID != pid || listed.Processes[0].Tag == nil || *listed.Processes[0].Tag != tag {
		t.Fatalf("unexpected List response: %+v", listed.Processes)
	}

	sendResp, sendRaw := doUnaryRPC(t, ts.URL, "/process.Process/SendInput", map[string]any{
		"process": map[string]any{"tag": tag},
		"input":   map[string]any{"stdin": []byte("hello ")},
	}, nil)
	if sendResp.StatusCode != http.StatusOK {
		t.Fatalf("SendInput status=%d body=%s", sendResp.StatusCode, string(sendRaw))
	}

	var streamReqBuf bytes.Buffer
	streamReqBuf.Write(encodeConnectFrame(connectFlagData, map[string]any{
		"start": map[string]any{"process": map[string]any{"pid": pid}},
	}))
	streamReqBuf.Write(encodeConnectFrame(connectFlagData, map[string]any{
		"keepalive": map[string]any{},
	}))
	streamReqBuf.Write(encodeConnectFrame(connectFlagData, map[string]any{
		"data": map[string]any{"input": map[string]any{"stdin": []byte("streamed\n")}},
	}))
	streamReq, err := http.NewRequest(http.MethodPost, ts.URL+"/process.Process/StreamInput", &streamReqBuf)
	if err != nil {
		t.Fatalf("new StreamInput req: %v", err)
	}
	streamReq.Header.Set("Content-Type", connectContentTypeStream)
	streamResp, err := http.DefaultClient.Do(streamReq)
	if err != nil {
		t.Fatalf("do StreamInput: %v", err)
	}
	streamFlags, _ := readAllConnectFrames(t, streamResp.Body)
	streamResp.Body.Close()
	if streamResp.StatusCode != http.StatusOK || len(streamFlags) != 2 || streamFlags[1] != connectFlagEndStream {
		t.Fatalf("unexpected StreamInput status=%d flags=%v", streamResp.StatusCode, streamFlags)
	}

	closeResp, closeRaw := doUnaryRPC(t, ts.URL, "/process.Process/CloseStdin", map[string]any{
		"process": map[string]any{"pid": pid},
	}, nil)
	if closeResp.StatusCode != http.StatusOK {
		t.Fatalf("CloseStdin status=%d body=%s", closeResp.StatusCode, string(closeRaw))
	}

	var out bytes.Buffer
	var endEv *ProcessEndEvent
	flagsList, payloads := readAllConnectFrames(t, resp.Body)
	for i, p := range payloads {
		if flagsList[i] == connectFlagEndStream {
			continue
		}
		var env processEventEnvelope
		_ = json.Unmarshal(p, &env)
		if env.Event.Data != nil {
			out.Write(env.Event.Data.Stdout)
		}
		if env.Event.End != nil {
			endEv = env.Event.End
		}
	}
	if out.String() != "hello streamed\n" {
		t.Fatalf("cat stdout = %q, want %q", out.String(), "hello streamed\n")
	}
	if endEv == nil || endEv.ExitCode != 0 || !endEv.Exited {
		t.Fatalf("unexpected cat end event: %+v", endEv)
	}
}

func TestProcessConnectKeepaliveAndSendSignal(t *testing.T) {
	srv := NewServer(Options{KeepaliveInterval: 60 * time.Millisecond})
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	tag := "sleeper"
	startBody := encodeConnectFrame(connectFlagData, map[string]any{
		"process": map[string]any{
			"cmd":  "/bin/sh",
			"args": []string{"-c", "sleep 30"},
		},
		"tag": tag,
	})
	startReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/process.Process/Start", bytes.NewReader(startBody))
	startReq.Header.Set("Content-Type", connectContentTypeStream)
	startResp, err := http.DefaultClient.Do(startReq)
	if err != nil {
		t.Fatalf("do Start: %v", err)
	}
	defer startResp.Body.Close()

	_, startPayload, err := readConnectFrame(startResp.Body, "")
	if err != nil {
		t.Fatalf("read start frame: %v", err)
	}
	var startEnv processEventEnvelope
	_ = json.Unmarshal(startPayload, &startEnv)
	pid := startEnv.Event.Start.PID
	if pid == 0 {
		t.Fatalf("expected non-zero pid")
	}

	connBody := encodeConnectFrame(connectFlagData, map[string]any{
		"process": map[string]any{"tag": tag},
	})
	connReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/process.Process/Connect", bytes.NewReader(connBody))
	connReq.Header.Set("Content-Type", connectContentTypeStream)
	connResp, err := http.DefaultClient.Do(connReq)
	if err != nil {
		t.Fatalf("do Connect: %v", err)
	}
	defer connResp.Body.Close()

	_, connFirst, err := readConnectFrame(connResp.Body, "")
	if err != nil {
		t.Fatalf("read Connect first frame: %v", err)
	}
	var connStartEnv processEventEnvelope
	_ = json.Unmarshal(connFirst, &connStartEnv)
	if connStartEnv.Event.Start == nil || connStartEnv.Event.Start.PID != pid {
		t.Fatalf("Connect first frame = %s, want pid %d", string(connFirst), pid)
	}

	var sawKeepalive bool
	for !sawKeepalive {
		_, p, rErr := readConnectFrame(connResp.Body, "")
		if rErr != nil {
			t.Fatalf("waiting for keepalive: %v", rErr)
		}
		var env processEventEnvelope
		_ = json.Unmarshal(p, &env)
		if env.Event.Keepalive != nil {
			sawKeepalive = true
		}
	}

	sigResp, sigRaw := doUnaryRPC(t, ts.URL, "/process.Process/SendSignal", map[string]any{
		"process": map[string]any{"pid": pid},
		"signal":  "SIGNAL_SIGKILL",
	}, nil)
	if sigResp.StatusCode != http.StatusOK {
		t.Fatalf("SendSignal status=%d body=%s", sigResp.StatusCode, string(sigRaw))
	}

	checkEnd := func(name string, r io.Reader) {
		flagsList, payloads := readAllConnectFrames(t, r)
		var gotEnd *ProcessEndEvent
		for i, p := range payloads {
			if flagsList[i] == connectFlagEndStream {
				continue
			}
			var env processEventEnvelope
			_ = json.Unmarshal(p, &env)
			if env.Event.End != nil {
				gotEnd = env.Event.End
			}
		}
		if gotEnd == nil || gotEnd.Exited {
			t.Fatalf("%s expected signaled end event, got %+v", name, gotEnd)
		}
	}
	checkEnd("Start", startResp.Body)
	checkEnd("Connect", connResp.Body)

	notFoundResp, notFoundRaw := doUnaryRPC(t, ts.URL, "/process.Process/SendSignal", map[string]any{
		"process": map[string]any{"pid": pid},
		"signal":  9,
	}, nil)
	if notFoundResp.StatusCode != http.StatusNotFound {
		t.Fatalf("SendSignal after exit status=%d body=%s", notFoundResp.StatusCode, string(notFoundRaw))
	}
}

func TestProcessEdgeCases(t *testing.T) {
	srv := NewServer(Options{})
	defer srv.Close()
	ts := httptest.NewServer(srv)
	defer ts.Close()

	connBody := encodeConnectFrame(connectFlagData, map[string]any{
		"process": map[string]any{"pid": 999999},
	})
	connReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/process.Process/Connect", bytes.NewReader(connBody))
	connReq.Header.Set("Content-Type", connectContentTypeStream)
	connResp, err := http.DefaultClient.Do(connReq)
	if err != nil {
		t.Fatalf("Connect missing: %v", err)
	}
	flagsList, payloads := readAllConnectFrames(t, connResp.Body)
	connResp.Body.Close()
	if len(flagsList) != 1 || flagsList[0] != connectFlagEndStream {
		t.Fatalf("expected single end-stream error frame, got flags=%v", flagsList)
	}
	var endPayload connectEndStreamPayload
	if err := json.Unmarshal(payloads[0], &endPayload); err != nil || endPayload.Error == nil || endPayload.Error.Code != CodeNotFound {
		t.Fatalf("expected not_found error in end frame, got %s", string(payloads[0]))
	}

	updResp, updRaw := doUnaryRPC(t, ts.URL, "/process.Process/Update", map[string]any{
		"process": map[string]any{"pid": 999999},
		"pty":     map[string]any{"size": map[string]any{"cols": 100, "rows": 40}},
	}, nil)
	if updResp.StatusCode != http.StatusNotFound {
		t.Fatalf("Update missing status=%d body=%s", updResp.StatusCode, string(updRaw))
	}

	startBody := encodeConnectFrame(connectFlagData, map[string]any{
		"process": map[string]any{"cmd": "/bin/sh", "args": []string{"-c", "sleep 10"}},
		"tag":     "dup-tag",
	})
	startReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/process.Process/Start", bytes.NewReader(startBody))
	startReq.Header.Set("Content-Type", connectContentTypeStream)
	startResp, err := http.DefaultClient.Do(startReq)
	if err != nil {
		t.Fatalf("Start first: %v", err)
	}
	defer startResp.Body.Close()
	_, firstPayload, err := readConnectFrame(startResp.Body, "")
	if err != nil {
		t.Fatalf("read start frame: %v", err)
	}
	var startEnv processEventEnvelope
	_ = json.Unmarshal(firstPayload, &startEnv)
	pid := startEnv.Event.Start.PID

	updNonPTY, updNonPTYRaw := doUnaryRPC(t, ts.URL, "/process.Process/Update", map[string]any{
		"process": map[string]any{"pid": pid},
		"pty":     map[string]any{"size": map[string]any{"cols": 100, "rows": 40}},
	}, nil)
	if updNonPTY.StatusCode != http.StatusBadRequest {
		t.Fatalf("Update non-pty status=%d body=%s", updNonPTY.StatusCode, string(updNonPTYRaw))
	}

	dupReq, _ := http.NewRequest(http.MethodPost, ts.URL+"/process.Process/Start", bytes.NewReader(startBody))
	dupReq.Header.Set("Content-Type", connectContentTypeStream)
	dupResp, err := http.DefaultClient.Do(dupReq)
	if err != nil {
		t.Fatalf("Start dup: %v", err)
	}
	dupFlags, dupPayloads := readAllConnectFrames(t, dupResp.Body)
	dupResp.Body.Close()
	var dupEnd connectEndStreamPayload
	_ = json.Unmarshal(dupPayloads[len(dupPayloads)-1], &dupEnd)
	if dupFlags[len(dupFlags)-1] != connectFlagEndStream || dupEnd.Error == nil || dupEnd.Error.Code != CodeAlreadyExists {
		t.Fatalf("expected already_exists on dup tag, got %s", string(dupPayloads[len(dupPayloads)-1]))
	}

	_, _ = doUnaryRPC(t, ts.URL, "/process.Process/SendSignal", map[string]any{
		"process": map[string]any{"pid": pid},
		"signal":  "SIGNAL_SIGTERM",
	}, nil)
}
