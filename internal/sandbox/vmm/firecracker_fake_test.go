package vmm

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

type recordedAPICall struct {
	Method string          `json:"method"`
	Path   string          `json:"path"`
	Body   json.RawMessage `json:"body"`
}

type testFCBootSource struct {
	KernelImagePath string `json:"kernel_image_path"`
	BootArgs        string `json:"boot_args,omitempty"`
}

type testFCDrive struct {
	DriveID      string `json:"drive_id"`
	Socket       string `json:"socket"`
	IsRootDevice bool   `json:"is_root_device"`
}

type testFCTokenBucket struct {
	Size         int64 `json:"size"`
	OneTimeBurst int64 `json:"one_time_burst,omitempty"`
	RefillTimeMs int64 `json:"refill_time"`
}

type testFCRateLimiter struct {
	Bandwidth *testFCTokenBucket `json:"bandwidth,omitempty"`
	Ops       *testFCTokenBucket `json:"ops,omitempty"`
}

type testFCNetworkInterface struct {
	IfaceID       string             `json:"iface_id"`
	HostDevName   string             `json:"host_dev_name"`
	GuestMAC      string             `json:"guest_mac,omitempty"`
	RxRateLimiter *testFCRateLimiter `json:"rx_rate_limiter,omitempty"`
	TxRateLimiter *testFCRateLimiter `json:"tx_rate_limiter,omitempty"`
}

type testFCVsock struct {
	GuestCID uint32 `json:"guest_cid"`
	UDSPath  string `json:"uds_path"`
}

type testFCAction struct {
	ActionType string `json:"action_type"`
}

func TestFakeFirecrackerProcess(t *testing.T) {
	if os.Getenv("BOWL_FAKE_FIRECRACKER") != "1" && os.Getenv("BOWL_FAKE_JAILER") != "1" {
		return
	}

	var (
		apiSock   string
		chrootDir string
	)
	args := os.Args[1:]
	if os.Getenv("BOWL_FAKE_JAILER") == "1" {
		var jailerArgs []string
		for i, a := range args {
			if a == "--" {
				jailerArgs = args[i+1:]
				break
			}
		}
		if argsPath := os.Getenv("BOWL_FAKE_JAILER_ARGS"); argsPath != "" {
			if raw, err := json.Marshal(jailerArgs); err == nil {
				_ = writeFileAtomic(argsPath, raw)
			}
		}
		var id, execFile, chrootBase string
		for i := 0; i < len(jailerArgs); i++ {
			switch jailerArgs[i] {
			case "--id":
				if i+1 < len(jailerArgs) {
					id = jailerArgs[i+1]
				}
			case "--exec-file":
				if i+1 < len(jailerArgs) {
					execFile = jailerArgs[i+1]
				}
			case "--chroot-base-dir":
				if i+1 < len(jailerArgs) {
					chrootBase = jailerArgs[i+1]
				}
			}
		}
		if id == "" || execFile == "" || chrootBase == "" {
			os.Exit(2)
		}
		chrootDir = filepath.Join(chrootBase, filepath.Base(execFile), id, "root")
		apiSock = filepath.Join(chrootDir, "run", "firecracker.socket")
	} else {
		for i := range args {
			if args[i] == "--api-sock" && i+1 < len(args) {
				apiSock = args[i+1]
			}
		}
		if apiSock == "" {
			os.Exit(2)
		}
	}

	tracePath := os.Getenv("BOWL_FAKE_FC_TRACE")
	failPath := os.Getenv("BOWL_FAKE_FC_FAIL_PATH")

	ln, err := net.Listen("unix", apiSock)
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen api sock: %v\n", err)
		os.Exit(3)
	}
	defer ln.Close()

	baseCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx, stopSignals := signal.NotifyContext(baseCtx, syscall.SIGTERM, syscall.SIGINT)
	defer stopSignals()

	var (
		mu       sync.Mutex
		calls    []recordedAPICall
		vsockLn  net.Listener
		agentSrv *agentproto.Server
	)

	writeTrace := func() {
		if tracePath == "" {
			return
		}
		raw, err := json.Marshal(calls)
		if err == nil {
			_ = writeFileAtomic(tracePath, raw)
		}
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		calls = append(calls, recordedAPICall{
			Method: r.Method,
			Path:   r.URL.Path,
			Body:   body,
		})
		writeTrace()
		mu.Unlock()

		if failPath != "" && r.URL.Path == failPath {
			http.Error(w, "injected api error", http.StatusBadRequest)
			return
		}

		if r.URL.Path == "/vsock" {
			var cfg testFCVsock
			if err := json.Unmarshal(body, &cfg); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			listenPath := cfg.UDSPath
			if chrootDir != "" && strings.HasPrefix(listenPath, "/") {
				listenPath = filepath.Join(chrootDir, strings.TrimPrefix(listenPath, "/"))
			}
			_ = os.Remove(listenPath)
			vln, err := net.Listen("unix", listenPath)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			srv := agentproto.NewServer(agentproto.HandlerFuncs{
				HealthFunc: func(ctx context.Context, req agentproto.HealthRequest) (agentproto.HealthResponse, error) {
					return agentproto.HealthResponse{Ready: true, Version: "fake-fc-agent/1"}, nil
				},
				ExecFunc: func(ctx context.Context, req agentproto.ExecRequest) (agentproto.ExecResponse, error) {
					return agentproto.ExecResponse{ExitCode: 0, Stdout: []byte("fc:" + req.Command)}, nil
				},
				FreezeFunc: func(ctx context.Context, req agentproto.FreezeRequest) (agentproto.FreezeResponse, error) {
					return agentproto.FreezeResponse{Frozen: true, MountPath: req.MountPath}, nil
				},
				ThawFunc: func(ctx context.Context, req agentproto.ThawRequest) (agentproto.ThawResponse, error) {
					return agentproto.ThawResponse{Thawed: true, MountPath: req.MountPath}, nil
				},
			})
			mu.Lock()
			vsockLn = vln
			agentSrv = srv
			mu.Unlock()

			go func() {
				for {
					conn, err := vln.Accept()
					if err != nil {
						return
					}
					go func(c net.Conn) {
						br := bufio.NewReader(c)
						line, err := br.ReadString('\n')
						if err != nil {
							_ = c.Close()
							return
						}
						if !strings.HasPrefix(line, "CONNECT ") {
							_, _ = c.Write([]byte("ERR invalid\n"))
							_ = c.Close()
							return
						}
						_, _ = c.Write([]byte("OK 1073741824\n"))
						_ = srv.ServeConn(ctx, &bufferedConn{Conn: c, r: br})
					}(conn)
				}
			}()
		}
		w.WriteHeader(http.StatusNoContent)
	})

	httpSrv := &http.Server{Handler: mux}
	go func() {
		<-ctx.Done()
		_ = httpSrv.Close()
		mu.Lock()
		if vsockLn != nil {
			_ = vsockLn.Close()
		}
		if agentSrv != nil {
			_ = agentSrv.Close()
		}
		mu.Unlock()
	}()

	_ = httpSrv.Serve(ln)
	os.Exit(0)
}

func writeFileAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return nil
}

type bufferedConn struct {
	net.Conn
	r io.Reader
}

func (b *bufferedConn) Read(p []byte) (int, error) {
	return b.r.Read(p)
}

func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "bowl-fc-*")
	if err != nil {
		t.Fatalf("os.MkdirTemp() err = %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return dir
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func writeFakeBinaryScript(t *testing.T, dir, name string, env map[string]string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable() err = %v", err)
	}
	var sb strings.Builder
	sb.WriteString("#!/bin/sh\n")
	for _, k := range slices.Sorted(maps.Keys(env)) {
		fmt.Fprintf(&sb, "export %s=%s\n", k, shellQuote(env[k]))
	}
	fmt.Fprintf(&sb, "exec %s -test.run=^TestFakeFirecrackerProcess$ -- \"$@\"\n", shellQuote(exe))

	scriptPath := filepath.Join(dir, name)
	if err := os.WriteFile(scriptPath, []byte(sb.String()), 0o755); err != nil {
		t.Fatalf("os.WriteFile(%q) err = %v", scriptPath, err)
	}
	return scriptPath
}

func readAPITrace(t *testing.T, tracePath string) []recordedAPICall {
	t.Helper()
	raw, err := os.ReadFile(tracePath)
	if err != nil {
		t.Fatalf("os.ReadFile(%q) err = %v", tracePath, err)
	}
	var calls []recordedAPICall
	if err := json.Unmarshal(raw, &calls); err != nil {
		t.Fatalf("json.Unmarshal(trace) err = %v", err)
	}
	return calls
}

func newTestAgentClient(t *testing.T, vm VM) *agentproto.Client {
	t.Helper()
	cli := agentproto.NewClient(func(ctx context.Context) (io.ReadWriteCloser, error) {
		return vm.DialGuest(ctx, agentproto.DefaultPort)
	})
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}
