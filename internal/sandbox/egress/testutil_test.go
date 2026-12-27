package egress_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/egress"
)

type fakeResolver struct {
	mu      sync.Mutex
	records map[string][]netip.Addr
	calls   map[string]int
}

func newFakeResolver(records map[string][]string) *fakeResolver {
	parsed := make(map[string][]netip.Addr, len(records))
	for host, ips := range records {
		list := make([]netip.Addr, 0, len(ips))
		for _, ip := range ips {
			list = append(list, netip.MustParseAddr(ip))
		}
		parsed[egress.NormalizeHost(host)] = list
	}
	return &fakeResolver{
		records: parsed,
		calls:   make(map[string]int),
	}
}

func (r *fakeResolver) LookupNetIP(_ context.Context, _, host string) ([]netip.Addr, error) {
	norm := egress.NormalizeHost(host)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls[norm]++
	ips, ok := r.records[norm]
	if !ok {
		return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
	}
	return slices.Clone(ips), nil
}

func (r *fakeResolver) CallCount(host string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls[egress.NormalizeHost(host)]
}

type recordingIsolator struct {
	inner       *egress.LoopbackIsolator
	mu          sync.Mutex
	calls       []string
	activated   map[string]uint16
	activateErr error
}

func newRecordingIsolator(activateErr error) *recordingIsolator {
	return &recordingIsolator{
		inner:       egress.NewLoopbackIsolator(),
		activated:   make(map[string]uint16),
		activateErr: activateErr,
	}
}

func (r *recordingIsolator) Setup(ctx context.Context, sandboxID string) (egress.NetworkAllocation, error) {
	alloc, err := r.inner.Setup(ctx, sandboxID)
	if err == nil {
		r.mu.Lock()
		r.calls = append(r.calls, "setup:"+sandboxID)
		r.mu.Unlock()
	}
	return alloc, err
}

func (r *recordingIsolator) Activate(ctx context.Context, sandboxID string, proxyPort uint16) error {
	r.mu.Lock()
	r.calls = append(r.calls, "activate:"+sandboxID)
	r.activated[sandboxID] = proxyPort
	err := r.activateErr
	r.mu.Unlock()
	if err != nil {
		return err
	}
	return r.inner.Activate(ctx, sandboxID, proxyPort)
}

func (r *recordingIsolator) Teardown(ctx context.Context, sandboxID string) error {
	r.mu.Lock()
	r.calls = append(r.calls, "teardown:"+sandboxID)
	r.mu.Unlock()
	return r.inner.Teardown(ctx, sandboxID)
}

func (r *recordingIsolator) Close() error {
	return r.inner.Close()
}

func (r *recordingIsolator) Calls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls)
}

func (r *recordingIsolator) ActivatedPort(sandboxID string) uint16 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.activated[sandboxID]
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func randomMasterKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, egress.MasterKeySize)
	if _, err := rand.Read(key); err != nil {
		t.Fatalf("generate master key: %v", err)
	}
	return key
}

func serverPort(t *testing.T, rawURL string) int {
	t.Helper()
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatalf("parse url %q: %v", rawURL, err)
	}
	_, portStr, err := net.SplitHostPort(u.Host)
	if err != nil {
		t.Fatalf("split host port %q: %v", u.Host, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("atoi port %q: %v", portStr, err)
	}
	return port
}

func startAcceptLoop(t *testing.T, ln net.Listener) *atomic.Int64 {
	t.Helper()
	var accepted atomic.Int64
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			accepted.Add(1)
			_ = c.Close()
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	return &accepted
}

func newTestManager(t *testing.T, opts egress.ManagerOptions) *egress.Manager {
	t.Helper()
	mgr, err := egress.NewManager(t.Context(), opts)
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	t.Cleanup(func() {
		_ = mgr.Close()
	})
	return mgr
}

func dialConnect(t *testing.T, proxyAddr, targetHostPort string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
	if err != nil {
		t.Fatalf("dial proxy %s: %v", proxyAddr, err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})
	if err := conn.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("SetDeadline: %v", err)
	}
	reqLine := "CONNECT " + targetHostPort + " HTTP/1.1\r\nHost: " + targetHostPort + "\r\n\r\n"
	if _, err := io.WriteString(conn, reqLine); err != nil {
		t.Fatalf("write CONNECT %s: %v", targetHostPort, err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodConnect})
	if err != nil {
		t.Fatalf("read CONNECT response for %s: %v", targetHostPort, err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT %s status = %d, want 200", targetHostPort, resp.StatusCode)
	}
	if err := conn.SetDeadline(time.Time{}); err != nil {
		t.Fatalf("clear deadline: %v", err)
	}
	return conn
}

func newRequest(t *testing.T, method, rawURL string, body io.Reader) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, rawURL, body)
	if err != nil {
		t.Fatalf("NewRequestWithContext(%s, %s): %v", method, rawURL, err)
	}
	return req
}

func isTimeoutError(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) && netErr.Timeout()
}
