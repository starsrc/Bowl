package sshgw_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/sshgw"
	"golang.org/x/crypto/ssh"
)

type stubBackend struct {
	sandboxID   string
	token       string
	pubKey      ssh.PublicKey
	agentClient *agentproto.Client
}

func (b *stubBackend) AuthorizeSSHPublicKey(sandboxID string, key ssh.PublicKey) bool {
	return sandboxID == b.sandboxID && b.pubKey != nil && bytes.Equal(key.Marshal(), b.pubKey.Marshal())
}

func (b *stubBackend) AuthorizeSSHToken(sandboxID, token string) bool {
	return sandboxID == b.sandboxID && token == b.token
}

func (b *stubBackend) AgentClient(sandboxID string) (*agentproto.Client, error) {
	if sandboxID != b.sandboxID {
		return nil, os.ErrNotExist
	}
	return b.agentClient, nil
}

func TestGatewayAuthUserParsingAndPersistentHostKey(t *testing.T) {
	var gotReq agentproto.SessionRequest
	mux := http.NewServeMux()
	mux.HandleFunc("POST /ssh/session", func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		conn, rw, err := http.NewResponseController(w).Hijack()
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		defer conn.Close()
		_, _ = rw.WriteString("HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: " + agentproto.StreamUpgradeProtocol + "\r\n\r\n")
		_ = rw.Flush()
		_ = agentproto.WriteFrame(conn, agentproto.FrameStdout, []byte("user="+gotReq.User))
		_ = agentproto.WriteFrame(conn, agentproto.FrameExit, agentproto.EncodeExit(0))
	})

	agentLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent: %v", err)
	}
	agentSrv := &http.Server{Handler: mux}
	go func() { _ = agentSrv.Serve(agentLn) }()
	t.Cleanup(func() { _ = agentSrv.Close() })

	dialer := &net.Dialer{}
	agentClient := agentproto.NewClientWithDialer(func(ctx context.Context) (net.Conn, error) {
		return dialer.DialContext(ctx, "tcp", agentLn.Addr().String())
	})
	t.Cleanup(func() { _ = agentClient.Close() })

	_, priv1, _ := ed25519.GenerateKey(rand.Reader)
	signer1, _ := ssh.NewSignerFromKey(priv1)
	_, priv2, _ := ed25519.GenerateKey(rand.Reader)
	signer2, _ := ssh.NewSignerFromKey(priv2)

	backend := &stubBackend{
		sandboxID:   "sb-abc",
		token:       "tok-123",
		pubKey:      signer1.PublicKey(),
		agentClient: agentClient,
	}

	hostKeyPath := filepath.Join(t.TempDir(), "ssh_host_ed25519_key")
	var hostFP1, hostFP2 string
	for i, dst := range []*string{&hostFP1, &hostFP2} {
		srv, err := sshgw.New(sshgw.Options{
			Backend:     backend,
			HostKeyPath: hostKeyPath,
			Logger:      slog.New(slog.DiscardHandler),
		})
		if err != nil {
			t.Fatalf("New #%d: %v", i, err)
		}
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen #%d: %v", i, err)
		}
		go func() { _ = srv.Serve(ln) }()

		cli, err := ssh.Dial("tcp", ln.Addr().String(), &ssh.ClientConfig{
			User: "alice+sb-abc",
			Auth: []ssh.AuthMethod{ssh.PublicKeys(signer1)},
			HostKeyCallback: func(_ string, _ net.Addr, key ssh.PublicKey) error {
				*dst = ssh.FingerprintSHA256(key)
				return nil
			},
			Timeout: 5 * time.Second,
		})
		if err != nil {
			t.Fatalf("Dial #%d: %v", i, err)
		}
		if i == 0 {
			sess, err := cli.NewSession()
			if err != nil {
				t.Fatalf("NewSession: %v", err)
			}
			out, err := sess.Output("whoami")
			_ = sess.Close()
			if err != nil || string(out) != "user=alice" || gotReq.User != "alice" {
				t.Fatalf("Output=%q req.User=%q err=%v", string(out), gotReq.User, err)
			}
			if _, err := ssh.Dial("tcp", ln.Addr().String(), &ssh.ClientConfig{
				User:            "sb-abc",
				Auth:            []ssh.AuthMethod{ssh.PublicKeys(signer2), ssh.Password("wrong-tok")},
				HostKeyCallback: ssh.InsecureIgnoreHostKey(),
				Timeout:         5 * time.Second,
			}); err == nil {
				t.Fatalf("expected unauthorized credentials to fail")
			}
		}
		_ = cli.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		if err := srv.Shutdown(ctx); err != nil {
			t.Fatalf("Shutdown #%d: %v", i, err)
		}
		cancel()
	}

	if hostFP1 == "" || hostFP1 != hostFP2 {
		t.Fatalf("host key not persisted across restarts: %q vs %q", hostFP1, hostFP2)
	}
	fi, err := os.Stat(hostKeyPath)
	if err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("host key permissions: err=%v mode=%v", err, fi.Mode())
	}
}
