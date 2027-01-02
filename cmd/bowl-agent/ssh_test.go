package main

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/sshgw"
	"golang.org/x/crypto/ssh"
)

type testSSHBackend struct {
	sandboxID   string
	accessToken string
	pubKey      ssh.PublicKey
	agentClient *agentproto.Client
}

func (b *testSSHBackend) AuthorizeSSHPublicKey(sandboxID string, key ssh.PublicKey) bool {
	return sandboxID == b.sandboxID && b.pubKey != nil && bytes.Equal(key.Marshal(), b.pubKey.Marshal())
}

func (b *testSSHBackend) AuthorizeSSHToken(sandboxID, token string) bool {
	return sandboxID == b.sandboxID && token == b.accessToken
}

func (b *testSSHBackend) AgentClient(sandboxID string) (*agentproto.Client, error) {
	if sandboxID != b.sandboxID {
		return nil, os.ErrNotExist
	}
	return b.agentClient, nil
}

func TestSSHGatewayEndToEnd(t *testing.T) {
	workDir := t.TempDir()

	ag := newAgent()
	ag.defaultWorkdir = workDir
	ag.defaultEnv = map[string]string{"SANDBOX_DEFAULT": "from-init"}
	agentLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent: %v", err)
	}
	agentSrv := &http.Server{Handler: ag.handler()}
	go func() { _ = agentSrv.Serve(agentLn) }()
	t.Cleanup(func() { _ = agentSrv.Close() })

	dialer := &net.Dialer{}
	agentClient := agentproto.NewClientWithDialer(func(ctx context.Context) (net.Conn, error) {
		return dialer.DialContext(ctx, "tcp", agentLn.Addr().String())
	})
	t.Cleanup(func() { _ = agentClient.Close() })

	_, clientPriv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate client key: %v", err)
	}
	clientSigner, err := ssh.NewSignerFromKey(clientPriv)
	if err != nil {
		t.Fatalf("client signer: %v", err)
	}

	const (
		sandboxID   = "sb0123456789abcd"
		accessToken = "tok-secret-value"
	)
	backend := &testSSHBackend{
		sandboxID:   sandboxID,
		accessToken: accessToken,
		pubKey:      clientSigner.PublicKey(),
		agentClient: agentClient,
	}

	gw, err := sshgw.New(sshgw.Options{
		Backend:     backend,
		HostKeyPath: filepath.Join(t.TempDir(), "host_ed25519"),
		Logger:      slog.New(slog.DiscardHandler),
	})
	if err != nil {
		t.Fatalf("sshgw.New: %v", err)
	}
	sshLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen ssh: %v", err)
	}
	go func() { _ = gw.Serve(sshLn) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = gw.Shutdown(ctx)
	})

	pubClient, err := ssh.Dial("tcp", sshLn.Addr().String(), &ssh.ClientConfig{
		User:            sandboxID,
		Auth:            []ssh.AuthMethod{ssh.PublicKeys(clientSigner)},
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
		Timeout:         5 * time.Second,
	})
	if err != nil {
		t.Fatalf("ssh.Dial pubkey: %v", err)
	}
	t.Cleanup(func() { _ = pubClient.Close() })

	t.Run("exec_stdin_stdout_stderr_exit", func(t *testing.T) {
		sess, err := pubClient.NewSession()
		if err != nil {
			t.Fatalf("NewSession: %v", err)
		}
		defer sess.Close()
		if err := sess.Setenv("SSH_CUSTOM", "hello"); err != nil {
			t.Fatalf("Setenv: %v", err)
		}
		sess.Stdin = strings.NewReader("piped-input")
		var stdout, stderr bytes.Buffer
		sess.Stdout = &stdout
		sess.Stderr = &stderr
		err = sess.Run(`read -r line; printf "%s|%s|%s" "$SANDBOX_DEFAULT" "$SSH_CUSTOM" "$line"; echo err-msg >&2; exit 7`)
		exitErr, ok := errors.AsType[*ssh.ExitError](err)
		if !ok || exitErr.ExitStatus() != 7 {
			t.Fatalf("exit status = %v, want 7", err)
		}
		if stdout.String() != "from-init|hello|piped-input" || strings.TrimSpace(stderr.String()) != "err-msg" {
			t.Fatalf("stdout=%q stderr=%q", stdout.String(), stderr.String())
		}
	})

	t.Run("sftp_roundtrip", func(t *testing.T) {
		sc, err := sftp.NewClient(pubClient)
		if err != nil {
			t.Fatalf("sftp.NewClient: %v", err)
		}
		defer sc.Close()

		remotePath := filepath.Join(workDir, "uploaded.txt")
		f, err := sc.Create(remotePath)
		if err != nil {
			t.Fatalf("sftp Create: %v", err)
		}
		if _, err := io.WriteString(f, "hello via sftp"); err != nil {
			t.Fatalf("sftp Write: %v", err)
		}
		if err := f.Close(); err != nil {
			t.Fatalf("sftp Close: %v", err)
		}

		rf, err := sc.Open(remotePath)
		if err != nil {
			t.Fatalf("sftp Open: %v", err)
		}
		got, err := io.ReadAll(rf)
		_ = rf.Close()
		if err != nil || string(got) != "hello via sftp" {
			t.Fatalf("sftp Read = %q, err=%v", string(got), err)
		}
	})

	t.Run("direct_tcpip_loopback", func(t *testing.T) {
		echoLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen echo: %v", err)
		}
		defer echoLn.Close()
		go func() {
			for {
				c, err := echoLn.Accept()
				if err != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					_, _ = io.Copy(conn, conn)
				}(c)
			}
		}()

		conn, err := pubClient.Dial("tcp", echoLn.Addr().String())
		if err != nil {
			t.Fatalf("ssh direct-tcpip Dial: %v", err)
		}
		defer conn.Close()
		if _, err := io.WriteString(conn, "ping-vsock"); err != nil {
			t.Fatalf("write: %v", err)
		}
		buf := make([]byte, len("ping-vsock"))
		if _, err := io.ReadFull(conn, buf); err != nil || string(buf) != "ping-vsock" {
			t.Fatalf("read = %q err=%v", string(buf), err)
		}

		if _, err := pubClient.Dial("tcp", "8.8.8.8:80"); err == nil {
			t.Fatalf("expected non-loopback direct-tcpip to be rejected")
		}
	})

	t.Run("token_auth_pty_shell_window_change", func(t *testing.T) {
		tokClient, err := ssh.Dial("tcp", sshLn.Addr().String(), &ssh.ClientConfig{
			User:            sandboxID,
			Auth:            []ssh.AuthMethod{ssh.Password(accessToken)},
			HostKeyCallback: ssh.InsecureIgnoreHostKey(),
			Timeout:         5 * time.Second,
		})
		if err != nil {
			t.Fatalf("ssh.Dial token: %v", err)
		}
		defer tokClient.Close()

		sess, err := tokClient.NewSession()
		if err != nil {
			t.Fatalf("NewSession: %v", err)
		}
		defer sess.Close()
		if err := sess.RequestPty("xterm-256color", 24, 80, ssh.TerminalModes{}); err != nil {
			t.Fatalf("RequestPty: %v", err)
		}
		stdin, err := sess.StdinPipe()
		if err != nil {
			t.Fatalf("StdinPipe: %v", err)
		}
		var out bytes.Buffer
		sess.Stdout = &out
		if err := sess.Shell(); err != nil {
			t.Fatalf("Shell: %v", err)
		}
		if err := sess.WindowChange(40, 120); err != nil {
			t.Fatalf("WindowChange: %v", err)
		}
		_, _ = io.WriteString(stdin, "printf 'TERM=%s\\n' \"$TERM\"; for i in 1 2 3 4 5 6 7 8 9 10; do sz=$(stty size); [ \"$sz\" = '40 120' ] && echo \"$sz\" && break; sleep 0.02; done; exit 0\n")
		if err := sess.Wait(); err != nil {
			t.Fatalf("Wait: %v (output=%q)", err, out.String())
		}
		got := out.String()
		if !strings.Contains(got, "TERM=xterm-256color") || !strings.Contains(got, "40 120") {
			t.Fatalf("unexpected PTY output: %q", got)
		}
	})
}
