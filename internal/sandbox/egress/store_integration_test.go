package egress_test

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/starsrc/bowl/internal/pgtest"
	"github.com/starsrc/bowl/internal/sandbox/egress"
)

func TestPGStoreAndManagerEndToEnd(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := t.Context()
	masterKey := randomMasterKey(t)

	const (
		secretPlaintext = "ghp_pg_encrypted_secret_token_42"
		placeholder     = "BOWL_GH_TOKEN"
	)

	var gotHeader atomic.Pointer[string]
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization")
		gotHeader.Store(&auth)
		_, _ = w.Write([]byte("pg-mitm-ok"))
	}))
	t.Cleanup(upstream.Close)
	port := serverPort(t, upstream.URL)

	upstreamRoots := x509.NewCertPool()
	upstreamRoots.AddCert(upstream.Certificate())

	resolver := newFakeResolver(map[string][]string{
		"api.github.com": {"127.0.0.1"},
	})

	mgr := newTestManager(t, egress.ManagerOptions{
		DB:        pool,
		MasterKey: masterKey,
		Isolator:  egress.NewLoopbackIsolator(),
		Resolver:  resolver,
		UpstreamTLSConfig: &tls.Config{
			RootCAs:    upstreamRoots,
			ServerName: "127.0.0.1",
			MinVersion: tls.VersionTLS12,
		},
	})

	var (
		sec egress.Secret
		pol egress.Policy
	)

	t.Run("secret_crud_and_encryption", func(t *testing.T) {
		var err error
		sec, err = mgr.CreateSecret(ctx, egress.CreateSecretOptions{
			Name:         "github-token",
			Placeholder:  placeholder,
			Value:        secretPlaintext,
			AllowedHosts: []string{"api.github.com"},
			HeaderNames:  []string{"Authorization"},
		})
		if err != nil {
			t.Fatalf("CreateSecret: %v", err)
		}

		var rawCiphertext, rawNonce []byte
		if err := pool.QueryRow(ctx, `SELECT ciphertext, nonce FROM egress.secrets WHERE id = $1`, string(sec.ID)).Scan(&rawCiphertext, &rawNonce); err != nil {
			t.Fatalf("query raw secret: %v", err)
		}
		if bytes.Contains(rawCiphertext, []byte(secretPlaintext)) || len(rawNonce) != 12 {
			t.Errorf("secret not properly encrypted at rest (nonce len=%d)", len(rawNonce))
		}

		gotSec, err := mgr.GetSecret(ctx, sec.ID)
		if err != nil {
			t.Fatalf("GetSecret: %v", err)
		}
		if gotSec.Placeholder != placeholder {
			t.Errorf("GetSecret.Placeholder = %q, want %q", gotSec.Placeholder, placeholder)
		}
		allSecs, err := mgr.ListSecrets(ctx)
		if err != nil {
			t.Fatalf("ListSecrets: %v", err)
		}
		if len(allSecs) != 1 {
			t.Errorf("len(ListSecrets) = %d, want 1", len(allSecs))
		}
	})

	t.Run("policy_crud_and_wrong_key", func(t *testing.T) {
		var err error
		pol, err = mgr.CreatePolicy(ctx, egress.CreatePolicyOptions{
			Name:            "github-only",
			DefaultAction:   egress.ActionDeny,
			AllowDomains:    []string{"api.github.com"},
			AllowedPorts:    []int{port},
			AllowPrivateIPs: true,
			SecretIDs:       []egress.SecretID{sec.ID},
		})
		if err != nil {
			t.Fatalf("CreatePolicy: %v", err)
		}
		if !pol.AllowPrivateIPs || !slices.Equal(pol.SecretIDs, []egress.SecretID{sec.ID}) {
			t.Errorf("policy = %+v, want AllowPrivateIPs=true SecretIDs=[%s]", pol, sec.ID)
		}

		allPols, err := mgr.ListPolicies(ctx)
		if err != nil {
			t.Fatalf("ListPolicies: %v", err)
		}
		if len(allPols) != 1 || !slices.Equal(allPols[0].SecretIDs, []egress.SecretID{sec.ID}) {
			t.Errorf("ListPolicies = %+v, want 1 policy with SecretIDs=[%s]", allPols, sec.ID)
		}

		pol, err = mgr.UpdatePolicy(ctx, pol.ID, egress.UpdatePolicyOptions{
			Name:            "github-only-v2",
			DefaultAction:   egress.ActionDeny,
			AllowDomains:    []string{"api.github.com"},
			AllowedPorts:    []int{port},
			AllowPrivateIPs: true,
		})
		if err != nil {
			t.Fatalf("UpdatePolicy: %v", err)
		}
		if pol.Name != "github-only-v2" || !pol.AllowPrivateIPs {
			t.Errorf("UpdatePolicy = %+v, want name=github-only-v2 AllowPrivateIPs=true", pol)
		}

		wrongMgr := newTestManager(t, egress.ManagerOptions{
			DB:        pool,
			MasterKey: randomMasterKey(t),
			Isolator:  egress.NewLoopbackIsolator(),
		})
		if _, err := wrongMgr.Attach(ctx, egress.AttachOptions{SandboxID: "sb-wrong-key", PolicyID: pol.ID}); !errors.Is(err, egress.ErrDecryptFailed) {
			t.Errorf("Attach with wrong master key = %v, want ErrDecryptFailed", err)
		}
	})

	t.Run("attach_mitm_rotation_and_audit", func(t *testing.T) {
		att, err := mgr.Attach(ctx, egress.AttachOptions{
			SandboxID: "sb-pg-1",
			PolicyID:  pol.ID,
		})
		if err != nil {
			t.Fatalf("Attach with PolicyID: %v", err)
		}

		caPool := x509.NewCertPool()
		if !caPool.AppendCertsFromPEM(att.CACertPEM) {
			t.Fatalf("append CA PEM failed")
		}
		proxyURL, err := url.Parse(att.ProxyURL)
		if err != nil {
			t.Fatalf("parse ProxyURL: %v", err)
		}
		client := &http.Client{
			Transport: &http.Transport{
				Proxy:             http.ProxyURL(proxyURL),
				DisableKeepAlives: true,
				TLSClientConfig:   &tls.Config{RootCAs: caPool},
			},
		}
		t.Cleanup(client.CloseIdleConnections)

		req := newRequest(t, http.MethodGet, "https://api.github.com:"+strconv.Itoa(port)+"/user?secret="+secretPlaintext, nil)
		req.Header.Set("Authorization", "token "+placeholder)
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("HTTPS request via PG policy failed: %v", err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("read response body: %v", err)
		}
		if resp.StatusCode != http.StatusOK || string(body) != "pg-mitm-ok" {
			t.Errorf("response = (%d, %q), want (200, pg-mitm-ok)", resp.StatusCode, string(body))
		}
		if p := gotHeader.Load(); p == nil || *p != "token "+secretPlaintext {
			t.Errorf("upstream header = %v, want %q", p, "token "+secretPlaintext)
		}

		if _, err := mgr.UpdateSecret(ctx, sec.ID, egress.UpdateSecretOptions{
			Name:         "github-token-meta-only",
			Placeholder:  placeholder,
			AllowedHosts: []string{"api.github.com"},
			HeaderNames:  []string{"Authorization"},
		}); err != nil {
			t.Fatalf("UpdateSecret metadata-only: %v", err)
		}

		rotatedVal := "ghp_rotated_value_99"
		updatedSec, err := mgr.UpdateSecret(ctx, sec.ID, egress.UpdateSecretOptions{
			Name:         "github-token-v2",
			Placeholder:  placeholder,
			Value:        &rotatedVal,
			AllowedHosts: []string{"api.github.com"},
			HeaderNames:  []string{"Authorization"},
		})
		if err != nil {
			t.Fatalf("UpdateSecret rotate: %v", err)
		}
		if updatedSec.Name != "github-token-v2" {
			t.Errorf("UpdateSecret.Name = %q, want github-token-v2", updatedSec.Name)
		}

		req2 := newRequest(t, http.MethodGet, "https://api.github.com:"+strconv.Itoa(port)+"/user2", nil)
		req2.Header.Set("Authorization", "token "+placeholder)
		resp2, err := client.Do(req2)
		if err != nil {
			t.Fatalf("HTTPS request after secret rotation failed: %v", err)
		}
		_, _ = io.ReadAll(resp2.Body)
		_ = resp2.Body.Close()
		if p := gotHeader.Load(); p == nil || *p != "token "+rotatedVal {
			t.Errorf("upstream header after rotation = %v, want %q", p, "token "+rotatedVal)
		}

		if err := mgr.Detach(ctx, "sb-pg-1"); err != nil {
			t.Fatalf("Detach: %v", err)
		}

		events, err := mgr.ListAuditEvents(ctx, egress.AuditFilter{SandboxID: "sb-pg-1"})
		if err != nil {
			t.Fatalf("ListAuditEvents: %v", err)
		}
		if len(events) < 2 {
			t.Fatalf("len(ListAuditEvents) = %d, want >= 2", len(events))
		}
		for _, ev := range events {
			if strings.Contains(ev.Path, secretPlaintext) || strings.Contains(ev.Reason, secretPlaintext) ||
				strings.Contains(ev.Path, rotatedVal) || strings.Contains(ev.Reason, rotatedVal) {
				t.Errorf("persisted audit event leaked secret: %+v", ev)
			}
		}
	})

	t.Run("unbind_and_delete", func(t *testing.T) {
		if err := mgr.UnbindSecret(ctx, pol.ID, sec.ID); err != nil {
			t.Errorf("UnbindSecret: %v", err)
		}
		if err := mgr.DeletePolicy(ctx, pol.ID); err != nil {
			t.Errorf("DeletePolicy: %v", err)
		}
		if err := mgr.DeleteSecret(ctx, sec.ID); err != nil {
			t.Errorf("DeleteSecret: %v", err)
		}
	})
}
