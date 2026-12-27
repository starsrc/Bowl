package egress

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestEphemeralCA(t *testing.T) {
	t.Parallel()

	ca, err := newEphemeralCA()
	if err != nil {
		t.Fatalf("newEphemeralCA: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca.certPEM()) {
		t.Fatalf("failed to parse CA PEM")
	}

	c1, err := ca.certForHost("api.example.com")
	if err != nil {
		t.Fatalf("certForHost: %v", err)
	}
	c2, err := ca.certForHost("API.EXAMPLE.COM.")
	if err != nil {
		t.Fatalf("certForHost cached: %v", err)
	}
	if c1 != c2 {
		t.Errorf("certForHost did not reuse cached leaf certificate")
	}

	leaf, err := x509.ParseCertificate(c1.Certificate[0])
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		DNSName: "api.example.com",
		Roots:   pool,
	}); err != nil {
		t.Errorf("leaf verify failed: %v", err)
	}
}

func TestEphemeralCACertExpiryAndSNIPinning(t *testing.T) {
	t.Parallel()

	ca, err := newEphemeralCA()
	if err != nil {
		t.Fatalf("newEphemeralCA: %v", err)
	}

	now := time.Now().UTC()
	var clockMu sync.Mutex
	ca.clock = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	const workers = 16
	certs := make([]*tls.Certificate, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			c, err := ca.certForHost("api.example.com")
			if err != nil {
				t.Errorf("certForHost: %v", err)
				return
			}
			certs[i] = c
		})
	}
	wg.Wait()

	first := certs[0]
	if first == nil {
		t.Fatalf("expected non-nil cert")
	}
	for i := 1; i < workers; i++ {
		if certs[i] != first {
			t.Errorf("worker %d got different cert pointer; expected singleflight coalescing", i)
		}
	}
	if first.PrivateKey != ca.leafKey {
		t.Errorf("leaf cert did not reuse shared CA leafKey")
	}

	clockMu.Lock()
	now = now.Add(10 * time.Hour)
	clockMu.Unlock()
	stillCached, err := ca.certForHost("api.example.com")
	if err != nil {
		t.Fatalf("certForHost at +10h: %v", err)
	}
	if stillCached != first {
		t.Errorf("expected cached cert reuse with >1h headroom")
	}

	clockMu.Lock()
	now = now.Add(65 * time.Minute)
	clockMu.Unlock()
	refreshed, err := ca.certForHost("api.example.com")
	if err != nil {
		t.Fatalf("certForHost at +11h05m: %v", err)
	}
	if refreshed == first {
		t.Errorf("expected expired-headroom cert to be re-minted")
	}

	clockMu.Lock()
	now = now.Add(36 * time.Hour)
	verifyTime := now
	clockMu.Unlock()
	longLived, err := ca.certForHost("api.example.com")
	if err != nil {
		t.Fatalf("certForHost at +47h05m: %v", err)
	}
	if longLived == refreshed {
		t.Errorf("expected leaf cert to be re-minted after 36h")
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca.certPEM()) {
		t.Fatalf("failed to parse CA PEM")
	}
	longLivedLeaf, err := x509.ParseCertificate(longLived.Certificate[0])
	if err != nil {
		t.Fatalf("ParseCertificate longLived: %v", err)
	}
	if _, err := longLivedLeaf.Verify(x509.VerifyOptions{
		DNSName:     "api.example.com",
		Roots:       pool,
		CurrentTime: verifyTime,
	}); err != nil {
		t.Errorf("leaf verify failed after >24h: %v", err)
	}

	tlsCfg := ca.tlsConfigForHost("api.example.com")
	if len(tlsCfg.NextProtos) != 1 || tlsCfg.NextProtos[0] != "http/1.1" {
		t.Errorf("NextProtos = %v, want [http/1.1]", tlsCfg.NextProtos)
	}
	if _, err := tlsCfg.GetCertificate(&tls.ClientHelloInfo{ServerName: "evil.example.com"}); !errors.Is(err, ErrPolicyDenied) {
		t.Errorf("GetCertificate with mismatched SNI = %v, want ErrPolicyDenied", err)
	}
	ca.mu.RLock()
	_, evilCached := ca.cache["evil.example.com"]
	ca.mu.RUnlock()
	if evilCached {
		t.Errorf("mismatched SNI must never mint or cache a certificate")
	}

	pinnedCert, err := tlsCfg.GetCertificate(&tls.ClientHelloInfo{ServerName: ""})
	if err != nil {
		t.Fatalf("GetCertificate with empty SNI: %v", err)
	}
	parsed, err := x509.ParseCertificate(pinnedCert.Certificate[0])
	if err != nil {
		t.Fatalf("ParseCertificate: %v", err)
	}
	if len(parsed.DNSNames) != 1 || parsed.DNSNames[0] != "api.example.com" {
		t.Errorf("pinned cert DNSNames = %v, want [api.example.com]", parsed.DNSNames)
	}
}
