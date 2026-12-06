package egress

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	DefaultMaxLeafCertCache = 512
	defaultCACertLifetime   = 24 * time.Hour
	defaultLeafCertLifetime = 1 * time.Hour
	defaultCertBackdate     = 5 * time.Minute
)

type MITMCAOptions struct {
	MaxLeafCache int
	Now          func() time.Time
}

type cachedLeafCert struct {
	cert      tls.Certificate
	expiresAt time.Time
}

type MITMCA struct {
	mu           sync.Mutex
	rootCert     *x509.Certificate
	rootKey      crypto.Signer
	certPEM      []byte
	keyPEM       []byte
	maxLeafCache int
	nowFn        func() time.Time
	leafCache    map[string]cachedLeafCert
	leafOrder    []string
}

func NewEphemeralCA() (*MITMCA, error) {
	return NewEphemeralCAWithOptions(MITMCAOptions{})
}

func NewEphemeralCAWithOptions(opts MITMCAOptions) (*MITMCA, error) {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	maxCache := opts.MaxLeafCache
	if maxCache <= 0 {
		maxCache = DefaultMaxLeafCertCache
	}

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate ephemeral ca key: %w", err)
	}
	serial, err := randomSerialNumber()
	if err != nil {
		return nil, err
	}
	now := nowFn().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   "Bowl Ephemeral MITM CA",
			Organization: []string{"Bowl Egress"},
		},
		NotBefore:             now.Add(-defaultCertBackdate),
		NotAfter:              now.Add(defaultCACertLifetime),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, priv.Public(), priv)
	if err != nil {
		return nil, fmt.Errorf("create ephemeral ca certificate: %w", err)
	}
	parsedCert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("parse ephemeral ca certificate: %w", err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return nil, fmt.Errorf("marshal ephemeral ca key: %w", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	clear(keyDER)

	return &MITMCA{
		rootCert:     parsedCert,
		rootKey:      priv,
		certPEM:      certPEM,
		keyPEM:       keyPEM,
		maxLeafCache: maxCache,
		nowFn:        nowFn,
		leafCache:    make(map[string]cachedLeafCert),
	}, nil
}

func LoadMITMCA(certPEM, keyPEM []byte, opts ...MITMCAOptions) (*MITMCA, error) {
	if len(certPEM) == 0 || len(keyPEM) == 0 {
		return nil, fmt.Errorf("%w: ca cert and key pem are required", ErrInvalidConfig)
	}
	var cfg MITMCAOptions
	if len(opts) > 0 {
		cfg = opts[0]
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	maxCache := cfg.MaxLeafCache
	if maxCache <= 0 {
		maxCache = DefaultMaxLeafCertCache
	}

	certBlock, _ := pem.Decode(certPEM)
	if certBlock == nil || certBlock.Type != "CERTIFICATE" {
		return nil, fmt.Errorf("%w: invalid ca certificate pem", ErrInvalidConfig)
	}
	rootCert, err := x509.ParseCertificate(certBlock.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: parse ca certificate: %w", ErrInvalidConfig, err)
	}
	if !rootCert.IsCA {
		return nil, fmt.Errorf("%w: certificate is not a CA", ErrInvalidConfig)
	}

	keyBlock, _ := pem.Decode(keyPEM)
	if keyBlock == nil {
		return nil, fmt.Errorf("%w: invalid ca private key pem", ErrInvalidConfig)
	}
	signer, err := parseCAPrivateKey(keyBlock.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%w: parse ca private key: %w", ErrInvalidConfig, err)
	}

	return &MITMCA{
		rootCert:     rootCert,
		rootKey:      signer,
		certPEM:      slices.Clone(certPEM),
		keyPEM:       slices.Clone(keyPEM),
		maxLeafCache: maxCache,
		nowFn:        nowFn,
		leafCache:    make(map[string]cachedLeafCert),
	}, nil
}

func parseCAPrivateKey(der []byte) (crypto.Signer, error) {
	if key, err := x509.ParsePKCS8PrivateKey(der); err == nil {
		if signer, ok := key.(crypto.Signer); ok {
			return signer, nil
		}
		return nil, ErrInvalidConfig
	}
	if key, err := x509.ParseECPrivateKey(der); err == nil {
		return key, nil
	}
	if key, err := x509.ParsePKCS1PrivateKey(der); err == nil {
		return key, nil
	}
	return nil, ErrInvalidConfig
}

func (c *MITMCA) CertPEM() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.certPEM)
}

func (c *MITMCA) KeyPEM() []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.keyPEM)
}

func (c *MITMCA) Certificate() *x509.Certificate {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rootCert
}

func (c *MITMCA) CertPool() *x509.CertPool {
	c.mu.Lock()
	cert := c.rootCert
	c.mu.Unlock()
	if cert == nil {
		return nil
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return pool
}

func (c *MITMCA) SignLeaf(host string) (tls.Certificate, error) {
	norm := normalizeDomain(host)
	if norm == "" || strings.ContainsAny(norm, " \t\r\n/:*") {
		return tls.Certificate{}, fmt.Errorf("%w: invalid leaf hostname %q", ErrInvalidConfig, host)
	}
	if _, err := netip.ParseAddr(norm); err == nil {
		return tls.Certificate{}, fmt.Errorf("%w: ip literal %q not allowed as leaf dns name", ErrInvalidConfig, host)
	}

	c.mu.Lock()
	if c.rootCert == nil || c.rootKey == nil {
		c.mu.Unlock()
		return tls.Certificate{}, fmt.Errorf("%w: mitm ca is unavailable", ErrInvalidConfig)
	}
	now := c.nowFn().UTC()
	if entry, ok := c.leafCache[norm]; ok && now.Before(entry.expiresAt.Add(-time.Minute)) {
		c.mu.Unlock()
		return entry.cert, nil
	}
	rootCert := c.rootCert
	rootKey := c.rootKey
	c.mu.Unlock()

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("generate leaf key: %w", err)
	}
	serial, err := randomSerialNumber()
	if err != nil {
		return tls.Certificate{}, err
	}
	notAfter := now.Add(defaultLeafCertLifetime)
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName: norm,
		},
		DNSNames:              []string{norm},
		NotBefore:             now.Add(-defaultCertBackdate),
		NotAfter:              notAfter,
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}

	leafDER, err := x509.CreateCertificate(rand.Reader, tmpl, rootCert, leafKey.Public(), rootKey)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("sign leaf certificate for %q: %w", norm, err)
	}
	parsedLeaf, err := x509.ParseCertificate(leafDER)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("parse signed leaf certificate: %w", err)
	}
	tlsCert := tls.Certificate{
		Certificate: [][]byte{leafDER, rootCert.Raw},
		PrivateKey:  leafKey,
		Leaf:        parsedLeaf,
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rootCert == nil {
		return tls.Certificate{}, fmt.Errorf("%w: mitm ca is unavailable", ErrInvalidConfig)
	}
	if _, exists := c.leafCache[norm]; !exists {
		if len(c.leafOrder) >= c.maxLeafCache {
			evict := c.leafOrder[0]
			c.leafOrder = c.leafOrder[1:]
			delete(c.leafCache, evict)
		}
		c.leafOrder = append(c.leafOrder, norm)
	}
	c.leafCache[norm] = cachedLeafCert{
		cert:      tlsCert,
		expiresAt: notAfter,
	}
	return tlsCert, nil
}

func (c *MITMCA) Zeroize() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.keyPEM)
	c.keyPEM = nil
	c.rootKey = nil
	c.leafCache = make(map[string]cachedLeafCert)
	c.leafOrder = nil
}

func randomSerialNumber() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	n, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, fmt.Errorf("generate cert serial number: %w", err)
	}
	return n, nil
}
