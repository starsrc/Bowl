package egress_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/x509"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/egress"
)

func TestC9Step65_GhostPlaceholder_GivenFormatsAndCanary_ThenPreservesFormatAndUniqueness(t *testing.T) {
	openai1, err := egress.GenerateGhostPlaceholder(egress.GhostFormatOpenAI)
	require.NoError(t, err)
	openai2, err := egress.GenerateGhostPlaceholder(egress.GhostFormatOpenAI)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(openai1, "sk-bowl-ghost-"))
	require.NotEqual(t, openai1, openai2)

	github, err := egress.GenerateGhostPlaceholder(egress.GhostFormatGitHub)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(github, "ghp_bowlghost"))
	require.Len(t, github, 40)

	awsKey, err := egress.GenerateGhostPlaceholder(egress.GhostFormatAWS)
	require.NoError(t, err)
	require.Regexp(t, `^AKIA[A-Z0-9]{16}$`, awsKey)

	generic, err := egress.GenerateGhostPlaceholder(egress.GhostFormatGeneric)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(generic, "bowl_ghost_"))

	canary1, err := egress.GenerateCanaryToken()
	require.NoError(t, err)
	canary2, err := egress.GenerateCanaryToken()
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(canary1, "bowl_canary_"))
	require.NotEqual(t, canary1, canary2)

	_, err = egress.GenerateGhostPlaceholder(egress.GhostFormat("unknown_fmt"))
	require.ErrorIs(t, err, egress.ErrInvalidConfig)
}

func TestC9Step65_SecretVault_GivenEncryptedDiskPersistence_ThenProtectsSecretsAndRejectsTampering(t *testing.T) {
	vaultPath := filepath.Join(t.TempDir(), "vault.enc")
	masterKey := "bowl-test-master-key-material-2026"
	realOpenAI := "sk-live-super-secret-value-99887766"
	realGitHub := "ghp_realTokenValue0123456789abcdefABCDEF"

	vault, err := egress.NewSecretVault(egress.SecretVaultOptions{
		Path:      vaultPath,
		MasterKey: masterKey,
	})
	require.NoError(t, err)

	rec1, err := vault.Put("openai_key", realOpenAI, []string{"api.openai.com"}, egress.GhostFormatOpenAI)
	require.NoError(t, err)
	require.Equal(t, "openai_key", rec1.Name)
	require.Equal(t, realOpenAI, rec1.RealValue)
	require.True(t, strings.HasPrefix(rec1.Placeholder, "sk-bowl-ghost-"))
	require.Equal(t, []string{"api.openai.com"}, rec1.AllowedHosts)

	rec2, err := vault.Put("github_pat", realGitHub, []string{"api.github.com", "*.github.com"}, egress.GhostFormatGitHub)
	require.NoError(t, err)
	require.True(t, strings.HasPrefix(rec2.Placeholder, "ghp_bowlghost"))

	canaryRec, err := vault.PutCanary("tripwire_1", nil)
	require.NoError(t, err)
	require.True(t, canaryRec.IsCanary)
	require.True(t, strings.HasPrefix(canaryRec.Placeholder, "bowl_canary_"))

	summaries := vault.List()
	require.Len(t, summaries, 3)
	require.Equal(t, "github_pat", summaries[0].Name)
	require.Equal(t, "openai_key", summaries[1].Name)
	require.Equal(t, "tripwire_1", summaries[2].Name)
	require.Equal(t, rec1.Placeholder, summaries[1].Placeholder)

	rawDisk, err := os.ReadFile(vaultPath)
	require.NoError(t, err)
	require.NotContains(t, string(rawDisk), realOpenAI)
	require.NotContains(t, string(rawDisk), realGitHub)
	require.NotContains(t, string(rawDisk), "openai_key")

	reopened, err := egress.NewSecretVault(egress.SecretVaultOptions{
		Path:      vaultPath,
		MasterKey: masterKey,
	})
	require.NoError(t, err)
	got, ok := reopened.Get("openai_key")
	require.True(t, ok)
	require.Equal(t, realOpenAI, got.RealValue)
	require.Equal(t, rec1.Placeholder, got.Placeholder)

	bindings, err := reopened.SlotBindingsFor([]string{"openai_key", "tripwire_1"})
	require.NoError(t, err)
	require.Len(t, bindings, 2)
	require.Equal(t, []byte(realOpenAI), bindings[0].RealValue)
	require.True(t, bindings[1].IsCanary)

	require.NoError(t, reopened.Delete("github_pat"))
	_, ok = reopened.Get("github_pat")
	require.False(t, ok)
	require.ErrorIs(t, reopened.Delete("github_pat"), egress.ErrSecretNotFound)

	_, err = egress.NewSecretVault(egress.SecretVaultOptions{
		Path:      vaultPath,
		MasterKey: "wrong-master-key",
	})
	require.Error(t, err)

	tampered := append([]byte(nil), rawDisk...)
	tampered[len(tampered)-1] ^= 0xff
	tamperedPath := filepath.Join(t.TempDir(), "tampered.enc")
	require.NoError(t, os.WriteFile(tamperedPath, tampered, 0o600))
	_, err = egress.NewSecretVault(egress.SecretVaultOptions{
		Path:      tamperedPath,
		MasterKey: masterKey,
	})
	require.Error(t, err)

	keyFile := filepath.Join(t.TempDir(), "vault.key")
	require.NoError(t, os.WriteFile(keyFile, []byte(masterKey+"\n"), 0o600))
	fromFile, err := egress.NewSecretVault(egress.SecretVaultOptions{
		Path:          vaultPath,
		MasterKeyFile: keyFile,
	})
	require.NoError(t, err)
	gotFromFile, ok := fromFile.Get("openai_key")
	require.True(t, ok)
	require.Equal(t, realOpenAI, gotFromFile.RealValue)

	require.NoError(t, vault.Close())
	require.NoError(t, reopened.Close())
	require.NoError(t, fromFile.Close())
}

func TestC9Step65_MITMCA_GivenEphemeralRootCA_ThenMintsVerifiedCachedLeafCertsAndReloadsFromPEM(t *testing.T) {
	ca, err := egress.NewEphemeralCAWithOptions(egress.MITMCAOptions{MaxLeafCache: 2})
	require.NoError(t, err)
	require.NotEmpty(t, ca.CertPEM())
	require.NotEmpty(t, ca.KeyPEM())

	rootCert := ca.Certificate()
	require.NotNil(t, rootCert)
	require.True(t, rootCert.IsCA)
	pub, ok := rootCert.PublicKey.(*ecdsa.PublicKey)
	require.True(t, ok)
	require.Equal(t, elliptic.P256(), pub.Curve)

	leaf1, err := ca.SignLeaf("API.OpenAI.COM.")
	require.NoError(t, err)
	leaf1Again, err := ca.SignLeaf("api.openai.com")
	require.NoError(t, err)
	require.Equal(t, leaf1.Certificate[0], leaf1Again.Certificate[0])

	parsedLeaf, err := x509.ParseCertificate(leaf1.Certificate[0])
	require.NoError(t, err)
	require.Equal(t, []string{"api.openai.com"}, parsedLeaf.DNSNames)
	_, err = parsedLeaf.Verify(x509.VerifyOptions{
		DNSName: "api.openai.com",
		Roots:   ca.CertPool(),
	})
	require.NoError(t, err)

	_, err = ca.SignLeaf("api.github.com")
	require.NoError(t, err)
	_, err = ca.SignLeaf("api.anthropic.com")
	require.NoError(t, err)
	leaf1AfterEvict, err := ca.SignLeaf("api.openai.com")
	require.NoError(t, err)
	require.NotEqual(t, leaf1.Certificate[0], leaf1AfterEvict.Certificate[0])

	_, err = ca.SignLeaf("")
	require.ErrorIs(t, err, egress.ErrInvalidConfig)
	_, err = ca.SignLeaf("198.51.100.10")
	require.ErrorIs(t, err, egress.ErrInvalidConfig)

	reloaded, err := egress.LoadMITMCA(ca.CertPEM(), ca.KeyPEM())
	require.NoError(t, err)
	reloadedLeaf, err := reloaded.SignLeaf("api.stripe.com")
	require.NoError(t, err)
	parsedReloaded, err := x509.ParseCertificate(reloadedLeaf.Certificate[0])
	require.NoError(t, err)
	_, err = parsedReloaded.Verify(x509.VerifyOptions{
		DNSName: "api.stripe.com",
		Roots:   ca.CertPool(),
	})
	require.NoError(t, err)
}

func TestC9Step65_SupervisorAndSlotTable_GivenCAAndSecrets_ThenResyncsOnRestartAndZeroizesOnDeregister(t *testing.T) {
	ca, err := egress.NewEphemeralCA()
	require.NoError(t, err)

	rawBuf := []byte("sk-real-zeroize-check-123456")
	secBinding := egress.SlotSecretBinding{
		Name:         "openai",
		Placeholder:  "sk-bowl-ghost-1111111111111111",
		RealValue:    rawBuf,
		AllowedHosts: []string{"api.openai.com"},
	}
	secBinding.Zeroize()
	for _, b := range rawBuf {
		require.Equal(t, byte(0), b)
	}
	require.Nil(t, secBinding.RealValue)

	var (
		mu       sync.Mutex
		children []*fakeChildProc
		nextPID  atomic.Int32
	)
	nextPID.Store(5000)

	sup, err := egress.NewSupervisor(egress.SupervisorConfig{
		EgressUID:       65532,
		EgressGID:       65532,
		InitialBackoff:  15 * time.Millisecond,
		MaxBackoff:      60 * time.Millisecond,
		ShutdownTimeout: 2 * time.Second,
		CA:              ca,
		SpawnFunc: func(_ context.Context) (egress.ChildProcess, net.Conn, error) {
			clientConn, serverConn := net.Pipe()
			table := egress.NewSlotTable(egress.SlotTableOptions{})
			ipcCtx, ipcCancel := context.WithCancel(context.Background())
			srv := egress.NewIPCServer(table)
			go func() {
				_ = srv.ServeConn(ipcCtx, serverConn)
			}()
			child := &fakeChildProc{
				pid:        int(nextPID.Add(1)),
				table:      table,
				ipcCancel:  ipcCancel,
				serverConn: serverConn,
				exitCh:     make(chan error, 1),
			}
			mu.Lock()
			children = append(children, child)
			mu.Unlock()
			return child, clientConn, nil
		},
	})
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, sup.Start(ctx))
	defer func() {
		closeCtx, closeCancel := context.WithTimeout(ctx, 2*time.Second)
		defer closeCancel()
		require.NoError(t, sup.Close(closeCtx))
	}()

	mu.Lock()
	firstChild := children[0]
	mu.Unlock()
	require.NotNil(t, firstChild.table.CA())
	require.Equal(t, ca.CertPEM(), firstChild.table.CA().CertPEM())

	require.NoError(t, sup.UpsertSlot(ctx, egress.SlotBinding{
		SlotIPv4:           "100.64.0.10",
		SandboxInstanceUID: "sb-secret-1",
		Generation:         1,
		MITMEnabled:        true,
		Secrets: []egress.SlotSecretBinding{
			{
				Name:         "openai",
				Placeholder:  "sk-bowl-ghost-aaaa",
				RealValue:    []byte("sk-real-secret-aaaa"),
				AllowedHosts: []string{"api.openai.com"},
			},
		},
		HITLRules: []egress.HITLRule{
			{
				DomainPatterns: []string{"*.stripe.com"},
				Action:         egress.HITLActionWait,
				Timeout:        5 * time.Second,
			},
		},
	}))
	require.NoError(t, sup.UpsertSlot(ctx, egress.SlotBinding{
		SlotIPv4:           "100.64.0.11",
		SandboxInstanceUID: "sb-secret-dereg",
		Generation:         1,
		MITMEnabled:        true,
		Secrets: []egress.SlotSecretBinding{
			{
				Name:         "temp_key",
				Placeholder:  "sk-bowl-ghost-bbbb",
				RealValue:    []byte("sk-real-secret-bbbb"),
				AllowedHosts: []string{"api.example.com"},
			},
		},
	}))

	require.NoError(t, sup.DeregisterSlot(ctx, egress.DeregisterSlotRequest{
		SlotIPv4:   "100.64.0.11",
		Generation: 1,
	}))
	_, ok := firstChild.table.Lookup(netip.MustParseAddr("100.64.0.11"))
	require.False(t, ok)

	firstChild.crash(os.ErrClosed)
	require.Eventually(t, func() bool {
		return sup.RestartCount() >= 1 && sup.ChildPID() > 5001
	}, 2*time.Second, 10*time.Millisecond)

	mu.Lock()
	require.GreaterOrEqual(t, len(children), 2)
	secondChild := children[1]
	mu.Unlock()

	require.Eventually(t, func() bool {
		if secondChild.table.CA() == nil {
			return false
		}
		snap, found := secondChild.table.Lookup(netip.MustParseAddr("100.64.0.10"))
		return found && snap.MITMEnabled && len(snap.Secrets) == 1 && string(snap.Secrets[0].RealValue) == "sk-real-secret-aaaa" && len(snap.HITLRules) == 1
	}, 2*time.Second, 10*time.Millisecond)

	_, stillPresent := secondChild.table.Lookup(netip.MustParseAddr("100.64.0.11"))
	require.False(t, stillPresent)
}
