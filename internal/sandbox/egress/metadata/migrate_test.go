package metadata_test

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/starsrc/bowl/internal/objectstore/pgtest"
	"github.com/starsrc/bowl/internal/pgmigrate/migratetest"
	"github.com/starsrc/bowl/internal/sandbox/egress/metadata"
	"github.com/starsrc/bowl/internal/sandbox/egress/metadata/sqlcgen"
)

func TestMigrateInvalidInputs(t *testing.T) {
	migratetest.AssertInvalidInputs(t, metadata.Migrate, metadata.ErrNilContext, metadata.ErrInvalidInput)
}

func TestMigrateIdempotentAndConcurrent(t *testing.T) {
	migratetest.AssertIdempotentAndConcurrent(t, metadata.Migrate, metadata.ErrNilContext, "egress", 1)
}

func TestEgressQueries(t *testing.T) {
	pool := pgtest.OpenPool(t)
	ctx := context.Background()
	if err := metadata.Migrate(ctx, pool); err != nil {
		t.Fatalf("Migrate failed: %v", err)
	}

	q := sqlcgen.New(pool)

	pol, err := q.InsertPolicy(ctx, sqlcgen.InsertPolicyParams{
		ID:             "pol-1",
		Name:           "default-policy",
		DefaultAction:  "deny",
		AllowDomains:   []string{"api.example.com", "*.github.com"},
		DenyDomains:    []string{"evil.github.com"},
		AllowCidrs:     []string{"203.0.113.0/24"},
		DenyCidrs:      []string{"198.51.100.0/24"},
		AllowedPorts:   []int32{80, 443},
		DenyPrivateIps: true,
		CreatedAtNs:    100,
		UpdatedAtNs:    100,
	})
	if err != nil {
		t.Fatalf("InsertPolicy: %v", err)
	}
	if pol.ID != "pol-1" || pol.DefaultAction != "deny" || !pol.DenyPrivateIps {
		t.Fatalf("unexpected policy: %+v", pol)
	}

	gotPol, err := q.GetPolicy(ctx, "pol-1")
	if err != nil || !slices.Equal(gotPol.AllowDomains, []string{"api.example.com", "*.github.com"}) {
		t.Fatalf("GetPolicy = (%+v, %v)", gotPol, err)
	}

	sec, err := q.InsertSecret(ctx, sqlcgen.InsertSecretParams{
		ID:           "sec-1",
		Name:         "openai",
		Placeholder:  "BOWL_SECRET_OPENAI",
		Ciphertext:   []byte("encrypted-bytes"),
		Nonce:        []byte("123456789012"),
		AllowedHosts: []string{"api.example.com"},
		HeaderNames:  []string{"Authorization"},
		CreatedAtNs:  110,
		UpdatedAtNs:  110,
	})
	if err != nil {
		t.Fatalf("InsertSecret: %v", err)
	}
	if !bytes.Equal(sec.Ciphertext, []byte("encrypted-bytes")) {
		t.Fatalf("unexpected secret ciphertext: %x", sec.Ciphertext)
	}

	if err := q.BindPolicySecret(ctx, sqlcgen.BindPolicySecretParams{
		PolicyID:    "pol-1",
		SecretID:    "sec-1",
		CreatedAtNs: 120,
	}); err != nil {
		t.Fatalf("BindPolicySecret: %v", err)
	}

	secIDs, err := q.ListPolicySecretIDs(ctx, "pol-1")
	if err != nil || !slices.Equal(secIDs, []string{"sec-1"}) {
		t.Fatalf("ListPolicySecretIDs = (%v, %v)", secIDs, err)
	}

	boundSecs, err := q.ListPolicySecrets(ctx, "pol-1")
	if err != nil || len(boundSecs) != 1 || boundSecs[0].ID != "sec-1" {
		t.Fatalf("ListPolicySecrets = (%+v, %v)", boundSecs, err)
	}

	ev, err := q.InsertAuditEvent(ctx, sqlcgen.InsertAuditEventParams{
		SandboxID:      "sb-1",
		PolicyID:       "pol-1",
		Protocol:       "https_mitm",
		Method:         "POST",
		Host:           "api.example.com",
		Port:           443,
		ResolvedIp:     "203.0.113.10",
		Path:           "/v1/chat",
		Decision:       "allow",
		Reason:         "domain_allowed",
		StatusCode:     200,
		SecretInjected: true,
		SecretIds:      []string{"sec-1"},
		BytesSent:      128,
		BytesReceived:  512,
		DurationMs:     12,
		CreatedAtNs:    200,
	})
	if err != nil {
		t.Fatalf("InsertAuditEvent: %v", err)
	}
	if ev.ID <= 0 || !ev.SecretInjected {
		t.Fatalf("unexpected audit event: %+v", ev)
	}

	events, err := q.ListAuditEvents(ctx, sqlcgen.ListAuditEventsParams{
		SandboxID: "sb-1",
		Decision:  "allow",
		RowLimit:  10,
		RowOffset: 0,
	})
	if err != nil || len(events) != 1 || events[0].ID != ev.ID {
		t.Fatalf("ListAuditEvents = (%+v, %v)", events, err)
	}

	unbound, err := q.UnbindPolicySecret(ctx, sqlcgen.UnbindPolicySecretParams{
		PolicyID: "pol-1",
		SecretID: "sec-1",
	})
	if err != nil || unbound != 1 {
		t.Fatalf("UnbindPolicySecret = (%d, %v)", unbound, err)
	}

	deletedSec, err := q.DeleteSecret(ctx, "sec-1")
	if err != nil || deletedSec != 1 {
		t.Fatalf("DeleteSecret = (%d, %v)", deletedSec, err)
	}
	deletedPol, err := q.DeletePolicy(ctx, "pol-1")
	if err != nil || deletedPol != 1 {
		t.Fatalf("DeletePolicy = (%d, %v)", deletedPol, err)
	}
}
