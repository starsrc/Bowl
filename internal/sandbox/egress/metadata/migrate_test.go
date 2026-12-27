package metadata_test

import (
	"bytes"
	"slices"
	"testing"

	"github.com/starsrc/bowl/internal/pgmigrate/migratetest"
	"github.com/starsrc/bowl/internal/pgtest"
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
	ctx := t.Context()
	if err := metadata.Migrate(ctx, pool); err != nil {
		t.Fatalf("metadata.Migrate() error = %v", err)
	}

	q := sqlcgen.New(pool)

	pol, err := q.InsertPolicy(ctx, sqlcgen.InsertPolicyParams{
		ID:             "pol-1",
		Name:           "default-policy",
		DefaultAction:  "deny",
		AllowDomains:   []string{"api.example.com", "*.github.com"},
		DenyDomains:    []string{"evil.github.com"},
		AllowCIDRs:     []string{"203.0.113.0/24"},
		DenyCIDRs:      []string{"198.51.100.0/24"},
		AllowedPorts:   []int32{80, 443},
		DenyPrivateIPs: true,
		CreatedAtNs:    100,
		UpdatedAtNs:    100,
	})
	if err != nil {
		t.Fatalf("InsertPolicy(pol-1) error = %v", err)
	}
	if pol.ID != "pol-1" || pol.DefaultAction != "deny" || !pol.DenyPrivateIPs {
		t.Errorf("InsertPolicy(pol-1) = %+v, want id=pol-1 defaultAction=deny denyPrivateIPs=true", pol)
	}

	gotPol, err := q.GetPolicy(ctx, "pol-1")
	if err != nil {
		t.Fatalf("GetPolicy(pol-1) error = %v", err)
	}
	if want := []string{"api.example.com", "*.github.com"}; !slices.Equal(gotPol.AllowDomains, want) {
		t.Errorf("GetPolicy(pol-1).AllowDomains = %v, want %v", gotPol.AllowDomains, want)
	}

	updatedPol, err := q.UpdatePolicy(ctx, sqlcgen.UpdatePolicyParams{
		ID:             "pol-1",
		Name:           "updated-policy",
		DefaultAction:  "allow",
		AllowDomains:   []string{"api.example.com"},
		DenyDomains:    []string{"bad.example.com"},
		AllowCIDRs:     []string{"203.0.113.0/25"},
		DenyCIDRs:      []string{"198.51.100.0/25"},
		AllowedPorts:   []int32{443},
		DenyPrivateIPs: false,
		UpdatedAtNs:    150,
	})
	if err != nil {
		t.Fatalf("UpdatePolicy(pol-1) error = %v", err)
	}
	if updatedPol.Name != "updated-policy" || updatedPol.DefaultAction != "allow" || updatedPol.DenyPrivateIPs || updatedPol.UpdatedAtNs != 150 {
		t.Errorf("UpdatePolicy(pol-1) = %+v, want name=updated-policy defaultAction=allow denyPrivateIPs=false updatedAtNs=150", updatedPol)
	}

	allPols, err := q.ListPolicies(ctx)
	if err != nil {
		t.Fatalf("ListPolicies() error = %v", err)
	}
	if len(allPols) != 1 || allPols[0].ID != "pol-1" || allPols[0].Name != "updated-policy" {
		t.Errorf("ListPolicies() = %+v, want [pol-1(updated-policy)]", allPols)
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
		t.Fatalf("InsertSecret(sec-1) error = %v", err)
	}
	if !bytes.Equal(sec.Ciphertext, []byte("encrypted-bytes")) {
		t.Errorf("InsertSecret(sec-1).Ciphertext = %x, want %x", sec.Ciphertext, []byte("encrypted-bytes"))
	}

	secMetaOnly, err := q.UpdateSecret(ctx, sqlcgen.UpdateSecretParams{
		ID:           "sec-1",
		Name:         "openai-renamed",
		Placeholder:  "BOWL_SECRET_OPENAI",
		Ciphertext:   nil,
		Nonce:        nil,
		AllowedHosts: []string{"api.example.com"},
		HeaderNames:  []string{"Authorization"},
		UpdatedAtNs:  115,
	})
	if err != nil {
		t.Fatalf("UpdateSecret(sec-1, metadata-only) error = %v", err)
	}
	if secMetaOnly.Name != "openai-renamed" {
		t.Errorf("UpdateSecret(metadata-only).Name = %q, want %q", secMetaOnly.Name, "openai-renamed")
	}
	if !bytes.Equal(secMetaOnly.Ciphertext, []byte("encrypted-bytes")) {
		t.Errorf("UpdateSecret(metadata-only).Ciphertext = %x, want preserved %x", secMetaOnly.Ciphertext, []byte("encrypted-bytes"))
	}
	if !bytes.Equal(secMetaOnly.Nonce, []byte("123456789012")) {
		t.Errorf("UpdateSecret(metadata-only).Nonce = %x, want preserved %x", secMetaOnly.Nonce, []byte("123456789012"))
	}

	secRotated, err := q.UpdateSecret(ctx, sqlcgen.UpdateSecretParams{
		ID:           "sec-1",
		Name:         "openai-rotated",
		Placeholder:  "BOWL_SECRET_OPENAI",
		Ciphertext:   []byte("rotated-bytes"),
		Nonce:        []byte("abcdefghijkl"),
		AllowedHosts: []string{"api.example.com"},
		HeaderNames:  []string{"Authorization"},
		UpdatedAtNs:  118,
	})
	if err != nil {
		t.Fatalf("UpdateSecret(sec-1, rotate) error = %v", err)
	}
	if !bytes.Equal(secRotated.Ciphertext, []byte("rotated-bytes")) {
		t.Errorf("UpdateSecret(rotate).Ciphertext = %x, want %x", secRotated.Ciphertext, []byte("rotated-bytes"))
	}
	if !bytes.Equal(secRotated.Nonce, []byte("abcdefghijkl")) {
		t.Errorf("UpdateSecret(rotate).Nonce = %x, want %x", secRotated.Nonce, []byte("abcdefghijkl"))
	}

	if err := q.BindPolicySecret(ctx, sqlcgen.BindPolicySecretParams{
		PolicyID:    "pol-1",
		SecretID:    "sec-1",
		CreatedAtNs: 120,
	}); err != nil {
		t.Fatalf("BindPolicySecret(pol-1, sec-1) error = %v", err)
	}

	secIDs, err := q.ListPolicySecretIDs(ctx, "pol-1")
	if err != nil {
		t.Fatalf("ListPolicySecretIDs(pol-1) error = %v", err)
	}
	if want := []string{"sec-1"}; !slices.Equal(secIDs, want) {
		t.Errorf("ListPolicySecretIDs(pol-1) = %v, want %v", secIDs, want)
	}

	allBindings, err := q.ListAllPolicySecretIDs(ctx)
	if err != nil {
		t.Fatalf("ListAllPolicySecretIDs() error = %v", err)
	}
	wantBindings := []sqlcgen.ListAllPolicySecretIDsRow{{PolicyID: "pol-1", SecretID: "sec-1"}}
	if !slices.Equal(allBindings, wantBindings) {
		t.Errorf("ListAllPolicySecretIDs() = %+v, want %+v", allBindings, wantBindings)
	}

	boundSecs, err := q.ListPolicySecrets(ctx, "pol-1")
	if err != nil {
		t.Fatalf("ListPolicySecrets(pol-1) error = %v", err)
	}
	if len(boundSecs) != 1 || boundSecs[0].ID != "sec-1" {
		t.Errorf("ListPolicySecrets(pol-1) = %+v, want [sec-1]", boundSecs)
	}

	ev, err := q.InsertAuditEvent(ctx, sqlcgen.InsertAuditEventParams{
		SandboxID:      "sb-1",
		PolicyID:       "pol-1",
		Protocol:       "https_mitm",
		Method:         "POST",
		Host:           "api.example.com",
		Port:           443,
		ResolvedIP:     "203.0.113.10",
		Path:           "/v1/chat",
		Decision:       "allow",
		Reason:         "domain_allowed",
		StatusCode:     200,
		SecretInjected: true,
		SecretIDs:      []string{"sec-1"},
		BytesSent:      128,
		BytesReceived:  512,
		DurationMs:     12,
		CreatedAtNs:    200,
	})
	if err != nil {
		t.Fatalf("InsertAuditEvent() error = %v", err)
	}
	if ev.ID <= 0 || !ev.SecretInjected {
		t.Errorf("InsertAuditEvent() = %+v, want id>0 secretInjected=true", ev)
	}

	events, err := q.ListAuditEvents(ctx, sqlcgen.ListAuditEventsParams{
		SandboxID: "sb-1",
		Decision:  "allow",
		RowLimit:  10,
		RowOffset: 0,
	})
	if err != nil {
		t.Fatalf("ListAuditEvents() error = %v", err)
	}
	if len(events) != 1 || events[0].ID != ev.ID {
		t.Errorf("ListAuditEvents() = %+v, want event ID %d", events, ev.ID)
	}

	unbound, err := q.UnbindPolicySecret(ctx, sqlcgen.UnbindPolicySecretParams{
		PolicyID: "pol-1",
		SecretID: "sec-1",
	})
	if err != nil {
		t.Fatalf("UnbindPolicySecret(pol-1, sec-1) error = %v", err)
	}
	if unbound != 1 {
		t.Errorf("UnbindPolicySecret(pol-1, sec-1) = %d, want 1", unbound)
	}

	deletedSec, err := q.DeleteSecret(ctx, "sec-1")
	if err != nil {
		t.Fatalf("DeleteSecret(sec-1) error = %v", err)
	}
	if deletedSec != 1 {
		t.Errorf("DeleteSecret(sec-1) = %d, want 1", deletedSec)
	}

	deletedPol, err := q.DeletePolicy(ctx, "pol-1")
	if err != nil {
		t.Fatalf("DeletePolicy(pol-1) error = %v", err)
	}
	if deletedPol != 1 {
		t.Errorf("DeletePolicy(pol-1) = %d, want 1", deletedPol)
	}
}
