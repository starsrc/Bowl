package egress_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/egress"
)

func TestManagerRequiresIsolatorAndActivatesProxyPort(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	if _, err := egress.NewManager(ctx, egress.ManagerOptions{}); !errors.Is(err, egress.ErrInvalidInput) {
		t.Errorf("NewManager without isolator = %v, want ErrInvalidInput", err)
	}

	t.Run("activate_and_detach", func(t *testing.T) {
		rec := newRecordingIsolator(nil)
		mgr := newTestManager(t, egress.ManagerOptions{Isolator: rec})
		att, err := mgr.Attach(ctx, egress.AttachOptions{SandboxID: "sb-act-ok"})
		if err != nil {
			t.Fatalf("Attach: %v", err)
		}
		gotPort := uint16(serverPort(t, att.ProxyURL))
		if activated := rec.ActivatedPort("sb-act-ok"); activated != gotPort || gotPort == 0 {
			t.Errorf("activated port = %d, want %d", activated, gotPort)
		}
		if err := mgr.Detach(ctx, "sb-act-ok"); err != nil {
			t.Fatalf("Detach: %v", err)
		}
		wantCalls := []string{"setup:sb-act-ok", "activate:sb-act-ok", "teardown:sb-act-ok"}
		if got := rec.Calls(); !slices.Equal(got, wantCalls) {
			t.Errorf("isolator calls = %v, want %v", got, wantCalls)
		}
	})

	t.Run("rollback_on_activate_error", func(t *testing.T) {
		boom := errors.New("bpf map update failed")
		failRec := newRecordingIsolator(boom)
		mgr := newTestManager(t, egress.ManagerOptions{Isolator: failRec})
		if _, err := mgr.Attach(ctx, egress.AttachOptions{SandboxID: "sb-act-fail"}); !errors.Is(err, boom) {
			t.Fatalf("Attach with Activate failure = %v, want %v", err, boom)
		}
		if err := mgr.Detach(ctx, "sb-act-fail"); !errors.Is(err, egress.ErrNotAttached) {
			t.Errorf("Detach after failed Attach = %v, want ErrNotAttached", err)
		}
		wantCalls := []string{"setup:sb-act-fail", "activate:sb-act-fail", "teardown:sb-act-fail"}
		if got := failRec.Calls(); !slices.Equal(got, wantCalls) {
			t.Errorf("rollback calls = %v, want %v", got, wantCalls)
		}
	})
}

func TestSecretValidationRequiresHeaderNamesAndPlaceholderLength(t *testing.T) {
	t.Parallel()

	mgr := newTestManager(t, egress.ManagerOptions{
		Isolator: egress.NewLoopbackIsolator(),
	})

	cases := []struct {
		name   string
		secret egress.InlineSecret
	}{
		{
			name: "empty_header_names",
			secret: egress.InlineSecret{
				Name:         "k1",
				Placeholder:  "BOWL_LONG_PLACEHOLDER",
				Value:        "secret-value",
				AllowedHosts: []string{"api.example.com"},
			},
		},
		{
			name: "short_placeholder",
			secret: egress.InlineSecret{
				Name:         "k2",
				Placeholder:  "SHORT",
				Value:        "secret-value",
				AllowedHosts: []string{"api.example.com"},
				HeaderNames:  []string{"Authorization"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := mgr.Attach(t.Context(), egress.AttachOptions{
				SandboxID:     "sb-" + tc.name,
				InlineSecrets: []egress.InlineSecret{tc.secret},
			})
			if !errors.Is(err, egress.ErrInvalidInput) {
				t.Errorf("Attach(%s) = %v, want ErrInvalidInput", tc.name, err)
			}
		})
	}
}
