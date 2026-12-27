package ingress_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/starsrc/bowl/internal/sandbox/ingress"
)

func TestSubdomainParser_Parse(t *testing.T) {
	t.Parallel()

	parser, err := ingress.NewSubdomainParser(testSandboxDomain)
	if err != nil {
		t.Fatalf("NewSubdomainParser(%q): %v", testSandboxDomain, err)
	}

	t.Run("valid", func(t *testing.T) {
		validCases := []struct {
			name string
			host string
			port uint16
			id   string
		}{
			{"basic", "8000-sb1.sandbox.example.com", 8000, "sb1"},
			{"single_char_id", "80-a.sandbox.example.com", 80, "a"},
			{"upper_and_port", "65535-SB-123-ABC.SANDBOX.EXAMPLE.COM:443", 65535, "sb-123-abc"},
			{"uuid_and_trailing_dot", "3000-550e8400-e29b-41d4-a716-446655440000.sandbox.example.com.", 3000, "550e8400-e29b-41d4-a716-446655440000"},
		}
		for _, tc := range validCases {
			t.Run(tc.name, func(t *testing.T) {
				got, err := parser.Parse(tc.host)
				if err != nil {
					t.Errorf("Parse(%q) unexpected error: %v", tc.host, err)
					return
				}
				if got.Port != tc.port || got.SandboxID != tc.id {
					t.Errorf("Parse(%q) = (%d, %q), want (%d, %q)", tc.host, got.Port, got.SandboxID, tc.port, tc.id)
				}
			})
		}
	})

	t.Run("forbidden_ports", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			host string
		}{
			{"control_5200", "5200-sb1.sandbox.example.com"},
			{"ingress_5201", "5201-sb1.sandbox.example.com"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := parser.Parse(tc.host)
				if !errors.Is(err, ingress.ErrForbiddenPort) {
					t.Errorf("Parse(%q) err = %v, want %v", tc.host, err, ingress.ErrForbiddenPort)
				}
			})
		}
	})

	t.Run("invalid", func(t *testing.T) {
		invalidCases := []struct {
			name string
			host string
		}{
			{"empty", ""},
			{"apex_only", "sandbox.example.com"},
			{"port_zero", "0-sb1.sandbox.example.com"},
			{"leading_zero_port", "08000-sb1.sandbox.example.com"},
			{"port_65536", "65536-sb1.sandbox.example.com"},
			{"port_99999", "99999-sb1.sandbox.example.com"},
			{"leading_hyphen_id", "8000--sb1.sandbox.example.com"},
			{"trailing_hyphen_id", "8000-sb1-.sandbox.example.com"},
			{"extra_subdomain_prefix", "sub.8000-sb1.sandbox.example.com"},
			{"extra_subdomain_middle", "8000-sb1.evil.sandbox.example.com"},
			{"double_dot", "8000-sb1..sandbox.example.com"},
			{"missing_dot_in_domain", "8000-sb1.sandboxxexample.com"},
			{"other_domain", "8000-sb1.other.com"},
			{"path_suffix", "8000-sb1.sandbox.example.com/path"},
			{"non_numeric_host_port", "8000-sb1.sandbox.example.com:abc"},
			{"label_too_long", "8000-" + strings.Repeat("a", 60) + ".sandbox.example.com"},
		}
		for _, tc := range invalidCases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := parser.Parse(tc.host)
				if !errors.Is(err, ingress.ErrInvalidHost) {
					t.Errorf("Parse(%q) err = %v, want %v", tc.host, err, ingress.ErrInvalidHost)
				}
			})
		}
	})
}

func TestMemoryRouteStore_RegisterValidation(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name    string
		route   ingress.Route
		wantErr error
	}{
		{
			name: "reserved_control_port",
			route: ingress.Route{
				SandboxID:    "sb1",
				ExposedPorts: map[uint16]struct{}{5200: {}},
				Public:       true,
			},
			wantErr: ingress.ErrForbiddenPort,
		},
		{
			name: "reserved_ingress_port",
			route: ingress.Route{
				SandboxID:    "sb1",
				ExposedPorts: map[uint16]struct{}{5201: {}},
				Public:       true,
			},
			wantErr: ingress.ErrForbiddenPort,
		},
		{
			name: "zero_port_precedes_reserved",
			route: ingress.Route{
				SandboxID:    "sb1",
				ExposedPorts: map[uint16]struct{}{0: {}, 5200: {}},
				Public:       true,
			},
			wantErr: ingress.ErrInvalidInput,
		},
		{
			name: "short_auth_secret",
			route: ingress.Route{
				SandboxID:    "sb1",
				ExposedPorts: map[uint16]struct{}{8000: {}},
				Public:       false,
				AuthSecret:   []byte("too-short"),
			},
			wantErr: ingress.ErrInvalidInput,
		},
		{
			name: "dotted_sandbox_id",
			route: ingress.Route{
				SandboxID:    "bad.id",
				ExposedPorts: map[uint16]struct{}{8000: {}},
				Public:       true,
			},
			wantErr: ingress.ErrInvalidInput,
		},
	}

	store := ingress.NewMemoryRouteStore()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := store.Register(tc.route)
			if !errors.Is(err, tc.wantErr) {
				t.Errorf("Register(%+v) err = %v, want %v", tc.route, err, tc.wantErr)
			}
		})
	}
}
