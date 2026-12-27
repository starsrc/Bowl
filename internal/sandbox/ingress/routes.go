package ingress

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
)

const (
	ReservedControlPort = uint16(agentproto.DefaultPort)
	ReservedIngressPort = uint16(agentproto.IngressPort)

	DefaultMaxConns = 64
)

var (
	ErrInvalidInput  = errors.New("ingress: invalid input")
	ErrForbiddenPort = fmt.Errorf("ingress: ports %d and %d are reserved", ReservedControlPort, ReservedIngressPort)
)

type Route struct {
	SandboxID      string
	ExposedPorts   map[uint16]struct{}
	Public         bool
	AuthSecret     []byte
	MaxConns       int
	MaxBytesPerSec int64
}

type RouteStore interface {
	Register(route Route) error
	Unregister(sandboxID string)
	Lookup(sandboxID string) (Route, bool)
}

type evictHookRegistrar interface {
	addEvictHook(fn func(sandboxID string))
}

type MemoryRouteStore struct {
	mu     sync.RWMutex
	routes map[string]Route
	hooks  []func(sandboxID string)
}

func NewMemoryRouteStore() *MemoryRouteStore {
	return &MemoryRouteStore{
		routes: make(map[string]Route),
	}
}

func (s *MemoryRouteStore) addEvictHook(fn func(sandboxID string)) {
	if fn == nil {
		return
	}
	s.mu.Lock()
	s.hooks = append(s.hooks, fn)
	s.mu.Unlock()
}

func (s *MemoryRouteStore) snapshotHooksLocked() []func(sandboxID string) {
	if len(s.hooks) == 0 {
		return nil
	}
	return slices.Clone(s.hooks)
}

func (s *MemoryRouteStore) Register(route Route) error {
	if err := ValidateRoute(route); err != nil {
		return err
	}
	normalized := cloneRoute(route)
	if normalized.MaxConns == 0 {
		normalized.MaxConns = DefaultMaxConns
	}

	s.mu.Lock()
	if s.routes == nil {
		s.routes = make(map[string]Route)
	}
	_, existed := s.routes[normalized.SandboxID]
	s.routes[normalized.SandboxID] = normalized
	var hooks []func(string)
	if existed {
		hooks = s.snapshotHooksLocked()
	}
	s.mu.Unlock()

	for _, fn := range hooks {
		fn(normalized.SandboxID)
	}
	return nil
}

func (s *MemoryRouteStore) Unregister(sandboxID string) {
	s.mu.Lock()
	delete(s.routes, sandboxID)
	hooks := s.snapshotHooksLocked()
	s.mu.Unlock()

	for _, fn := range hooks {
		fn(sandboxID)
	}
}

func (s *MemoryRouteStore) Lookup(sandboxID string) (Route, bool) {
	s.mu.RLock()
	r, ok := s.routes[sandboxID]
	s.mu.RUnlock()
	if !ok {
		return Route{}, false
	}
	return cloneRoute(r), true
}

func ValidateRoute(r Route) error {
	if !isValidSandboxID(r.SandboxID) {
		return fmt.Errorf("%w: invalid sandbox id %q", ErrInvalidInput, r.SandboxID)
	}
	if _, ok := r.ExposedPorts[0]; ok {
		return fmt.Errorf("%w: exposed port must not be 0", ErrInvalidInput)
	}
	if _, ok := r.ExposedPorts[ReservedControlPort]; ok {
		return ErrForbiddenPort
	}
	if _, ok := r.ExposedPorts[ReservedIngressPort]; ok {
		return ErrForbiddenPort
	}
	if !r.Public && len(r.AuthSecret) < MinAuthSecretBytes {
		return fmt.Errorf("%w: private route requires auth secret >= %d bytes", ErrInvalidInput, MinAuthSecretBytes)
	}
	if r.MaxConns < 0 {
		return fmt.Errorf("%w: max_conns must be >= 0", ErrInvalidInput)
	}
	if r.MaxBytesPerSec < 0 {
		return fmt.Errorf("%w: max_bytes_per_sec must be >= 0", ErrInvalidInput)
	}
	return nil
}

func cloneRoute(r Route) Route {
	out := r
	out.ExposedPorts = maps.Clone(r.ExposedPorts)
	out.AuthSecret = slices.Clone(r.AuthSecret)
	return out
}

func isReservedPort(port uint16) bool {
	return port == ReservedControlPort || port == ReservedIngressPort
}

func isPortAllowed(r Route, port uint16) bool {
	if port == 0 || isReservedPort(port) {
		return false
	}
	_, ok := r.ExposedPorts[port]
	return ok
}
