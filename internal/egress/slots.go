package egress

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"time"
)

type SlotTableOptions struct {
	Now             func() time.Time
	MaxTrackedStats int
}

type activeFlow struct {
	cancel context.CancelFunc
	closer io.Closer
}

type dnsTokenBucket struct {
	tokens   float64
	capacity float64
	rate     float64
	lastRef  time.Time
}

func newDNSTokenBucket(qps int, now time.Time) *dnsTokenBucket {
	capVal := float64(max(qps, 1))
	return &dnsTokenBucket{
		tokens:   capVal,
		capacity: capVal,
		rate:     capVal,
		lastRef:  now,
	}
}

func (b *dnsTokenBucket) allow(now time.Time) bool {
	if now.After(b.lastRef) {
		elapsed := now.Sub(b.lastRef).Seconds()
		b.tokens = min(b.capacity, b.tokens+elapsed*b.rate)
		b.lastRef = now
	}
	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}

type slotState struct {
	sandboxUID string
	generation uint64
	policy     Policy
	compiled   *CompiledPolicy
	addrs      []netip.Addr
	flows      map[uint64]activeFlow
	dnsBucket  *dnsTokenBucket
	dnsCache   map[netip.Addr]string
	dnsOrder   []netip.Addr
}

type SlotTable struct {
	mu              sync.Mutex
	nowFn           func() time.Time
	maxTrackedStats int
	nextFlowID      uint64
	byAddr          map[netip.Addr]*slotState
	stats           map[string]*DenialStats
	statsOrder      []string
}

func NewSlotTable(opts SlotTableOptions) *SlotTable {
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	maxStats := opts.MaxTrackedStats
	if maxStats <= 0 {
		maxStats = DefaultMaxTrackedStats
	}
	return &SlotTable{
		nowFn:           nowFn,
		maxTrackedStats: maxStats,
		byAddr:          make(map[netip.Addr]*slotState),
		stats:           make(map[string]*DenialStats),
	}
}

func parseBindingAddrs(ipv4Raw, ipv6Raw string) ([]netip.Addr, error) {
	var addrs []netip.Addr
	if s := strings.TrimSpace(ipv4Raw); s != "" {
		a, err := netip.ParseAddr(s)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid slot_ipv4 %q: %w", ErrInvalidConfig, s, err)
		}
		a = a.Unmap()
		if !a.Is4() {
			return nil, fmt.Errorf("%w: slot_ipv4 %q is not IPv4", ErrInvalidConfig, s)
		}
		addrs = append(addrs, a)
	}
	if s := strings.TrimSpace(ipv6Raw); s != "" {
		a, err := netip.ParseAddr(s)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid slot_ipv6 %q: %w", ErrInvalidConfig, s, err)
		}
		if !a.Is6() || a.Is4In6() {
			return nil, fmt.Errorf("%w: slot_ipv6 %q is not IPv6", ErrInvalidConfig, s)
		}
		addrs = append(addrs, a)
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("%w: binding requires slot_ipv4 or slot_ipv6", ErrInvalidConfig)
	}
	return addrs, nil
}

func (t *SlotTable) UpsertSlot(binding SlotBinding) error {
	addrs, err := parseBindingAddrs(binding.SlotIPv4, binding.SlotIPv6)
	if err != nil {
		return err
	}
	if strings.TrimSpace(binding.SandboxInstanceUID) == "" {
		return fmt.Errorf("%w: sandbox_instance_uid is required", ErrInvalidConfig)
	}
	compiled, err := binding.Policy.Compile()
	if err != nil {
		return err
	}

	var toClose []activeFlow

	t.mu.Lock()
	for _, addr := range addrs {
		if existing, ok := t.byAddr[addr]; ok {
			if binding.Generation < existing.generation {
				t.mu.Unlock()
				return fmt.Errorf("%w: slot %s generation %d < current %d", ErrStaleGeneration, addr, binding.Generation, existing.generation)
			}
		}
	}

	now := t.nowFn()
	var reused *slotState
	for _, addr := range addrs {
		if existing, ok := t.byAddr[addr]; ok {
			if existing.sandboxUID == binding.SandboxInstanceUID && existing.generation == binding.Generation {
				reused = existing
			} else {
				toClose = append(toClose, t.detachStateLocked(existing)...)
			}
		}
	}

	if reused != nil {
		reused.policy = binding.Policy
		reused.compiled = compiled
		reused.dnsBucket = newDNSTokenBucket(compiled.MaxDNSQPS(), now)
		for _, oldAddr := range reused.addrs {
			delete(t.byAddr, oldAddr)
		}
		reused.addrs = addrs
		for _, addr := range addrs {
			t.byAddr[addr] = reused
		}
	} else {
		st := &slotState{
			sandboxUID: binding.SandboxInstanceUID,
			generation: binding.Generation,
			policy:     binding.Policy,
			compiled:   compiled,
			addrs:      addrs,
			flows:      make(map[uint64]activeFlow),
			dnsBucket:  newDNSTokenBucket(compiled.MaxDNSQPS(), now),
			dnsCache:   make(map[netip.Addr]string),
		}
		for _, addr := range addrs {
			t.byAddr[addr] = st
		}
	}
	t.mu.Unlock()

	closeFlows(toClose)
	return nil
}

func (t *SlotTable) BatchUpsertSlots(bindings []SlotBinding) error {
	for i := range bindings {
		if err := t.UpsertSlot(bindings[i]); err != nil {
			return err
		}
	}
	return nil
}

func (t *SlotTable) DeregisterSlot(req DeregisterSlotRequest) error {
	addrs, err := parseBindingAddrs(req.SlotIPv4, req.SlotIPv6)
	if err != nil {
		return err
	}

	var toClose []activeFlow

	t.mu.Lock()
	seen := make(map[*slotState]struct{})
	for _, addr := range addrs {
		st, ok := t.byAddr[addr]
		if !ok {
			continue
		}
		if _, already := seen[st]; already {
			continue
		}
		seen[st] = struct{}{}
		if req.Generation > 0 && req.Generation < st.generation {
			t.mu.Unlock()
			return fmt.Errorf("%w: deregister slot %s generation %d < current %d", ErrStaleGeneration, addr, req.Generation, st.generation)
		}
		toClose = append(toClose, t.detachStateLocked(st)...)
	}
	t.mu.Unlock()

	closeFlows(toClose)
	return nil
}

func (t *SlotTable) ResyncSlots(bindings []SlotBinding) error {
	type parsedBinding struct {
		binding  SlotBinding
		addrs    []netip.Addr
		compiled *CompiledPolicy
	}
	parsed := make([]parsedBinding, 0, len(bindings))
	for i := range bindings {
		b := &bindings[i]
		addrs, err := parseBindingAddrs(b.SlotIPv4, b.SlotIPv6)
		if err != nil {
			return err
		}
		if strings.TrimSpace(b.SandboxInstanceUID) == "" {
			return fmt.Errorf("%w: sandbox_instance_uid is required", ErrInvalidConfig)
		}
		compiled, err := b.Policy.Compile()
		if err != nil {
			return err
		}
		parsed = append(parsed, parsedBinding{binding: *b, addrs: addrs, compiled: compiled})
	}

	t.mu.Lock()
	now := t.nowFn()
	keep := make(map[*slotState]struct{})
	nextByAddr := make(map[netip.Addr]*slotState, len(parsed)*2)

	for i := range parsed {
		item := &parsed[i]
		var reused *slotState
		for _, addr := range item.addrs {
			if existing, ok := t.byAddr[addr]; ok && existing.sandboxUID == item.binding.SandboxInstanceUID && existing.generation == item.binding.Generation {
				reused = existing
				break
			}
		}
		if reused != nil {
			reused.policy = item.binding.Policy
			reused.compiled = item.compiled
			reused.addrs = item.addrs
			reused.dnsBucket = newDNSTokenBucket(item.compiled.MaxDNSQPS(), now)
			keep[reused] = struct{}{}
			for _, addr := range item.addrs {
				nextByAddr[addr] = reused
			}
			continue
		}
		st := &slotState{
			sandboxUID: item.binding.SandboxInstanceUID,
			generation: item.binding.Generation,
			policy:     item.binding.Policy,
			compiled:   item.compiled,
			addrs:      item.addrs,
			flows:      make(map[uint64]activeFlow),
			dnsBucket:  newDNSTokenBucket(item.compiled.MaxDNSQPS(), now),
			dnsCache:   make(map[netip.Addr]string),
		}
		for _, addr := range item.addrs {
			nextByAddr[addr] = st
		}
	}

	var toClose []activeFlow
	seen := make(map[*slotState]struct{})
	for _, old := range t.byAddr {
		if _, kept := keep[old]; kept {
			continue
		}
		if _, visited := seen[old]; visited {
			continue
		}
		seen[old] = struct{}{}
		for _, f := range old.flows {
			toClose = append(toClose, f)
		}
		old.flows = make(map[uint64]activeFlow)
	}
	t.byAddr = nextByAddr
	t.mu.Unlock()

	closeFlows(toClose)
	return nil
}

func (t *SlotTable) Lookup(addr netip.Addr) (SlotSnapshot, bool) {
	if !addr.IsValid() {
		return SlotSnapshot{}, false
	}
	addr = addr.Unmap()
	t.mu.Lock()
	defer t.mu.Unlock()
	st, ok := t.byAddr[addr]
	if !ok {
		return SlotSnapshot{}, false
	}
	return SlotSnapshot{
		SlotIP:             addr,
		SandboxInstanceUID: st.sandboxUID,
		Generation:         st.generation,
		Policy:             st.policy,
		Compiled:           st.compiled,
	}, true
}

func (t *SlotTable) AcquireConn(addr netip.Addr, generation uint64, cancel context.CancelFunc, closer io.Closer) (func(), error) {
	if !addr.IsValid() {
		return nil, ErrUnknownSlot
	}
	addr = addr.Unmap()
	t.mu.Lock()
	defer t.mu.Unlock()

	st, ok := t.byAddr[addr]
	if !ok {
		return nil, ErrUnknownSlot
	}
	if st.generation != generation {
		return nil, ErrStaleGeneration
	}
	if len(st.flows) >= st.compiled.MaxConns() {
		return nil, ErrRateLimited
	}

	t.nextFlowID++
	flowID := t.nextFlowID
	st.flows[flowID] = activeFlow{cancel: cancel, closer: closer}

	var once sync.Once
	return func() {
		once.Do(func() {
			t.mu.Lock()
			delete(st.flows, flowID)
			t.mu.Unlock()
		})
	}, nil
}

func (t *SlotTable) AllowDNS(addr netip.Addr, generation uint64) bool {
	if !addr.IsValid() {
		return false
	}
	addr = addr.Unmap()
	t.mu.Lock()
	defer t.mu.Unlock()

	st, ok := t.byAddr[addr]
	if !ok || st.generation != generation {
		return false
	}
	return st.dnsBucket.allow(t.nowFn())
}

func (t *SlotTable) RememberResolvedDomain(slotAddr netip.Addr, generation uint64, resolvedIP netip.Addr, domain string) {
	if !slotAddr.IsValid() || !resolvedIP.IsValid() {
		return
	}
	slotAddr = slotAddr.Unmap()
	resolvedIP = resolvedIP.Unmap()
	norm := normalizeDomain(domain)
	if norm == "" {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	st, ok := t.byAddr[slotAddr]
	if !ok || st.generation != generation {
		return
	}
	if _, exists := st.dnsCache[resolvedIP]; !exists {
		if len(st.dnsOrder) >= DefaultMaxDNSCachePerSlot {
			evict := st.dnsOrder[0]
			st.dnsOrder = st.dnsOrder[1:]
			delete(st.dnsCache, evict)
		}
		st.dnsOrder = append(st.dnsOrder, resolvedIP)
	}
	st.dnsCache[resolvedIP] = norm
}

func (t *SlotTable) LookupResolvedDomain(slotAddr netip.Addr, generation uint64, dstIP netip.Addr) string {
	if !slotAddr.IsValid() || !dstIP.IsValid() {
		return ""
	}
	slotAddr = slotAddr.Unmap()
	dstIP = dstIP.Unmap()
	t.mu.Lock()
	defer t.mu.Unlock()

	st, ok := t.byAddr[slotAddr]
	if !ok || st.generation != generation {
		return ""
	}
	return st.dnsCache[dstIP]
}

func (t *SlotTable) RecordDenial(sandboxInstanceUID string, generation uint64, reason DenialReason, target string) {
	key := strings.TrimSpace(sandboxInstanceUID)
	if key == "" {
		key = "_unknown"
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	rec, ok := t.stats[key]
	if !ok {
		if len(t.statsOrder) >= t.maxTrackedStats {
			evict := t.statsOrder[0]
			t.statsOrder = t.statsOrder[1:]
			delete(t.stats, evict)
		}
		rec = &DenialStats{
			SandboxInstanceUID: key,
			Counts:             make(map[DenialReason]uint64),
		}
		t.stats[key] = rec
		t.statsOrder = append(t.statsOrder, key)
	}
	rec.Generation = generation
	rec.LastReason = reason
	rec.LastTarget = target
	rec.LastAt = t.nowFn()
	rec.Counts[reason]++
}

func (t *SlotTable) GetDenialStats(sandboxInstanceUID string) []DenialStats {
	t.mu.Lock()
	defer t.mu.Unlock()

	clone := func(src *DenialStats) DenialStats {
		counts := make(map[DenialReason]uint64, len(src.Counts))
		maps.Copy(counts, src.Counts)
		return DenialStats{
			SandboxInstanceUID: src.SandboxInstanceUID,
			Generation:         src.Generation,
			LastReason:         src.LastReason,
			LastTarget:         src.LastTarget,
			LastAt:             src.LastAt,
			Counts:             counts,
		}
	}

	filter := strings.TrimSpace(sandboxInstanceUID)
	if filter != "" {
		rec, ok := t.stats[filter]
		if !ok {
			return nil
		}
		return []DenialStats{clone(rec)}
	}

	keys := make([]string, 0, len(t.stats))
	for k := range t.stats {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	out := make([]DenialStats, 0, len(keys))
	for _, k := range keys {
		out = append(out, clone(t.stats[k]))
	}
	return out
}

func (t *SlotTable) CloseAllFlows() {
	t.mu.Lock()
	var toClose []activeFlow
	seen := make(map[*slotState]struct{})
	for _, st := range t.byAddr {
		if _, visited := seen[st]; visited {
			continue
		}
		seen[st] = struct{}{}
		for _, f := range st.flows {
			toClose = append(toClose, f)
		}
		st.flows = make(map[uint64]activeFlow)
	}
	t.mu.Unlock()

	closeFlows(toClose)
}

func (t *SlotTable) detachStateLocked(st *slotState) []activeFlow {
	for _, addr := range st.addrs {
		if cur, ok := t.byAddr[addr]; ok && cur == st {
			delete(t.byAddr, addr)
		}
	}
	toClose := make([]activeFlow, 0, len(st.flows))
	for _, f := range st.flows {
		toClose = append(toClose, f)
	}
	st.flows = make(map[uint64]activeFlow)
	return toClose
}

func closeFlows(flows []activeFlow) {
	for _, f := range flows {
		if f.cancel != nil {
			f.cancel()
		}
		if f.closer != nil {
			_ = f.closer.Close()
		}
	}
}
