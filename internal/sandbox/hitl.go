package sandbox

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
)

type HITLRequest struct {
	SandboxID          string
	SandboxInstanceUID uuid.UUID
	Generation         uint64
	TargetHost         string
	Port               uint16
	Method             string
	Path               string
	Action             HITLAction
	Timeout            time.Duration
	Timestamp          time.Time
}

type HITLDecision struct {
	ApprovalID string
	Approved   bool
	Reason     string
	TimedOut   bool
}

type ApprovalStatus string

const (
	ApprovalStatusPending  ApprovalStatus = "pending"
	ApprovalStatusApproved ApprovalStatus = "approved"
	ApprovalStatusDenied   ApprovalStatus = "denied"
	ApprovalStatusTimedOut ApprovalStatus = "timed_out"
)

type PendingApproval struct {
	ApprovalID         string
	SandboxID          string
	SandboxInstanceUID uuid.UUID
	TargetHost         string
	Port               uint16
	Method             string
	Path               string
	Status             ApprovalStatus
	Reason             string
	CreatedAt          time.Time
	ExpiresAt          time.Time
	ResolvedAt         time.Time
}

type hitlEntry struct {
	approval   PendingApproval
	decisionCh chan HITLDecision
	resolved   bool
}

func matchHITLDomainPattern(pattern, host string) bool {
	p := strings.ToLower(strings.TrimSpace(pattern))
	h := strings.ToLower(strings.TrimSpace(host))
	if p == "" || h == "" {
		return false
	}
	if p == "*" {
		return true
	}
	if strings.HasPrefix(p, "*.") {
		suffix := p[1:]
		return strings.HasSuffix(h, suffix) && len(h) > len(suffix)
	}
	return p == h
}

func matchHITLRule(rules []HITLRule, host string) (HITLRule, bool) {
	for i := range rules {
		for _, pat := range rules[i].DomainPatterns {
			if matchHITLDomainPattern(pat, host) {
				return rules[i], true
			}
		}
	}
	return HITLRule{}, false
}

func (m *Manager) resolveHITLPolicy(ctx context.Context, req HITLRequest) (sandboxID string, action HITLAction, timeout time.Duration, err error) {
	sandboxID = strings.TrimSpace(req.SandboxID)
	var rules []HITLRule
	if sandboxID != "" {
		m.mu.Lock()
		if inst, ok := m.active[sandboxID]; ok {
			rules = inst.hitlRules
		}
		m.mu.Unlock()
	}
	if (sandboxID == "" || len(rules) == 0) && req.SandboxInstanceUID != uuid.Nil {
		if rec, gErr := m.opts.ComputeStore.Get(ctx, req.SandboxInstanceUID); gErr == nil {
			if sandboxID == "" {
				sandboxID = rec.SandboxID
			}
			if len(rules) == 0 {
				rules = hitlRulesFromRecords(rec.HITLRules)
			}
		}
	}

	action = HITLAction(strings.ToLower(strings.TrimSpace(string(req.Action))))
	timeout = req.Timeout
	if action != "" {
		if action != HITLActionDeny && action != HITLActionWait {
			return "", "", 0, fmt.Errorf("%w: invalid hitl action %q", ErrInvalidRequest, req.Action)
		}
	} else if matched, ok := matchHITLRule(rules, req.TargetHost); ok {
		if matched.Action != "" {
			action = matched.Action
		}
		if timeout <= 0 && matched.Timeout > 0 {
			timeout = matched.Timeout
		}
	}
	if action == "" {
		action = m.opts.HITLDefaultAction
	}
	if timeout <= 0 {
		timeout = m.opts.HITLTimeout
	}
	return sandboxID, action, timeout, nil
}

func (m *Manager) EvaluateHITL(ctx context.Context, req HITLRequest) (HITLDecision, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return HITLDecision{Approved: false, Reason: "hitl request canceled", TimedOut: errors.Is(err, context.DeadlineExceeded)}, err
	}

	sandboxID, action, timeout, err := m.resolveHITLPolicy(ctx, req)
	if err != nil {
		return HITLDecision{}, err
	}
	if action == HITLActionDeny {
		return HITLDecision{
			Approved: false,
			Reason:   "denied by hitl policy",
		}, nil
	}

	uid, err := uuid.NewV7()
	if err != nil {
		return HITLDecision{}, fmt.Errorf("generate hitl approval id: %w", err)
	}
	approvalID := uid.String()

	now := m.now().UTC()
	entry := &hitlEntry{
		approval: PendingApproval{
			ApprovalID:         approvalID,
			SandboxID:          sandboxID,
			SandboxInstanceUID: req.SandboxInstanceUID,
			TargetHost:         strings.TrimSpace(req.TargetHost),
			Port:               req.Port,
			Method:             strings.TrimSpace(req.Method),
			Path:               strings.TrimSpace(req.Path),
			Status:             ApprovalStatusPending,
			CreatedAt:          now,
			ExpiresAt:          now.Add(timeout),
		},
		decisionCh: make(chan HITLDecision, 1),
	}

	m.mu.Lock()
	closed := m.closed
	m.mu.Unlock()
	if closed {
		return HITLDecision{Approved: false, Reason: "sandbox manager closed"}, ErrManagerClosed
	}

	m.hitlMu.Lock()
	m.approvals[approvalID] = entry
	m.hitlMu.Unlock()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case dec := <-entry.decisionCh:
		return dec, nil
	case <-timer.C:
		if dec, alreadyResolved := m.expireApproval(approvalID, ApprovalStatusTimedOut, "hitl approval timed out"); alreadyResolved {
			return dec, nil
		}
		return HITLDecision{
			ApprovalID: approvalID,
			Approved:   false,
			Reason:     "hitl approval timed out",
			TimedOut:   true,
		}, nil
	case <-m.closedCh:
		if dec, alreadyResolved := m.expireApproval(approvalID, ApprovalStatusDenied, "sandbox manager closed"); alreadyResolved {
			return dec, nil
		}
		return HITLDecision{
			ApprovalID: approvalID,
			Approved:   false,
			Reason:     "sandbox manager closed",
		}, ErrManagerClosed
	case <-ctx.Done():
		reason := "hitl request canceled"
		timedOut := errors.Is(ctx.Err(), context.DeadlineExceeded)
		status := ApprovalStatusDenied
		if timedOut {
			reason = "hitl approval timed out"
			status = ApprovalStatusTimedOut
		}
		if dec, alreadyResolved := m.expireApproval(approvalID, status, reason); alreadyResolved {
			return dec, nil
		}
		return HITLDecision{
			ApprovalID: approvalID,
			Approved:   false,
			Reason:     reason,
			TimedOut:   timedOut,
		}, ctx.Err()
	}
}

func (m *Manager) expireApproval(approvalID string, status ApprovalStatus, reason string) (HITLDecision, bool) {
	m.hitlMu.Lock()
	defer m.hitlMu.Unlock()
	entry, ok := m.approvals[approvalID]
	if !ok {
		return HITLDecision{}, false
	}
	if entry.resolved {
		select {
		case dec := <-entry.decisionCh:
			return dec, true
		default:
			return HITLDecision{
				ApprovalID: approvalID,
				Approved:   entry.approval.Status == ApprovalStatusApproved,
				Reason:     entry.approval.Reason,
				TimedOut:   entry.approval.Status == ApprovalStatusTimedOut,
			}, true
		}
	}
	entry.resolved = true
	entry.approval.Status = status
	entry.approval.Reason = reason
	entry.approval.ResolvedAt = m.now().UTC()
	delete(m.approvals, approvalID)
	return HITLDecision{}, false
}

func (m *Manager) ListApprovals(ctx context.Context, sandboxID string) ([]PendingApproval, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	filterID := strings.TrimSpace(sandboxID)

	m.hitlMu.Lock()
	defer m.hitlMu.Unlock()

	out := make([]PendingApproval, 0, len(m.approvals))
	for _, entry := range m.approvals {
		if entry.resolved {
			continue
		}
		if filterID != "" && entry.approval.SandboxID != filterID {
			continue
		}
		out = append(out, entry.approval)
	}
	slices.SortFunc(out, func(a, b PendingApproval) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.ApprovalID, b.ApprovalID)
	})
	return out, nil
}

func (m *Manager) ResolveApproval(ctx context.Context, approvalID string, approved bool, reason string) (PendingApproval, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return PendingApproval{}, err
	}

	id := strings.TrimSpace(approvalID)
	if id == "" {
		return PendingApproval{}, fmt.Errorf("%w: approval_id must not be empty", ErrInvalidRequest)
	}

	m.hitlMu.Lock()
	defer m.hitlMu.Unlock()

	entry, ok := m.approvals[id]
	if !ok {
		return PendingApproval{}, ErrApprovalNotFound
	}
	if entry.resolved {
		return PendingApproval{}, ErrApprovalAlreadyResolved
	}

	entry.resolved = true
	if approved {
		entry.approval.Status = ApprovalStatusApproved
	} else {
		entry.approval.Status = ApprovalStatusDenied
	}
	entry.approval.Reason = strings.TrimSpace(reason)
	entry.approval.ResolvedAt = m.now().UTC()
	delete(m.approvals, id)

	entry.decisionCh <- HITLDecision{
		ApprovalID: id,
		Approved:   approved,
		Reason:     entry.approval.Reason,
	}
	return entry.approval, nil
}

func (m *Manager) denyAllPendingApprovals(reason string) {
	m.hitlMu.Lock()
	defer m.hitlMu.Unlock()
	now := m.now().UTC()
	for id, entry := range m.approvals {
		if entry.resolved {
			delete(m.approvals, id)
			continue
		}
		entry.resolved = true
		entry.approval.Status = ApprovalStatusDenied
		entry.approval.Reason = reason
		entry.approval.ResolvedAt = now
		delete(m.approvals, id)
		select {
		case entry.decisionCh <- HITLDecision{ApprovalID: id, Approved: false, Reason: reason}:
		default:
		}
	}
}
