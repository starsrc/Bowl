package guestfs

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/vfs"
	"github.com/starsrc/bowl/internal/wschan"
)

type renewGate struct {
	mu             sync.Mutex
	paused         bool
	inFlight       bool
	inFlightCancel context.CancelFunc
	drainCh        chan struct{}
}

func (g *renewGate) begin(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.paused {
		return nil, nil, false
	}
	callCtx, cancel := context.WithTimeout(parent, timeout)
	g.inFlight = true
	g.inFlightCancel = cancel
	return callCtx, cancel, true
}

func (g *renewGate) end() {
	g.mu.Lock()
	g.inFlight = false
	g.inFlightCancel = nil
	if g.drainCh != nil {
		close(g.drainCh)
		g.drainCh = nil
	}
	g.mu.Unlock()
}

func (g *renewGate) pause(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	g.mu.Lock()
	g.paused = true
	if !g.inFlight {
		g.mu.Unlock()
		return nil
	}
	cancel := g.inFlightCancel
	if g.drainCh == nil {
		g.drainCh = make(chan struct{})
	}
	waitCh := g.drainCh
	g.mu.Unlock()

	if cancel != nil {
		cancel()
	}

	select {
	case <-waitCh:
		return nil
	case <-ctx.Done():
		g.mu.Lock()
		g.paused = false
		g.mu.Unlock()
		return ctx.Err()
	}
}

func (g *renewGate) resume() {
	g.mu.Lock()
	g.paused = false
	g.mu.Unlock()
}

func (g *renewGate) isPaused() bool {
	g.mu.Lock()
	paused := g.paused
	g.mu.Unlock()
	return paused
}

type sessionController struct {
	mu              sync.Mutex
	rawFS           *vfs.RawFS
	client          *wschan.Client
	sessionState    *vfs.SessionStateOwner
	renew           *renewGate
	defaultEndpoint string
	defaultDiskID   uuid.UUID
	quiesced        bool
	serverQuiesced  bool
}

func newSessionController(
	rawFS *vfs.RawFS,
	client *wschan.Client,
	sessionState *vfs.SessionStateOwner,
	renew *renewGate,
	defaultEndpoint string,
	defaultDiskID uuid.UUID,
) *sessionController {
	return &sessionController{
		rawFS:           rawFS,
		client:          client,
		sessionState:    sessionState,
		renew:           renew,
		defaultEndpoint: defaultEndpoint,
		defaultDiskID:   defaultDiskID,
	}
}

func (c *sessionController) Quiesce(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.quiesced {
		return nil
	}
	if c.rawFS.IsFenced() || c.client.IsFenced() {
		return vfs.ErrFenced
	}
	if err := c.renew.pause(ctx); err != nil {
		return err
	}
	if err := c.rawFS.Quiesce(ctx); err != nil {
		c.renew.resume()
		return err
	}
	if !c.client.IsFenced() && !c.client.IsReconnecting() {
		_, err := c.client.Quiesce(ctx, wschan.QuiesceRequest{
			Quiesce:        true,
			PinnedOpenInos: c.rawFS.OpenInodes(),
		})
		if err != nil {
			c.rawFS.Resume()
			c.renew.resume()
			return err
		}
		c.serverQuiesced = true
	}
	c.quiesced = true
	return nil
}

func (c *sessionController) Resume(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.serverQuiesced && !c.client.IsFenced() && !c.client.IsReconnecting() {
		if _, err := c.client.Quiesce(ctx, wschan.QuiesceRequest{Quiesce: false}); err != nil {
			return err
		}
		c.serverQuiesced = false
	}
	c.rawFS.Resume()
	c.renew.resume()
	c.quiesced = false
	return nil
}

func (c *sessionController) InvalidateCache() {
	c.rawFS.InvalidateCache(nil, nil)
}

func (c *sessionController) Rebind(ctx context.Context, req RebindRequest) (RebindResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	endpoint := strings.TrimSpace(req.Endpoint)
	if endpoint == "" {
		endpoint = c.defaultEndpoint
	}
	diskID := req.DiskID
	if diskID == uuid.Nil {
		diskID = c.defaultDiskID
	}
	branch := strings.TrimSpace(req.Branch)
	if branch == "" {
		branch = c.sessionState.Load().Branch
	}

	res, err := c.client.Reconnect(ctx, wschan.ReconnectParams{
		Endpoint:           endpoint,
		DiskID:             diskID,
		Branch:             branch,
		ReadOnly:           req.ReadOnly,
		Token:              req.Token,
		SandboxInstanceUID: req.SandboxInstanceUID,
		WriterEpoch:        req.WriterEpoch,
		PinnedOpenInos:     c.rawFS.OpenInodes(),
	})
	if err != nil {
		return RebindResult{}, err
	}
	mountID, parseErr := uuid.Parse(res.Mount.ID)
	if parseErr != nil {
		return RebindResult{}, fmt.Errorf("invalid rebind mount_id %q: %w", res.Mount.ID, parseErr)
	}
	c.serverQuiesced = false
	return RebindResult{
		MountID:     mountID,
		Branch:      res.Mount.BranchName,
		WriterEpoch: res.Mount.WriterEpoch,
	}, nil
}

func (c *sessionController) OpenInodes() []uint64 {
	return c.rawFS.OpenInodes()
}
