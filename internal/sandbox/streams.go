package sandbox

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/guestproto"
)

type StreamReader struct {
	stream     *guestproto.Stream
	sawEOF     atomic.Bool
	closeOnce  sync.Once
	stopCancel func() bool
}

func NewStreamReader(ctx context.Context, stream *guestproto.Stream) *StreamReader {
	return newStreamReader(ctx, stream)
}

func newStreamReader(ctx context.Context, stream *guestproto.Stream) *StreamReader {
	if stream == nil {
		return nil
	}
	sr := &StreamReader{stream: stream}
	if ctx != nil {
		sr.stopCancel = context.AfterFunc(ctx, func() {
			_ = sr.resetIfIncomplete("canceled")
		})
	}
	return sr
}

func (r *StreamReader) Read(p []byte) (int, error) {
	return r.ReadContext(context.Background(), p)
}

func (r *StreamReader) ReadContext(ctx context.Context, p []byte) (int, error) {
	if r == nil || r.stream == nil {
		return 0, io.EOF
	}
	n, err := r.stream.ReadContext(ctx, p)
	if errors.Is(err, io.EOF) {
		r.sawEOF.Store(true)
	} else if err != nil && ctx != nil && ctx.Err() != nil {
		_ = r.resetIfIncomplete("canceled")
	}
	return n, err
}

func (r *StreamReader) resetIfIncomplete(reason string) error {
	if r == nil || r.stream == nil {
		return nil
	}
	var err error
	r.closeOnce.Do(func() {
		if r.stopCancel != nil {
			r.stopCancel()
		}
		if !r.sawEOF.Load() {
			err = r.stream.Reset(reason)
			return
		}
		err = r.stream.Close()
	})
	return err
}

func (r *StreamReader) Close() error {
	return r.resetIfIncomplete("canceled")
}

type ExecSession struct {
	ProcID            string
	PID               int
	SnapshotID        string
	WorkspaceCommitID uuid.UUID
	Stdout            *StreamReader
	Stderr            *StreamReader
	closeOnce         sync.Once
	onClose           func()
}

func (s *ExecSession) Close() error {
	if s == nil {
		return nil
	}
	var errs error
	s.closeOnce.Do(func() {
		if s.Stdout != nil {
			errs = errors.Join(errs, s.Stdout.Close())
		}
		if s.Stderr != nil {
			errs = errors.Join(errs, s.Stderr.Close())
		}
		if s.onClose != nil {
			s.onClose()
		}
	})
	return errs
}

type ProcStreamSession struct {
	ProcID string
	Stdout *StreamReader
	Stderr *StreamReader
}

func (s *ProcStreamSession) Close() error {
	if s == nil {
		return nil
	}
	var errs error
	if s.Stdout != nil {
		errs = errors.Join(errs, s.Stdout.Close())
	}
	if s.Stderr != nil {
		errs = errors.Join(errs, s.Stderr.Close())
	}
	return errs
}

type PTYSession struct {
	PTYID      string
	SessionID  string
	Output     *StreamReader
	Input      *guestproto.Stream
	closeOnce  sync.Once
	stopCancel func() bool
	onClose    func()
}

func NewPTYSession(ctx context.Context, ptyID string, att *guestproto.PTYAttachment) *PTYSession {
	return newPTYSession(ctx, ptyID, att)
}

func newPTYSession(ctx context.Context, ptyID string, att *guestproto.PTYAttachment) *PTYSession {
	sess := &PTYSession{
		PTYID:     ptyID,
		SessionID: att.SessionID,
		Output:    newStreamReader(ctx, att.Output),
		Input:     att.Input,
	}
	if ctx != nil && att.Input != nil {
		sess.stopCancel = context.AfterFunc(ctx, func() {
			_ = sess.Close()
		})
	}
	return sess
}

func (s *PTYSession) Write(ctx context.Context, p []byte) (int, error) {
	if s == nil || s.Input == nil {
		return 0, guestproto.ErrStreamClosed
	}
	return s.Input.WriteContext(ctx, p)
}

func (s *PTYSession) Close() error {
	if s == nil {
		return nil
	}
	var errs error
	s.closeOnce.Do(func() {
		if s.stopCancel != nil {
			s.stopCancel()
		}
		if s.Output != nil {
			errs = errors.Join(errs, s.Output.Close())
		}
		if s.Input != nil {
			errs = errors.Join(errs, s.Input.Reset("canceled"))
		}
		if s.onClose != nil {
			s.onClose()
		}
	})
	return errs
}

type WatchSession struct {
	WatchID   string
	Stream    *StreamReader
	closeOnce sync.Once
	onClose   func()
}

func (s *WatchSession) Close() error {
	if s == nil {
		return nil
	}
	var err error
	s.closeOnce.Do(func() {
		if s.Stream != nil {
			err = s.Stream.Close()
		}
		if s.onClose != nil {
			s.onClose()
		}
	})
	return err
}
