package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	DefaultMaxObjectSize int64 = 4 << 20
	MinObjectSize        int64 = 64 << 10
)

type ObjectKey string

type Extent struct {
	Key    ObjectKey
	Offset int64
	Length int64
}

type Options struct {
	DataDir       string
	MaxObjectSize int64
}

func (o Options) Normalize() (Options, error) {
	if strings.TrimSpace(o.DataDir) == "" {
		return Options{}, fmt.Errorf("%w: DataDir must not be empty", ErrInvalidInput)
	}
	o.DataDir = filepath.Clean(o.DataDir)

	if o.MaxObjectSize == 0 {
		o.MaxObjectSize = DefaultMaxObjectSize
	} else if o.MaxObjectSize < MinObjectSize {
		return Options{}, fmt.Errorf(
			"%w: MaxObjectSize %d must be at least %d",
			ErrInvalidInput,
			o.MaxObjectSize,
			MinObjectSize,
		)
	}
	return o, nil
}

var (
	ErrNilContext        = errors.New("objectstore: nil context")
	ErrNotFound          = errors.New("objectstore: object not found")
	ErrInvalidInput      = errors.New("objectstore: invalid input")
	ErrOutOfRange        = errors.New("objectstore: offset out of range")
	ErrIntegrityMismatch = errors.New("objectstore: integrity mismatch")
)

type Store struct {
	opts  Options
	stats storeStats
}

func (s *Store) Stats() Stats {
	return s.stats.snapshot()
}

func New(ctx context.Context, opts Options) (*Store, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	norm, err := opts.Normalize()
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	if err := os.MkdirAll(filepath.Join(norm.DataDir, "objects"), 0o755); err != nil {
		return nil, fmt.Errorf("objectstore: create objects dir: %w", err)
	}

	return &Store{opts: norm}, nil
}

func (s *Store) objectPath(key ObjectKey) (string, error) {
	rel, err := LocalObjectRelPath(key)
	if err != nil {
		return "", err
	}
	return filepath.Join(s.opts.DataDir, rel), nil
}

func (s *Store) ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error) {
	start := time.Now()
	if ctx == nil {
		s.stats.readAtErrors.Add(1)
		return 0, ErrNilContext
	}
	if err := ValidateKey(key); err != nil {
		s.stats.readAtErrors.Add(1)
		return 0, err
	}
	if off < 0 {
		s.stats.readAtErrors.Add(1)
		return 0, fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if err := ctx.Err(); err != nil {
		s.stats.readAtErrors.Add(1)
		return 0, err
	}

	path, err := s.objectPath(key)
	if err != nil {
		s.stats.readAtErrors.Add(1)
		return 0, err
	}
	f, err := os.Open(path)
	if err != nil {
		s.stats.readAtErrors.Add(1)
		if errors.Is(err, os.ErrNotExist) {
			return 0, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		return 0, err
	}
	defer func() { _ = f.Close() }()

	if len(dst) == 0 {
		s.stats.readAtOps.Add(1)
		s.stats.readAtDur.Observe(time.Since(start))
		return 0, nil
	}
	n, err := f.ReadAt(dst, off)
	if n > 0 {
		s.stats.readAtBytes.Add(int64(n))
	}
	if err != nil && !errors.Is(err, io.EOF) {
		s.stats.readAtErrors.Add(1)
	} else {
		s.stats.readAtOps.Add(1)
		s.stats.readAtDur.Observe(time.Since(start))
	}
	return n, err
}

func (s *Store) Delete(ctx context.Context, key ObjectKey) error {
	if ctx == nil {
		s.stats.deleteErrors.Add(1)
		return ErrNilContext
	}
	if err := ValidateKey(key); err != nil {
		s.stats.deleteErrors.Add(1)
		return err
	}
	if err := ctx.Err(); err != nil {
		s.stats.deleteErrors.Add(1)
		return err
	}

	path, err := s.objectPath(key)
	if err != nil {
		s.stats.deleteErrors.Add(1)
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		s.stats.deleteErrors.Add(1)
		return err
	}
	s.stats.deleteOps.Add(1)
	return nil
}
