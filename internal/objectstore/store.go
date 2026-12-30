package objectstore

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"

	"github.com/starsrc/bowl/internal/idval"
)

const (
	defaultMaxObjectSize int64 = 4 << 20
	MinObjectSize        int64 = 64 << 10
)

var (
	ErrNotFound          = errors.New("objectstore: object not found")
	ErrInvalidInput      = errors.New("objectstore: invalid input")
	ErrIntegrityMismatch = errors.New("objectstore: integrity mismatch")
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

type Reader interface {
	ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error)
}

type Deleter interface {
	Delete(ctx context.Context, key ObjectKey) error
}

type Store struct {
	opts  Options
	stats storeStats
}

func New(opts Options) (*Store, error) {
	if opts.DataDir == "" {
		return nil, fmt.Errorf("%w: DataDir must not be empty", ErrInvalidInput)
	}
	if opts.MaxObjectSize == 0 {
		opts.MaxObjectSize = defaultMaxObjectSize
	} else if opts.MaxObjectSize < MinObjectSize {
		return nil, fmt.Errorf("%w: MaxObjectSize %d must be at least %d", ErrInvalidInput, opts.MaxObjectSize, MinObjectSize)
	}
	if err := os.MkdirAll(filepath.Join(opts.DataDir, "objects"), 0o755); err != nil {
		return nil, fmt.Errorf("objectstore: create objects dir: %w", err)
	}
	return &Store{opts: opts}, nil
}

func ValidateKey(key ObjectKey) error {
	return idval.Validate(string(key), "key", idval.DefaultMaxLength, ErrInvalidInput)
}

func (s *Store) objectPath(key ObjectKey) string {
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(s.opts.DataDir, "objects", fmt.Sprintf("%02x", sum[0]), fmt.Sprintf("%02x", sum[1]), string(key)+".data")
}

func (s *Store) Put(ctx context.Context, payload io.Reader) (_ []Extent, retErr error) {
	start := time.Now()
	var extents []Extent
	var totalBytes int64
	defer func() {
		if retErr != nil {
			for _, ext := range extents {
				_ = os.Remove(s.objectPath(ext.Key))
			}
			s.stats.putErrors.Add(1)
			return
		}
		s.stats.putOps.Add(1)
		s.stats.putBytes.Add(totalBytes)
		s.stats.putDur.Observe(time.Since(start))
	}()

	br := bufio.NewReader(payload)
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := br.Peek(1); errors.Is(err, io.EOF) {
			return extents, nil
		} else if err != nil {
			return nil, err
		}

		id, err := uuid.NewV7()
		if err != nil {
			return nil, err
		}
		key := ObjectKey(id.String())
		finalPath := s.objectPath(key)
		dir := filepath.Dir(finalPath)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
		tmp, err := os.CreateTemp(dir, ".tmp-*")
		if err != nil {
			return nil, err
		}
		written, err := io.Copy(tmp, io.LimitReader(br, s.opts.MaxObjectSize))
		if err == nil {
			err = tmp.Sync()
		}
		if closeErr := tmp.Close(); err == nil {
			err = closeErr
		}
		if err == nil {
			err = os.Rename(tmp.Name(), finalPath)
		}
		if err != nil {
			_ = os.Remove(tmp.Name())
			return nil, err
		}

		totalBytes += written
		extents = append(extents, Extent{Key: key, Length: written})
	}
}

func (s *Store) ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error) {
	start := time.Now()
	if err := ctx.Err(); err != nil {
		s.stats.readAtErrors.Add(1)
		return 0, err
	}
	f, err := os.Open(s.objectPath(key))
	if err != nil {
		s.stats.readAtErrors.Add(1)
		if errors.Is(err, os.ErrNotExist) {
			return 0, fmt.Errorf("%w: %w", ErrNotFound, err)
		}
		return 0, err
	}
	defer f.Close()

	n, err := f.ReadAt(dst, off)
	s.stats.readAtBytes.Add(int64(n))
	if err != nil && !errors.Is(err, io.EOF) {
		s.stats.readAtErrors.Add(1)
		return n, err
	}
	s.stats.readAtOps.Add(1)
	s.stats.readAtDur.Observe(time.Since(start))
	return n, err
}

func (s *Store) Delete(ctx context.Context, key ObjectKey) error {
	if err := ctx.Err(); err != nil {
		s.stats.deleteErrors.Add(1)
		return err
	}
	if err := os.Remove(s.objectPath(key)); err != nil && !errors.Is(err, os.ErrNotExist) {
		s.stats.deleteErrors.Add(1)
		return err
	}
	s.stats.deleteOps.Add(1)
	return nil
}

func ReadExact(ctx context.Context, s Reader, key ObjectKey, dst []byte, off int64) (int, error) {
	read := 0
	for read < len(dst) {
		n, err := s.ReadAt(ctx, key, dst[read:], off+int64(read))
		read += n
		if errors.Is(err, io.EOF) {
			if read == len(dst) {
				return read, nil
			}
			return read, fmt.Errorf("%w: extent %s truncated at offset %d (expected %d, read %d)", ErrIntegrityMismatch, key, off, len(dst), read)
		}
		if err != nil {
			return read, err
		}
		if n == 0 {
			return read, fmt.Errorf("%w: extent %s returned zero bytes at offset %d", ErrIntegrityMismatch, key, off+int64(read))
		}
	}
	return read, nil
}
