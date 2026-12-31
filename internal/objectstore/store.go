package objectstore

import (
	"bufio"
	"container/list"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/google/uuid"
)

const (
	defaultMaxObjectSize int64 = 4 << 20
	MinObjectSize        int64 = 64 << 10
	DefaultMaxOpenFDs          = 512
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
	MaxOpenFDs    int
}

type Reader interface {
	ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error)
}

type Deleter interface {
	Delete(ctx context.Context, key ObjectKey) error
}

type cachedFD struct {
	key     ObjectKey
	file    *os.File
	elem    *list.Element
	refs    int
	evicted bool
}

type Store struct {
	opts  Options
	stats storeStats
	fdMu  sync.Mutex
	fdMap map[ObjectKey]*cachedFD
	fdLRU *list.List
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
	if opts.MaxOpenFDs == 0 {
		opts.MaxOpenFDs = DefaultMaxOpenFDs
	} else if opts.MaxOpenFDs < 0 {
		return nil, fmt.Errorf("%w: MaxOpenFDs %d must be non-negative", ErrInvalidInput, opts.MaxOpenFDs)
	}
	if err := os.MkdirAll(opts.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("objectstore: create data dir: %w", err)
	}
	return &Store{
		opts:  opts,
		fdMap: make(map[ObjectKey]*cachedFD),
		fdLRU: list.New(),
	}, nil
}

func (s *Store) objectPath(key ObjectKey) string {
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(s.opts.DataDir, fmt.Sprintf("%02x", sum[0]), fmt.Sprintf("%02x", sum[1]), string(key)+".data")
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

	var evictedFile *os.File
	s.fdMu.Lock()
	entry, ok := s.fdMap[key]
	if ok {
		s.fdLRU.MoveToFront(entry.elem)
		entry.refs++
	} else {
		f, err := os.Open(s.objectPath(key))
		if err != nil {
			s.fdMu.Unlock()
			s.stats.readAtErrors.Add(1)
			if errors.Is(err, os.ErrNotExist) {
				return 0, fmt.Errorf("%w: %w", ErrNotFound, err)
			}
			return 0, err
		}
		if len(s.fdMap) >= s.opts.MaxOpenFDs {
			tail := s.fdLRU.Back()
			victim := tail.Value.(*cachedFD)
			s.fdLRU.Remove(tail)
			delete(s.fdMap, victim.key)
			victim.evicted = true
			if victim.refs == 0 {
				evictedFile = victim.file
			}
		}
		entry = &cachedFD{key: key, file: f, refs: 1}
		entry.elem = s.fdLRU.PushFront(entry)
		s.fdMap[key] = entry
	}
	s.fdMu.Unlock()
	if evictedFile != nil {
		_ = evictedFile.Close()
	}

	n, err := entry.file.ReadAt(dst, off)

	s.fdMu.Lock()
	entry.refs--
	shouldClose := entry.evicted && entry.refs == 0
	s.fdMu.Unlock()
	if shouldClose {
		_ = entry.file.Close()
	}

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
	var toClose *os.File
	s.fdMu.Lock()
	if e, ok := s.fdMap[key]; ok {
		delete(s.fdMap, key)
		s.fdLRU.Remove(e.elem)
		e.evicted = true
		if e.refs == 0 {
			toClose = e.file
		}
	}
	err := os.Remove(s.objectPath(key))
	s.fdMu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		s.stats.deleteErrors.Add(1)
		return err
	}
	s.stats.deleteOps.Add(1)
	return nil
}

func (s *Store) Close() error {
	s.fdMu.Lock()
	toClose := make([]*os.File, 0, len(s.fdMap))
	for _, e := range s.fdMap {
		e.evicted = true
		if e.refs == 0 {
			toClose = append(toClose, e.file)
		}
	}
	clear(s.fdMap)
	s.fdLRU.Init()
	s.fdMu.Unlock()

	var err error
	for _, f := range toClose {
		err = errors.Join(err, f.Close())
	}
	return err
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
