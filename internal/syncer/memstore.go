package syncer

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type MemStoreHooks struct {
	OnGet    func(key string) error
	OnHead   func(key string) error
	OnPut    func(key string, opts PutOptions) error
	OnDelete func(key string) error
	OnList   func(prefix string) error
}

type memObject struct {
	body         []byte
	etag         string
	lastModified time.Time
}

type MemObjectStore struct {
	mu                        sync.Mutex
	now                       func() time.Time
	seq                       uint64
	objects                   map[string]memObject
	hooks                     MemStoreHooks
	permanentDeleteViolations atomic.Int64
}

func NewMemObjectStore(now func() time.Time) *MemObjectStore {
	if now == nil {
		now = time.Now
	}
	return &MemObjectStore{
		now:     now,
		objects: make(map[string]memObject),
	}
}

func (m *MemObjectStore) SetHooks(hooks MemStoreHooks) {
	m.mu.Lock()
	m.hooks = hooks
	m.mu.Unlock()
}

func (m *MemObjectStore) PermanentDeleteViolations() int64 {
	return m.permanentDeleteViolations.Load()
}

func (m *MemObjectStore) Keys() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]string, 0, len(m.objects))
	for k := range m.objects {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func (m *MemObjectStore) HasKey(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.objects[key]
	return ok
}

func (m *MemObjectStore) currentNow() time.Time {
	return m.now().UTC()
}

func (m *MemObjectStore) GetObject(ctx context.Context, key string) ([]byte, ObjectMeta, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, ObjectMeta{}, err
		}
	}
	m.mu.Lock()
	hook := m.hooks.OnGet
	m.mu.Unlock()
	if hook != nil {
		if err := hook(key); err != nil {
			return nil, ObjectMeta{}, err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	obj, ok := m.objects[key]
	if !ok {
		return nil, ObjectMeta{}, ErrObjectNotFound
	}
	return slices.Clone(obj.body), ObjectMeta{
		Key:          key,
		ETag:         obj.etag,
		Size:         int64(len(obj.body)),
		LastModified: obj.lastModified,
		ServerDate:   m.currentNow(),
	}, nil
}

func (m *MemObjectStore) HeadObject(ctx context.Context, key string) (ObjectMeta, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ObjectMeta{}, err
		}
	}
	m.mu.Lock()
	hook := m.hooks.OnHead
	m.mu.Unlock()
	if hook != nil {
		if err := hook(key); err != nil {
			return ObjectMeta{}, err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	obj, ok := m.objects[key]
	if !ok {
		return ObjectMeta{}, ErrObjectNotFound
	}
	return ObjectMeta{
		Key:          key,
		ETag:         obj.etag,
		Size:         int64(len(obj.body)),
		LastModified: obj.lastModified,
		ServerDate:   m.currentNow(),
	}, nil
}

func (m *MemObjectStore) PutObject(ctx context.Context, key string, body []byte, opts PutOptions) (ObjectMeta, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return ObjectMeta{}, err
		}
	}
	if key == "" {
		return ObjectMeta{}, ErrInvalid
	}
	m.mu.Lock()
	hook := m.hooks.OnPut
	m.mu.Unlock()
	if hook != nil {
		if err := hook(key, opts); err != nil {
			return ObjectMeta{}, err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	existing, exists := m.objects[key]
	if opts.IfNoneMatch == "*" && exists {
		return ObjectMeta{}, ErrPreconditionFailed
	}
	if opts.IfMatch != "" {
		if !exists || existing.etag != opts.IfMatch {
			return ObjectMeta{}, ErrPreconditionFailed
		}
	}

	m.seq++
	sum := sha256.Sum256(body)
	etag := fmt.Sprintf("%q", hex.EncodeToString(sum[:8])+"-"+strconv.FormatUint(m.seq, 10))
	now := m.currentNow()
	stored := memObject{
		body:         slices.Clone(body),
		etag:         etag,
		lastModified: now,
	}
	m.objects[key] = stored
	return ObjectMeta{
		Key:          key,
		ETag:         etag,
		Size:         int64(len(body)),
		LastModified: now,
		ServerDate:   now,
	}, nil
}

func (m *MemObjectStore) DeleteObject(ctx context.Context, key string) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if IsPermanentKey(key) {
		m.permanentDeleteViolations.Add(1)
		return ErrPermanentObjectDeleteForbidden
	}
	m.mu.Lock()
	hook := m.hooks.OnDelete
	m.mu.Unlock()
	if hook != nil {
		if err := hook(key); err != nil {
			return err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objects, key)
	return nil
}

func (m *MemObjectStore) ListObjects(ctx context.Context, prefix string) ([]ObjectMeta, time.Time, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, time.Time{}, err
		}
	}
	m.mu.Lock()
	hook := m.hooks.OnList
	m.mu.Unlock()
	if hook != nil {
		if err := hook(prefix); err != nil {
			return nil, time.Time{}, err
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.currentNow()
	var out []ObjectMeta
	for k, obj := range m.objects {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		out = append(out, ObjectMeta{
			Key:          k,
			ETag:         obj.etag,
			Size:         int64(len(obj.body)),
			LastModified: obj.lastModified,
			ServerDate:   now,
		})
	}
	slices.SortFunc(out, func(a, b ObjectMeta) int {
		return strings.Compare(a.Key, b.Key)
	})
	return out, now, nil
}
