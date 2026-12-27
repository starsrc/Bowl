package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
)

var _ io.ReaderAt = (*ExtentReader)(nil)

func ExtentsSize(extents []Extent) (int64, error) {
	var total int64
	for i, ext := range extents {
		if err := ValidateKey(ext.Key); err != nil {
			return 0, err
		}
		if ext.Offset < 0 {
			return 0, fmt.Errorf("%w: extent %d has negative offset %d", ErrInvalidInput, i, ext.Offset)
		}
		if ext.Length < 0 {
			return 0, fmt.Errorf("%w: extent %d has negative length %d", ErrInvalidInput, i, ext.Length)
		}
		if ext.Offset > math.MaxInt64-ext.Length {
			return 0, fmt.Errorf("%w: extent %d range overflows int64", ErrInvalidInput, i)
		}
		if total > math.MaxInt64-ext.Length {
			return 0, fmt.Errorf("%w: total extents size overflows int64", ErrInvalidInput)
		}
		total += ext.Length
	}
	return total, nil
}

type Reader interface {
	ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error)
	ReadBatch(ctx context.Context, reqs []ReadRequest) ([]ReadResult, error)
}

type ExtentReader struct {
	ctx     context.Context
	store   Reader
	extents []Extent
	ends    []int64
	size    int64
}

func NewExtentReader(ctx context.Context, s Reader, extents []Extent) (*ExtentReader, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if s == nil {
		return nil, fmt.Errorf("%w: store must not be nil", ErrInvalidInput)
	}
	total, err := ExtentsSize(extents)
	if err != nil {
		return nil, err
	}

	filtered := make([]Extent, 0, len(extents))
	ends := make([]int64, 0, len(extents))
	var cursor int64
	for _, ext := range extents {
		if ext.Length == 0 {
			continue
		}
		cursor += ext.Length
		filtered = append(filtered, ext)
		ends = append(ends, cursor)
	}

	return &ExtentReader{
		ctx:     ctx,
		store:   s,
		extents: filtered,
		ends:    ends,
		size:    total,
	}, nil
}

func (r *ExtentReader) Size() int64 {
	if r == nil {
		return 0
	}
	return r.size
}

func (r *ExtentReader) ReadAt(dst []byte, off int64) (int, error) {
	if r == nil || r.store == nil {
		return 0, fmt.Errorf("%w: extent reader is not initialized", ErrInvalidInput)
	}
	if off < 0 {
		return 0, fmt.Errorf("%w: negative offset %d", ErrOutOfRange, off)
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= r.size {
		return 0, io.EOF
	}

	avail := r.size - off
	want := int64(len(dst))
	hitEOF := false
	if want > avail {
		want = avail
		hitEOF = true
	}

	idx := sort.Search(len(r.ends), func(i int) bool {
		return r.ends[i] > off
	})

	var reqs []ReadRequest
	planned := int64(0)
	for i := idx; i < len(r.extents) && planned < want; i++ {
		ext := r.extents[i]
		var extStart int64
		if i > 0 {
			extStart = r.ends[i-1]
		}
		curOff := off + planned
		inExtOff := curOff - extStart
		toRead := min(ext.Length-inExtOff, want-planned)
		reqs = append(reqs, ReadRequest{
			Key:    ext.Key,
			Offset: ext.Offset + inExtOff,
			Dst:    dst[planned : planned+toRead],
		})
		planned += toRead
	}

	readTotal, err := readRequestsExact(r.ctx, r.store, reqs)
	if err != nil {
		return readTotal, err
	}
	if hitEOF {
		return readTotal, io.EOF
	}
	return readTotal, nil
}

func readRequestsExact(ctx context.Context, s Reader, reqs []ReadRequest) (int, error) {
	results, err := ReadBatchExact(ctx, s, reqs)
	if err != nil {
		return 0, err
	}
	readTotal := 0
	for _, res := range results {
		readTotal += res.N
		if res.Err != nil {
			return readTotal, res.Err
		}
	}
	return readTotal, nil
}

func ReadBatchExact(ctx context.Context, s Reader, reqs []ReadRequest) ([]ReadResult, error) {
	if ctx == nil {
		return nil, ErrNilContext
	}
	if s == nil {
		return nil, fmt.Errorf("%w: store must not be nil", ErrInvalidInput)
	}
	if len(reqs) == 0 {
		return nil, nil
	}
	if len(reqs) == 1 {
		req := reqs[0]
		n, err := ReadExact(ctx, s, req.Key, req.Dst, req.Offset)
		return []ReadResult{{N: n, Err: err}}, nil
	}

	results, err := s.ReadBatch(ctx, reqs)
	if err != nil {
		return nil, err
	}
	if len(results) != len(reqs) {
		return nil, fmt.Errorf(
			"%w: ReadBatch returned %d results for %d requests",
			ErrIntegrityMismatch,
			len(results),
			len(reqs),
		)
	}

	out := make([]ReadResult, len(reqs))
	for i, req := range reqs {
		res := results[i]
		if res.N == len(req.Dst) && (res.Err == nil || errors.Is(res.Err, io.EOF)) {
			out[i] = ReadResult{N: res.N}
			continue
		}
		if res.Err != nil {
			itemErr := res.Err
			if errors.Is(res.Err, io.EOF) {
				itemErr = fmt.Errorf(
					"%w: extent %s truncated at offset %d (expected %d bytes, read %d)",
					ErrIntegrityMismatch,
					req.Key,
					req.Offset,
					len(req.Dst),
					res.N,
				)
			}
			out[i] = ReadResult{N: res.N, Err: itemErr}
			continue
		}
		if res.N == 0 {
			out[i] = ReadResult{
				Err: fmt.Errorf(
					"%w: extent %s returned zero bytes at offset %d",
					ErrIntegrityMismatch,
					req.Key,
					req.Offset,
				),
			}
			continue
		}
		remN, remErr := ReadExact(ctx, s, req.Key, req.Dst[res.N:], req.Offset+int64(res.N))
		out[i] = ReadResult{N: res.N + remN, Err: remErr}
	}
	return out, nil
}

func ReadExact(ctx context.Context, s Reader, key ObjectKey, dst []byte, off int64) (int, error) {
	if ctx == nil {
		return 0, ErrNilContext
	}
	if s == nil {
		return 0, fmt.Errorf("%w: store must not be nil", ErrInvalidInput)
	}
	read := 0
	for read < len(dst) {
		if err := ctx.Err(); err != nil {
			return read, err
		}
		n, err := s.ReadAt(ctx, key, dst[read:], off+int64(read))
		read += n
		if read == len(dst) && (err == nil || errors.Is(err, io.EOF)) {
			return read, nil
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				return read, fmt.Errorf(
					"%w: extent %s truncated at offset %d (expected %d bytes, read %d)",
					ErrIntegrityMismatch,
					key,
					off,
					len(dst),
					read,
				)
			}
			return read, err
		}
		if n == 0 {
			return read, fmt.Errorf(
				"%w: extent %s returned zero bytes at offset %d",
				ErrIntegrityMismatch,
				key,
				off+int64(read),
			)
		}
	}
	return read, nil
}
