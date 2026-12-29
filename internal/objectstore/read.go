package objectstore

import (
	"context"
	"errors"
	"fmt"
	"io"
)

type Reader interface {
	ReadAt(ctx context.Context, key ObjectKey, dst []byte, off int64) (int, error)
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
