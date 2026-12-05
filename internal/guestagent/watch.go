package guestagent

import (
	"context"

	"github.com/starsrc/bowl/internal/guestproto"
)

const (
	DefaultWatchQueue = 256
	MaxWatchQueue     = 4096
)

type WatcherBackend interface {
	Watch(ctx context.Context, path string, maxQueue int) (<-chan guestproto.WatchEvent, error)
}

func clampWatchQueue(maxQueue int) int {
	if maxQueue <= 0 {
		return DefaultWatchQueue
	}
	if maxQueue > MaxWatchQueue {
		return MaxWatchQueue
	}
	return maxQueue
}

func enqueueWatchEvent(ch chan guestproto.WatchEvent, ev guestproto.WatchEvent, overflowPath string) {
	select {
	case ch <- ev:
	default:
		select {
		case <-ch:
		default:
		}
		select {
		case ch <- guestproto.WatchEvent{Path: overflowPath, Op: "overflow", Overflow: true}:
		default:
		}
	}
}
