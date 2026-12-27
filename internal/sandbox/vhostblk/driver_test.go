package vhostblk

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
)

func TestMockDriverAndValidation(t *testing.T) {
	t.Parallel()
	backend := newFakeBlockBackend(4096, 512, false, "mock-disk")
	drv := NewMockDriver()
	sockPath := filepath.Join(t.TempDir(), "mock.sock")

	t.Run("invalid_args", func(t *testing.T) {
		canceledCtx, cancel := context.WithCancel(t.Context())
		cancel()

		tests := []struct {
			name    string
			ctx     context.Context
			path    string
			backend BlockBackend
			wantErr error
		}{
			{
				name:    "empty_socket_path",
				ctx:     t.Context(),
				path:    "",
				backend: backend,
				wantErr: ErrInvalidArgument,
			},
			{
				name:    "nil_backend",
				ctx:     t.Context(),
				path:    sockPath,
				backend: nil,
				wantErr: ErrInvalidArgument,
			},
			{
				name:    "canceled_context",
				ctx:     canceledCtx,
				path:    sockPath,
				backend: backend,
				wantErr: context.Canceled,
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				_, err := drv.Serve(tc.ctx, tc.path, tc.backend)
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("Serve(%q) err = %v, want %v", tc.path, err, tc.wantErr)
				}
			})
		}
	})

	t.Run("serve_and_close", func(t *testing.T) {
		srv, err := drv.Serve(t.Context(), sockPath, backend)
		if err != nil {
			t.Fatalf("Serve(%q): %v", sockPath, err)
		}
		if got := srv.SocketPath(); got != sockPath {
			t.Errorf("SocketPath() = %q, want %q", got, sockPath)
		}
		if err := srv.Close(); err != nil {
			t.Errorf("first Close(): %v", err)
		}
		if err := srv.Close(); err != nil {
			t.Errorf("second Close(): %v", err)
		}
	})
}

func TestNewDriverOptions(t *testing.T) {
	t.Parallel()

	t.Run("custom_options", func(t *testing.T) {
		drv := NewDriver(
			WithNumQueues(4),
			WithMaxQueueSize(128),
			WithRateLimit(50, 4096),
			WithSocketMode(0o660),
			WithSocketGID(1000),
		)
		if drv.cfg.numQueues != 4 {
			t.Errorf("numQueues = %d, want 4", drv.cfg.numQueues)
		}
		if drv.cfg.maxQueueSize != 128 {
			t.Errorf("maxQueueSize = %d, want 128", drv.cfg.maxQueueSize)
		}
		if drv.cfg.iopsPerSec != 50 {
			t.Errorf("iopsPerSec = %d, want 50", drv.cfg.iopsPerSec)
		}
		if drv.cfg.bytesPerSec != 4096 {
			t.Errorf("bytesPerSec = %d, want 4096", drv.cfg.bytesPerSec)
		}
		if drv.cfg.socketMode != 0o660 {
			t.Errorf("socketMode = %#o, want %#o", drv.cfg.socketMode, 0o660)
		}
		if !drv.cfg.hasSocketGID || drv.cfg.socketGID != 1000 {
			t.Errorf("(hasSocketGID, socketGID) = (%v, %d), want (true, 1000)", drv.cfg.hasSocketGID, drv.cfg.socketGID)
		}
	})

	t.Run("defaults_and_ignored_invalid_values", func(t *testing.T) {
		drv := NewDriver(
			nil,
			WithNumQueues(0),
			WithMaxQueueSize(100),
			WithRateLimit(-1, -1),
			WithSocketMode(0),
			WithSocketGID(-1),
		)
		if drv.cfg.numQueues != DefaultNumQueues {
			t.Errorf("numQueues = %d, want %d", drv.cfg.numQueues, DefaultNumQueues)
		}
		if drv.cfg.maxQueueSize != DefaultMaxQueueSize {
			t.Errorf("maxQueueSize = %d, want %d", drv.cfg.maxQueueSize, DefaultMaxQueueSize)
		}
		if drv.cfg.socketMode != 0o600 {
			t.Errorf("socketMode = %#o, want %#o", drv.cfg.socketMode, 0o600)
		}
		if drv.cfg.hasSocketGID {
			t.Errorf("hasSocketGID = true, want false")
		}
	})
}

func TestMemoryTableValidationAndLookups(t *testing.T) {
	t.Parallel()

	t.Run("validate_region_spec", func(t *testing.T) {
		tests := []struct {
			name    string
			spec    vhostUserMemoryRegion
			wantErr error
		}{
			{
				name: "valid",
				spec: vhostUserMemoryRegion{GuestPhysAddr: 0x1000, MemorySize: 0x2000, UserspaceAddr: 0x3000, MmapOffset: 0},
			},
			{
				name:    "zero_size",
				spec:    vhostUserMemoryRegion{GuestPhysAddr: 0x1000, MemorySize: 0},
				wantErr: ErrInvalidMemory,
			},
			{
				name:    "gpa_overflow",
				spec:    vhostUserMemoryRegion{GuestPhysAddr: ^uint64(0) - 7, MemorySize: 16},
				wantErr: ErrInvalidMemory,
			},
			{
				name:    "hva_overflow",
				spec:    vhostUserMemoryRegion{MemorySize: 16, UserspaceAddr: ^uint64(0) - 7},
				wantErr: ErrInvalidMemory,
			},
			{
				name:    "mmap_offset_overflow",
				spec:    vhostUserMemoryRegion{MemorySize: 16, MmapOffset: ^uint64(0) - 7},
				wantErr: ErrInvalidMemory,
			},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				err := validateRegionSpec(tc.spec)
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("validateRegionSpec(%+v) err = %v, want %v", tc.spec, err, tc.wantErr)
				}
			})
		}
	})

	t.Run("cross_region_gpa_lookup", func(t *testing.T) {
		var tbl memoryTable
		reg0 := []byte{1, 2, 3, 4}
		reg1 := []byte{5, 6, 7, 8}
		tbl.regions = []memoryRegion{
			{guestPhysAddr: 0x1000, memorySize: 4, userspaceAddr: 0x5000, data: reg0},
			{guestPhysAddr: 0x1004, memorySize: 4, userspaceAddr: 0x6000, data: reg1},
		}
		tbl.rlock()
		defer tbl.runlock()

		gotHVA, err := tbl.sliceHVALocked(0x5001, 2)
		if err != nil {
			t.Fatalf("sliceHVALocked: %v", err)
		}
		assertBytesEqual(t, "sliceHVALocked", gotHVA, []byte{2, 3})

		dst := make([]byte, 4)
		if err := tbl.readGPALocked(0x1002, dst); err != nil {
			t.Fatalf("readGPALocked: %v", err)
		}
		assertBytesEqual(t, "cross-region readGPALocked", dst, []byte{3, 4, 5, 6})

		if _, err := tbl.mapGPALocked(0x1006, 4); !errors.Is(err, ErrInvalidMemory) {
			t.Errorf("unmapped mapGPALocked err = %v, want %v", err, ErrInvalidMemory)
		}
	})
}
