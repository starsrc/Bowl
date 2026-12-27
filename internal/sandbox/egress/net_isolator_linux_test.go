//go:build linux

package egress

import (
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"golang.org/x/sys/unix"
)

func TestApplyTAPOwnership(t *testing.T) {
	t.Parallel()

	type ioctlCall struct {
		fd  int
		req uint
		val int
	}

	wantErr := errors.New("eperm")
	cases := []struct {
		name     string
		ownerUID int
		ownerGID int
		failReq  uint
		wantErr  error
		want     []ioctlCall
	}{
		{
			name:     "zero_ids_noop",
			ownerUID: 0,
			ownerGID: 0,
		},
		{
			name:     "set_uid_and_gid",
			ownerUID: 1001,
			ownerGID: 1002,
			want: []ioctlCall{
				{fd: 7, req: unix.TUNSETOWNER, val: 1001},
				{fd: 7, req: unix.TUNSETGROUP, val: 1002},
			},
		},
		{
			name:     "owner_error_propagates",
			ownerUID: 1001,
			ownerGID: 1002,
			failReq:  unix.TUNSETOWNER,
			wantErr:  wantErr,
			want: []ioctlCall{
				{fd: 7, req: unix.TUNSETOWNER, val: 1001},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls []ioctlCall
			ioctlFn := func(fd int, req uint, val int) error {
				calls = append(calls, ioctlCall{fd: fd, req: req, val: val})
				if tc.failReq != 0 && req == tc.failReq {
					return tc.wantErr
				}
				return nil
			}
			err := applyTAPOwnership(7, "btap0", tc.ownerUID, tc.ownerGID, ioctlFn)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Errorf("applyTAPOwnership() err = %v, want %v", err, tc.wantErr)
				}
			} else if err != nil {
				t.Errorf("applyTAPOwnership() err = %v, want nil", err)
			}
			if !slices.Equal(calls, tc.want) {
				t.Errorf("ioctls = %+v, want %+v", calls, tc.want)
			}
		})
	}
}

func TestNewTAPIsolatorRejectsNegativeOwner(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		opts TAPIsolatorOptions
	}{
		{name: "negative_uid", opts: TAPIsolatorOptions{OwnerUID: -1}},
		{name: "negative_gid", opts: TAPIsolatorOptions{OwnerGID: -1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			iso, err := NewTAPIsolator(tc.opts)
			if iso != nil {
				_ = iso.Close()
			}
			if !errors.Is(err, ErrInvalidInput) {
				t.Errorf("NewTAPIsolator(%+v) err = %v, want ErrInvalidInput", tc.opts, err)
			}
		})
	}
}

func TestSendNetlinkAndWaitAckOps(t *testing.T) {
	t.Parallel()

	buildAck := func(errCode int32) []byte {
		var resp [unix.SizeofNlMsgerr]byte
		bo := binary.NativeEndian
		bo.PutUint32(resp[0:4], unix.SizeofNlMsgerr)
		bo.PutUint16(resp[4:6], unix.NLMSG_ERROR)
		bo.PutUint32(resp[unix.SizeofNlMsghdr:unix.SizeofNlMsgerr], uint32(errCode))
		return resp[:]
	}

	t.Run("retries_eintr", func(t *testing.T) {
		sendCalls := 0
		recvCalls := 0
		err := sendNetlinkAndWaitAckOps(
			9,
			[]byte("msg"),
			func(fd int, p []byte) error {
				sendCalls++
				if sendCalls <= 2 {
					return unix.EINTR
				}
				return nil
			},
			func(fd int, p []byte) (int, error) {
				recvCalls++
				if recvCalls <= 2 {
					return 0, unix.EINTR
				}
				ack := buildAck(0)
				copy(p, ack)
				return len(ack), nil
			},
		)
		if err != nil {
			t.Fatalf("sendNetlinkAndWaitAckOps ACK err = %v, want nil", err)
		}
		if sendCalls != 3 || recvCalls != 3 {
			t.Errorf("retry counts send=%d recv=%d, want 3/3", sendCalls, recvCalls)
		}
	})

	t.Run("returns_errno", func(t *testing.T) {
		err := sendNetlinkAndWaitAckOps(
			9,
			[]byte("msg"),
			func(fd int, p []byte) error { return nil },
			func(fd int, p []byte) (int, error) {
				ack := buildAck(-int32(unix.EEXIST))
				copy(p, ack)
				return len(ack), nil
			},
		)
		if !errors.Is(err, unix.EEXIST) {
			t.Errorf("NLMSG_ERROR(-EEXIST) = %v, want EEXIST", err)
		}
	})
}
