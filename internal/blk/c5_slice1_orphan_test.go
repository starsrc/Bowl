package blk

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/starsrc/bowl/internal/disk"
)

type orphanTestControl struct {
	events   []string
	stopErr  error
	delErr   error
	closeErr error
}

func (c *orphanTestControl) AddDev(_ context.Context, _ *ublksrvCtrlDevInfo) (uint32, error) {
	return 0, errors.New("unexpected AddDev")
}

func (c *orphanTestControl) SetParams(_ context.Context, _ uint32, _ *ublkParams) error {
	return errors.New("unexpected SetParams")
}

func (c *orphanTestControl) OpenCdev(_ context.Context, _ uint32) (ublkCdev, error) {
	return nil, errors.New("unexpected OpenCdev")
}

func (c *orphanTestControl) StartDev(_ context.Context, _ uint32, _ int32) error {
	return errors.New("unexpected StartDev")
}

func (c *orphanTestControl) StopDev(_ context.Context, devID uint32) error {
	c.events = append(c.events, "stop")
	if devID != 5 {
		return errors.New("unexpected devID")
	}
	return c.stopErr
}

func (c *orphanTestControl) DelDev(_ context.Context, devID uint32) error {
	c.events = append(c.events, "del")
	if devID != 5 {
		return errors.New("unexpected devID")
	}
	return c.delErr
}

func (c *orphanTestControl) Close() error {
	c.events = append(c.events, "close")
	return c.closeErr
}

func TestC5Step30_Blk_GivenOrphanUblkDevID_WhenCleanupRuns_ThenStopsDeletesAndClosesInOrder(t *testing.T) {
	t.Parallel()

	ctrl := &orphanTestControl{}
	err := cleanupOrphanUblkDevice(context.Background(), func(_ context.Context) (ublkControlChannel, error) {
		return ctrl, nil
	}, 5)
	require.NoError(t, err)
	require.Equal(t, []string{"stop", "del", "close"}, ctrl.events)

	err = cleanupOrphanUblkDevice(context.Background(), func(_ context.Context) (ublkControlChannel, error) {
		return ctrl, nil
	}, -1)
	require.ErrorIs(t, err, disk.ErrInvalid)

	delBoom := errors.New("del_dev failed")
	failCtrl := &orphanTestControl{delErr: delBoom}
	err = cleanupOrphanUblkDevice(context.Background(), func(_ context.Context) (ublkControlChannel, error) {
		return failCtrl, nil
	}, 5)
	require.ErrorIs(t, err, delBoom)
	require.Equal(t, []string{"stop", "del", "close"}, failCtrl.events)
}
