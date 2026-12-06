//go:build !linux

package bowlvs

import "context"

type unsupportedBackend struct{}

func newPlatformBackend() Backend {
	return unsupportedBackend{}
}

func (unsupportedBackend) Init(context.Context, BackendInitConfig) (PreBoundSockets, error) {
	return NewClosedPreBoundSockets(), ErrUnsupportedPlatform
}

func (unsupportedBackend) CreateTAP(context.Context, BackendCreateTAPRequest) (uint32, error) {
	return 0, ErrUnsupportedPlatform
}

func (unsupportedBackend) UpdateTAPRate(context.Context, uint32, TapConfig) error {
	return ErrUnsupportedPlatform
}

func (unsupportedBackend) DestroyTAP(context.Context, string, uint32, Slot) error {
	return ErrUnsupportedPlatform
}

func (unsupportedBackend) CleanOrphanTAP(context.Context, string) error {
	return ErrUnsupportedPlatform
}

func (unsupportedBackend) Close() error {
	return nil
}
