//go:build !linux

package bowlvs

func enterOrCreateNetNS(_ string) error {
	return ErrUnsupportedPlatform
}
