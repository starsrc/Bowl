//go:build !linux

package egress

func ApplyNoNewPrivs() error {
	return ErrUnsupportedPlatform
}

func ApplyLandlock() error {
	return ErrUnsupportedPlatform
}

func ApplySeccompTSYNC() error {
	return ErrUnsupportedPlatform
}

func LandlockABIVersion() (int, error) {
	return 0, ErrUnsupportedPlatform
}

func ApplyChildSandbox() error {
	return ErrUnsupportedPlatform
}
