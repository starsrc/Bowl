//go:build !linux

package firecracker

import (
	"context"
	"fmt"
)

type unsupportedChrootPreparer struct{}

func defaultChrootPreparer() ChrootPreparer {
	return unsupportedChrootPreparer{}
}

func defaultRestoreChrootPreparer() RestoreChrootPreparer {
	return unsupportedChrootPreparer{}
}

func (unsupportedChrootPreparer) Prepare(_ context.Context, _ VMSpec, _ ChrootLayout) error {
	return fmt.Errorf("%w: jailer chroot preparation", ErrUnsupportedPlatform)
}

func (unsupportedChrootPreparer) PrepareRestore(_ context.Context, _ RestoreSpec, _ RestoreChrootLayout) error {
	return fmt.Errorf("%w: jailer restore chroot preparation", ErrUnsupportedPlatform)
}
