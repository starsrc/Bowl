//go:build !linux

package disk

import "os"

func syncFileData(file *os.File) error {
	return file.Sync()
}
