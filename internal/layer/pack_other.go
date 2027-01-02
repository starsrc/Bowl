//go:build !linux && !darwin

package layer

func inspectFileMeta(string) (fileMeta, error) {
	return fileMeta{}, nil
}
