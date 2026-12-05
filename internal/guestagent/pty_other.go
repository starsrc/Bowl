//go:build !linux

package guestagent

type unsupportedPTYBackend struct{}

func DefaultPTYBackend() PTYBackend {
	return unsupportedPTYBackend{}
}

func (unsupportedPTYBackend) Open(_, _ uint16) (PTYPair, error) {
	return nil, ErrUnsupportedOS
}
