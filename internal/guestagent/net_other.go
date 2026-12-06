//go:build !linux

package guestagent

type otherNetBootstrapOps struct{}

func defaultNetBootstrapOps() NetBootstrapOps {
	return otherNetBootstrapOps{}
}

func (otherNetBootstrapOps) LookupInterfaceIndex(_ string) (int, error) {
	return 0, ErrInterfaceNotFound
}

func (otherNetBootstrapOps) SendNetlink(_ []byte) error {
	return ErrUnsupportedOS
}

func (otherNetBootstrapOps) WriteResolvConf(_ string, _ []byte) error {
	return ErrUnsupportedOS
}
