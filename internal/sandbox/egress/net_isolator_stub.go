//go:build !linux

package egress

func NewTAPIsolator(opts TAPIsolatorOptions) (NetIsolator, error) {
	_ = opts
	return nil, ErrUnsupported
}
