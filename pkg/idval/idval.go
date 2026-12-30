package idval

import "fmt"

const DefaultMaxLength = 128

func Validate(raw, label string, sentinel error) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: %s must not be empty", sentinel, label)
	}
	if len(raw) > DefaultMaxLength {
		return fmt.Errorf("%w: %s length %d exceeds max %d", sentinel, label, len(raw), DefaultMaxLength)
	}
	if raw == "." || raw == ".." {
		return fmt.Errorf("%w: %s must not be %q", sentinel, label, raw)
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-') {
			return fmt.Errorf("%w: %s contains invalid byte 0x%02x at index %d", sentinel, label, c, i)
		}
	}
	return nil
}
