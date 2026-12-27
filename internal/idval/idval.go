package idval

import "fmt"

const DefaultMaxLength = 128

func Validate(raw, label string, maxLen int, sentinel error) error {
	if len(raw) == 0 {
		return fmt.Errorf("%w: %s must not be empty", sentinel, label)
	}
	if len(raw) > maxLen {
		return fmt.Errorf("%w: %s length %d exceeds max %d", sentinel, label, len(raw), maxLen)
	}
	if raw == "." || raw == ".." {
		return fmt.Errorf("%w: %s must not be %q", sentinel, label, raw)
	}
	for i := 0; i < len(raw); i++ {
		if !isValidByte(raw[i]) {
			return fmt.Errorf("%w: %s contains invalid byte 0x%02x at index %d", sentinel, label, raw[i], i)
		}
	}
	return nil
}

func isValidByte(c byte) bool {
	return (c >= 'A' && c <= 'Z') ||
		(c >= 'a' && c <= 'z') ||
		(c >= '0' && c <= '9') ||
		c == '.' || c == '_' || c == '-'
}
