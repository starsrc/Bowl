package api

const (
	CodeInvalidInput      = "invalid_input"
	CodeForbidden         = "forbidden"
	CodeNotFound          = "not_found"
	CodeConflict          = "conflict"
	CodeAlreadyExists     = "already_exists"
	CodeMountActive       = "mount_active"
	CodeQuotaExceeded     = "quota_exceeded"
	CodeIntegrityMismatch = "integrity_mismatch"
	CodePolicyViolation   = "policy_violation"
	CodeIncompatible      = "incompatible"
	CodeUnsupported       = "unsupported"
	CodeInternal          = "internal"
)

type ErrorResponse struct {
	Error ErrorBody `json:"error"`
}

type ErrorBody struct {
	Code      string          `json:"code"`
	Message   string          `json:"message"`
	Conflicts []MergeConflict `json:"conflicts,omitempty"`
}
