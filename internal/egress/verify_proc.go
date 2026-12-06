package egress

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const zeroCapHex = "0000000000000000"

type ProcStatus struct {
	CapInh     string
	CapPrm     string
	CapEff     string
	NoNewPrivs int
	Seccomp    int
}

func ParseProcStatus(data []byte) (ProcStatus, error) {
	var (
		st            ProcStatus
		hasCapEff     bool
		hasNoNewPrivs bool
		hasSeccomp    bool
	)
	scanner := bufio.NewScanner(bytes.NewReader(data))
	for scanner.Scan() {
		line := scanner.Text()
		key, val, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		key = strings.TrimSpace(key)
		val = strings.TrimSpace(val)
		switch key {
		case "CapInh":
			st.CapInh = strings.ToLower(val)
		case "CapPrm":
			st.CapPrm = strings.ToLower(val)
		case "CapEff":
			st.CapEff = strings.ToLower(val)
			hasCapEff = true
		case "NoNewPrivs":
			n, err := strconv.Atoi(val)
			if err != nil {
				return ProcStatus{}, fmt.Errorf("%w: parse NoNewPrivs %q: %w", ErrSandboxVerifyFailed, val, err)
			}
			st.NoNewPrivs = n
			hasNoNewPrivs = true
		case "Seccomp":
			n, err := strconv.Atoi(val)
			if err != nil {
				return ProcStatus{}, fmt.Errorf("%w: parse Seccomp %q: %w", ErrSandboxVerifyFailed, val, err)
			}
			st.Seccomp = n
			hasSeccomp = true
		}
	}
	if err := scanner.Err(); err != nil {
		return ProcStatus{}, fmt.Errorf("%w: scan proc status: %w", ErrSandboxVerifyFailed, err)
	}
	if !hasCapEff || !hasNoNewPrivs || !hasSeccomp {
		return ProcStatus{}, fmt.Errorf("%w: missing required proc status fields", ErrSandboxVerifyFailed)
	}
	return st, nil
}

func VerifyAllThreadsProcStatus(taskDir string) error {
	entries, err := os.ReadDir(taskDir)
	if err != nil {
		return fmt.Errorf("%w: read %s: %w", ErrSandboxVerifyFailed, taskDir, err)
	}

	checked := 0
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		if _, parseErr := strconv.Atoi(entry.Name()); parseErr != nil {
			continue
		}
		statusPath := filepath.Join(taskDir, entry.Name(), "status")
		data, readErr := os.ReadFile(statusPath)
		if readErr != nil {
			return fmt.Errorf("%w: read %s: %w", ErrSandboxVerifyFailed, statusPath, readErr)
		}
		st, parseErr := ParseProcStatus(data)
		if parseErr != nil {
			return fmt.Errorf("%w: thread %s: %w", ErrSandboxVerifyFailed, entry.Name(), parseErr)
		}
		if st.CapEff != zeroCapHex {
			return fmt.Errorf("%w: thread %s has non-zero CapEff=%s", ErrSandboxVerifyFailed, entry.Name(), st.CapEff)
		}
		if st.NoNewPrivs != 1 {
			return fmt.Errorf("%w: thread %s has NoNewPrivs=%d (want 1)", ErrSandboxVerifyFailed, entry.Name(), st.NoNewPrivs)
		}
		if st.Seccomp != 2 {
			return fmt.Errorf("%w: thread %s has Seccomp=%d (want 2)", ErrSandboxVerifyFailed, entry.Name(), st.Seccomp)
		}
		checked++
	}
	if checked == 0 {
		return fmt.Errorf("%w: no thread status entries found in %s", ErrSandboxVerifyFailed, taskDir)
	}
	return nil
}
