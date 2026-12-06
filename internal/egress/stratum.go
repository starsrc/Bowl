package egress

import (
	"bytes"
	"encoding/json"
	"io"
	"net"
	"strings"
)

const MaxStratumSniffBytes = 4096

var stratumMethods = map[string]struct{}{
	"mining.subscribe":            {},
	"mining.authorize":            {},
	"mining.submit":               {},
	"mining.extranonce.subscribe": {},
	"mining.notify":               {},
	"eth_submitlogin":             {},
	"eth_getwork":                 {},
	"eth_submitwork":              {},
	"eth_submithashrate":          {},
}

var stratumSubstrings = []string{
	`"mining.subscribe"`,
	`"mining.authorize"`,
	`"mining.submit"`,
	`"mining.extranonce.subscribe"`,
	`"eth_submitlogin"`,
	`"eth_getwork"`,
	`"eth_submitwork"`,
	`"eth_submithashrate"`,
}

type stratumEnvelope struct {
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

func DetectStratumMining(payload []byte) (string, bool) {
	if len(payload) == 0 {
		return "", false
	}
	if len(payload) > MaxStratumSniffBytes {
		payload = payload[:MaxStratumSniffBytes]
	}

	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", false
	}

	for line := range bytes.SplitSeq(trimmed, []byte{'\n'}) {
		line = bytes.TrimSpace(line)
		if len(line) == 0 || line[0] != '{' {
			continue
		}
		var env stratumEnvelope
		if err := json.Unmarshal(line, &env); err == nil {
			method := strings.ToLower(strings.TrimSpace(env.Method))
			if _, hit := stratumMethods[method]; hit {
				return method, true
			}
			if method == "login" && isXMRigLoginParams(env.Params) {
				return "xmrig.login", true
			}
		}
	}

	lower := strings.ToLower(string(trimmed))
	for _, sig := range stratumSubstrings {
		if strings.Contains(lower, sig) {
			return strings.Trim(sig, `"`), true
		}
	}
	if strings.Contains(lower, `"method"`) && strings.Contains(lower, `"login"`) &&
		(strings.Contains(lower, `"agent"`) && strings.Contains(lower, `"pass"`)) {
		return "xmrig.login", true
	}
	return "", false
}

func isXMRigLoginParams(raw json.RawMessage) bool {
	if len(raw) == 0 {
		return false
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return false
	}
	_, hasAgent := obj["agent"]
	_, hasPass := obj["pass"]
	_, hasLogin := obj["login"]
	return hasAgent && (hasPass || hasLogin)
}

type peekedConn struct {
	net.Conn
	reader io.Reader
}

func newPeekedConn(conn net.Conn, prefix []byte) net.Conn {
	if len(prefix) == 0 {
		return conn
	}
	return &peekedConn{
		Conn:   conn,
		reader: io.MultiReader(bytes.NewReader(prefix), conn),
	}
}

func (p *peekedConn) Read(b []byte) (int, error) {
	return p.reader.Read(b)
}
