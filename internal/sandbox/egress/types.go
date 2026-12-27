package egress

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/starsrc/bowl/internal/idval"
)

const (
	MasterKeySize = 32
	MaxIDLength   = idval.DefaultMaxLength
)

type PolicyID string

type SecretID string

type Action string

const (
	ActionAllow Action = "allow"
	ActionDeny  Action = "deny"
)

type Policy struct {
	ID              PolicyID
	Name            string
	DefaultAction   Action
	AllowDomains    []string
	DenyDomains     []string
	AllowCIDRs      []string
	DenyCIDRs       []string
	AllowedPorts    []int
	AllowPrivateIPs bool
	SecretIDs       []SecretID
	CreatedAt       time.Time
	UpdatedAt       time.Time
}

type Secret struct {
	ID           SecretID
	Name         string
	Placeholder  string
	AllowedHosts []string
	HeaderNames  []string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

type InlineSecret struct {
	ID           SecretID
	Name         string
	Placeholder  string
	Value        string
	AllowedHosts []string
	HeaderNames  []string
}

type runtimeSecret struct {
	ID           SecretID
	Placeholder  string
	Value        string
	AllowedHosts []string
	HeaderNames  []string
}

type CreatePolicyOptions struct {
	ID              PolicyID
	Name            string
	DefaultAction   Action
	AllowDomains    []string
	DenyDomains     []string
	AllowCIDRs      []string
	DenyCIDRs       []string
	AllowedPorts    []int
	AllowPrivateIPs bool
	SecretIDs       []SecretID
}

type UpdatePolicyOptions struct {
	Name            string
	DefaultAction   Action
	AllowDomains    []string
	DenyDomains     []string
	AllowCIDRs      []string
	DenyCIDRs       []string
	AllowedPorts    []int
	AllowPrivateIPs bool
}

type CreateSecretOptions struct {
	ID           SecretID
	Name         string
	Placeholder  string
	Value        string
	AllowedHosts []string
	HeaderNames  []string
}

type UpdateSecretOptions struct {
	Name         string
	Placeholder  string
	Value        *string
	AllowedHosts []string
	HeaderNames  []string
}

func GeneratePolicyID() (PolicyID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("egress: generate policy id: %w", err)
	}
	return PolicyID(id.String()), nil
}

func GenerateSecretID() (SecretID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("egress: generate secret id: %w", err)
	}
	return SecretID(id.String()), nil
}

func ValidatePolicyID(id PolicyID) error {
	return idval.Validate(string(id), "policy id", MaxIDLength, ErrInvalidInput)
}

func ValidateSecretID(id SecretID) error {
	return idval.Validate(string(id), "secret id", MaxIDLength, ErrInvalidInput)
}
