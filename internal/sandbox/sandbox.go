package sandbox

import (
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/starsrc/bowl/internal/idval"
	"github.com/starsrc/bowl/internal/layer"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/volume"
)

type ID string

const MaxIDLength = idval.DefaultMaxLength

func (id ID) Validate() error {
	return idval.Validate(string(id), "sandbox id", MaxIDLength, ErrInvalidInput)
}

func generateID() (ID, error) {
	id, err := uuid.NewV7()
	if err != nil {
		return "", fmt.Errorf("sandbox: generate uuid v7: %w", err)
	}
	return ID(id.String()), nil
}

type Status string

const (
	StatusRunning Status = "running"
	StatusStopped Status = "stopped"
)

type Sandbox struct {
	ID             ID
	Status         Status
	VolumeID       volume.VolumeID
	Branch         string
	CommitID       volume.CommitID
	BaseCommitID   volume.CommitID
	BaseLayerID    layer.LayerID
	MountID        volume.MountID
	ReadOnly       bool
	VCPUCount      int
	MemSizeMiB     int
	EgressPolicyID egress.PolicyID
	WorkDir        string
	VhostSocket    string
	ExposedPorts   []uint16
	Ingress        *IngressSummary
	Egress         *egress.Attachment
	CreatedAt      time.Time
	StoppedAt      time.Time
}
