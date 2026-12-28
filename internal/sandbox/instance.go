package sandbox

import (
	"context"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/starsrc/bowl/internal/sandbox/agentproto"
	"github.com/starsrc/bowl/internal/sandbox/egress"
	"github.com/starsrc/bowl/internal/sandbox/ratelimit"
	"github.com/starsrc/bowl/internal/sandbox/vhostblk"
	"github.com/starsrc/bowl/internal/sandbox/vmm"
	"github.com/starsrc/bowl/internal/volume"
)

type instance struct {
	id                ID
	volumeID          volume.VolumeID
	branch            string
	commitID          volume.CommitID
	readOnly          bool
	vcpuCount         int
	memSizeMiB        int
	egressPolicyID    egress.PolicyID
	workDir           string
	chrootInstanceDir string
	vhostSocket       string
	vsockSocket       string
	vsockCID          uint32
	agentPort         uint32
	caCertPath        string
	exposedPorts      []uint16
	exposedPortSet    map[uint16]struct{}
	baseEnv           []string
	ingressLimiter    *ratelimit.Bucket
	ingressRegistered bool
	ingressSummary    *IngressSummary
	ingressAuthSecret []byte
	egressAtt         *egress.Attachment
	createdAt         time.Time

	blk       *volume.BlockMount
	blkServer vhostblk.Server
	vm        vmm.VM
	agent     *agentproto.Client

	hbCancel    context.CancelFunc
	hbDone      chan struct{}
	flushCancel context.CancelFunc
	flushDone   chan struct{}
	flushNotify chan struct{}

	commitMu       sync.Mutex
	freezeTimedOut atomic.Bool

	stateMu   sync.Mutex
	destroyed bool
	stoppedAt time.Time
}

func (i *instance) isDestroyed() bool {
	i.stateMu.Lock()
	defer i.stateMu.Unlock()
	return i.destroyed
}

func (i *instance) markDestroyed(at time.Time) bool {
	i.stateMu.Lock()
	defer i.stateMu.Unlock()
	if i.destroyed {
		return false
	}
	i.destroyed = true
	i.stoppedAt = at
	return true
}

func (i *instance) stateSnapshot() (bool, time.Time) {
	i.stateMu.Lock()
	defer i.stateMu.Unlock()
	return i.destroyed, i.stoppedAt
}

func (i *instance) info() Sandbox {
	destroyed, stoppedAt := i.stateSnapshot()

	status := StatusRunning
	if destroyed {
		status = StatusStopped
	}
	var egressCopy *egress.Attachment
	if i.egressAtt != nil {
		cp := *i.egressAtt
		cp.CACertPEM = slices.Clone(i.egressAtt.CACertPEM)
		cp.Env = maps.Clone(i.egressAtt.Env)
		egressCopy = &cp
	}
	var ingressCopy *IngressSummary
	if i.ingressSummary != nil {
		cp := *i.ingressSummary
		ingressCopy = &cp
	}

	sb := Sandbox{
		ID:             i.id,
		Status:         status,
		VolumeID:       i.volumeID,
		Branch:         i.branch,
		CommitID:       i.commitID,
		ReadOnly:       i.readOnly,
		VCPUCount:      i.vcpuCount,
		MemSizeMiB:     i.memSizeMiB,
		EgressPolicyID: i.egressPolicyID,
		WorkDir:        i.workDir,
		VhostSocket:    i.vhostSocket,
		ExposedPorts:   slices.Clone(i.exposedPorts),
		Ingress:        ingressCopy,
		Egress:         egressCopy,
		CreatedAt:      i.createdAt,
		StoppedAt:      stoppedAt,
	}
	if i.blk != nil {
		sb.BaseCommitID = i.blk.BaseCommitID()
		sb.BaseLayerID = i.blk.BaseLayerID()
		sb.MountID = i.blk.Mount().ID
	}
	return sb
}
