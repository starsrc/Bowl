package disk

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"
)

const (
	InoSegmentSize   uint32 = 1 << 20
	maxReplicaSalt   uint32 = (1 << 28) - 1
	nodeMetaFileName        = "node.json"
)

type nodeMetaState struct {
	NodeID        string `json:"node_id"`
	ReplicaSalt   uint32 `json:"replica_salt"`
	ReservedInoLo uint32 `json:"reserved_ino_lo"`
}

type nodeInoAllocator struct {
	dir       string
	path      string
	nodeID    string
	nextState atomic.Uint64
	resState  atomic.Uint64
	mu        sync.Mutex
	randSalt  func(exclude uint32) (uint32, error)
}

func cryptoRandReplicaSalt(exclude uint32) (uint32, error) {
	var buf [4]byte
	for {
		if _, err := rand.Read(buf[:]); err != nil {
			return 0, err
		}
		salt := binary.BigEndian.Uint32(buf[:]) & maxReplicaSalt
		if salt >= 1 && salt <= maxReplicaSalt && salt != exclude {
			return salt, nil
		}
	}
}

func persistNodeMetaAtomic(dir, path string, state nodeMetaState) error {
	raw, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	tmpFile, err := os.CreateTemp(dir, "node.json.*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmpFile.Name()
	if _, err = tmpFile.Write(raw); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err = tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err = tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err = os.Rename(tmpPath, path); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return syncDir(dir)
}

func openNodeInoAllocator(dataDir string) (*nodeInoAllocator, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, err
	}
	path := filepath.Join(dataDir, nodeMetaFileName)

	var (
		nodeID         string
		salt           uint32
		prevReservedLo uint32
	)
	raw, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		nodeID = uuid.NewString()
		salt, err = cryptoRandReplicaSalt(0)
		if err != nil {
			return nil, err
		}
		prevReservedLo = 0
	case err != nil:
		return nil, err
	default:
		var st nodeMetaState
		if decErr := json.Unmarshal(raw, &st); decErr != nil {
			return nil, decErr
		}
		parsedID, parseErr := uuid.Parse(st.NodeID)
		if parseErr != nil || parsedID == uuid.Nil {
			return nil, ErrInvalidValue
		}
		if st.ReplicaSalt < 1 || st.ReplicaSalt > maxReplicaSalt {
			return nil, ErrInvalidValue
		}
		nodeID = st.NodeID
		salt = st.ReplicaSalt
		prevReservedLo = st.ReservedInoLo
	}

	var (
		startLo       uint32
		newReservedLo uint32
	)
	if uint64(prevReservedLo)+uint64(InoSegmentSize) > math.MaxUint32 {
		salt, err = cryptoRandReplicaSalt(salt)
		if err != nil {
			return nil, err
		}
		startLo = 1
		newReservedLo = InoSegmentSize
	} else {
		startLo = prevReservedLo + 1
		newReservedLo = prevReservedLo + InoSegmentSize
	}

	if err := persistNodeMetaAtomic(dataDir, path, nodeMetaState{
		NodeID:        nodeID,
		ReplicaSalt:   salt,
		ReservedInoLo: newReservedLo,
	}); err != nil {
		return nil, err
	}

	a := &nodeInoAllocator{
		dir:      dataDir,
		path:     path,
		nodeID:   nodeID,
		randSalt: cryptoRandReplicaSalt,
	}
	a.nextState.Store((uint64(salt) << 32) | uint64(startLo))
	a.resState.Store((uint64(salt) << 32) | uint64(newReservedLo))
	return a, nil
}

func (a *nodeInoAllocator) nextSalt(exclude uint32) (uint32, error) {
	fn := a.randSalt
	if fn == nil {
		fn = cryptoRandReplicaSalt
	}
	return fn(exclude)
}

func (a *nodeInoAllocator) Alloc() (uint64, error) {
	for {
		cur := a.nextState.Load()
		res := a.resState.Load()
		curSalt := uint32(cur >> 32)
		resSalt := uint32(res >> 32)
		curLo := uint32(cur)
		resLo := uint32(res)
		if curSalt == resSalt && curLo != 0 && curLo <= resLo {
			var next uint64
			if curLo == math.MaxUint32 {
				next = uint64(curSalt) << 32
			} else {
				next = (uint64(curSalt) << 32) | uint64(curLo+1)
			}
			if a.nextState.CompareAndSwap(cur, next) {
				return cur, nil
			}
			continue
		}
		if err := a.refillOrRotate(); err != nil {
			return 0, err
		}
	}
}

func (a *nodeInoAllocator) refillOrRotate() error {
	a.mu.Lock()
	defer a.mu.Unlock()

	cur := a.nextState.Load()
	res := a.resState.Load()
	curSalt := uint32(cur >> 32)
	resSalt := uint32(res >> 32)
	curLo := uint32(cur)
	resLo := uint32(res)
	if curSalt == resSalt && curLo != 0 && curLo <= resLo {
		return nil
	}

	if curLo != 0 && uint64(resLo)+uint64(InoSegmentSize) <= math.MaxUint32 {
		newResLo := resLo + InoSegmentSize
		if a.path != "" {
			if err := persistNodeMetaAtomic(a.dir, a.path, nodeMetaState{
				NodeID:        a.nodeID,
				ReplicaSalt:   resSalt,
				ReservedInoLo: newResLo,
			}); err != nil {
				return err
			}
		}
		a.resState.Store((uint64(resSalt) << 32) | uint64(newResLo))
		return nil
	}

	newSalt, err := a.nextSalt(resSalt)
	if err != nil {
		return err
	}
	newResLo := InoSegmentSize
	if a.path != "" {
		if err := persistNodeMetaAtomic(a.dir, a.path, nodeMetaState{
			NodeID:        a.nodeID,
			ReplicaSalt:   newSalt,
			ReservedInoLo: newResLo,
		}); err != nil {
			return err
		}
	}
	a.nextState.Store((uint64(newSalt) << 32) | 1)
	a.resState.Store((uint64(newSalt) << 32) | uint64(newResLo))
	return nil
}

func (a *nodeInoAllocator) LastAllocatedLo() uint32 {
	curLo := uint32(a.nextState.Load())
	if curLo == 0 {
		return math.MaxUint32
	}
	return curLo - 1
}

func (a *nodeInoAllocator) Close() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.path == "" {
		return nil
	}
	cur := a.nextState.Load()
	salt := uint32(cur >> 32)
	curLo := uint32(cur)
	var lastAllocatedLo uint32
	if curLo == 0 {
		lastAllocatedLo = math.MaxUint32
	} else {
		lastAllocatedLo = curLo - 1
	}
	return persistNodeMetaAtomic(a.dir, a.path, nodeMetaState{
		NodeID:        a.nodeID,
		ReplicaSalt:   salt,
		ReservedInoLo: lastAllocatedLo,
	})
}
