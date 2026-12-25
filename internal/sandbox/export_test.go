package sandbox

import "github.com/starsrc/bowl/internal/volume"

func (m *Manager) BlockDevice(id SandboxID) (*volume.BlockMount, error) {
	inst, err := m.getInstance(nil, id)
	if err != nil {
		return nil, err
	}
	return inst.blk, nil
}
