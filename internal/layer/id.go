package layer

import "github.com/starsrc/bowl/internal/layer/core"

func GenerateLayerID() (LayerID, error) {
	return core.GenerateLayerID()
}

func ValidateLayerID(id LayerID) error {
	return core.ValidateLayerID(id)
}

func ValidateEntryName(name string) error {
	return core.ValidateEntryName(name)
}

func ValidateXattrName(name string) error {
	return core.ValidateXattrName(name)
}
