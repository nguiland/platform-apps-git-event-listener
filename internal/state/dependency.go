package state

import (
	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
)

type Dependency struct {
	Repository k8s.Resource `json:"repository"`
	Sequence   uint64       `json:"sequence"`
}
