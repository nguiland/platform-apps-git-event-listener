package state

import (
	"time"

	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
)

type BuildStatus string

const (
	BuildStatusWaiting  BuildStatus = "waiting"
	BuildStatusStarting BuildStatus = "starting"
	BuildStatusRunning  BuildStatus = "running"
	BuildStatusFailed   BuildStatus = "failed"
)

type Build struct {
	Sequence uint64 `json:"sequence"`

	Revision string `json:"revision"`

	Pipeline             *k8s.Resource `json:"pipeline"`
	EventListenerAddress string        `json:"eventListenerAddress"`

	Payload string `json:"payload"`

	Status BuildStatus `json:"status"`

	Dependencies []Dependency `json:"dependencies,omitempty"`

	RetryCount uint32     `json:"retryCount,omitempty"`
	RetryAt    *time.Time `json:"retryAt,omitempty"`
	StartedAt  *time.Time `json:"startedAt,omitempty"`
}
