package state

import (
	"errors"
	"slices"
	"time"
)

const processedRevisionLimit = 100

var ErrStateChanged = errors.New("repository state changed")

type RepositoryState struct {
	NextSequence uint64 `json:"nextSequence"`

	LastSucceededSequence uint64 `json:"lastSucceededSequence"`
	LastSucceededRevision string `json:"lastSucceededRevision,omitempty"`

	ProcessedRevisions []string `json:"processedRevisions,omitempty"`
	Builds             []Build  `json:"builds"`
}

func (s *RepositoryState) Head() *Build {
	if len(s.Builds) == 0 {
		return nil
	}

	return &s.Builds[0]
}

func (s *RepositoryState) RequiredSequence() uint64 {
	if len(s.Builds) > 0 {
		return s.Builds[len(s.Builds)-1].Sequence
	}

	return s.LastSucceededSequence
}

func (s *RepositoryState) hasProcessedRevision(revision string) bool {
	if s.LastSucceededRevision == revision {
		return true
	}

	return slices.Contains(s.ProcessedRevisions, revision)
}

func (s *RepositoryState) recordProcessedRevision(revision string) {
	if revision == "" {
		return
	}

	if slices.Contains(s.ProcessedRevisions, revision) {
		return
	}

	s.ProcessedRevisions = append(s.ProcessedRevisions, revision)
	if len(s.ProcessedRevisions) > processedRevisionLimit {
		s.ProcessedRevisions = append(
			[]string(nil),
			s.ProcessedRevisions[len(s.ProcessedRevisions)-processedRevisionLimit:]...,
		)
	}
}

func (s *RepositoryState) StartBuild(
	sequence uint64,
) error {
	head := s.Head()

	if head == nil || head.Sequence != sequence {
		return ErrStateChanged
	}

	now := time.Now().UTC()

	head.Status = BuildStatusStarting
	head.StartedAt = &now
	head.RetryAt = nil

	return nil
}

func (s *RepositoryState) MarkBuildRunning(
	sequence uint64,
) error {
	head := s.Head()

	if head == nil || head.Sequence != sequence {
		return ErrStateChanged
	}

	if head.Status != BuildStatusStarting {
		return ErrStateChanged
	}

	head.Status = BuildStatusRunning

	return nil
}

func (s *RepositoryState) MarkBuildSucceeded(
	sequence uint64,
	revision string,
) error {
	head := s.Head()

	if head == nil || head.Sequence != sequence {
		return ErrStateChanged
	}

	s.recordProcessedRevision(s.LastSucceededRevision)
	s.recordProcessedRevision(revision)
	s.LastSucceededSequence = sequence
	s.LastSucceededRevision = revision
	s.Builds = s.Builds[1:]

	return nil
}

func (s *RepositoryState) MarkBuildFailed(sequence uint64) error {
	head := s.Head()
	if head == nil || head.Sequence != sequence {
		return ErrStateChanged
	}

	if head.Status != BuildStatusStarting && head.Status != BuildStatusRunning {
		return ErrStateChanged
	}

	head.Status = BuildStatusFailed

	return nil
}

func (s *RepositoryState) DiscardFailedBuild(sequence uint64) error {
	head := s.Head()
	if head == nil || head.Sequence != sequence || head.Status != BuildStatusFailed {
		return ErrStateChanged
	}

	s.recordProcessedRevision(head.Revision)
	s.Builds = s.Builds[1:]

	return nil
}

func (s *RepositoryState) ScheduleRetry(
	sequence uint64,
	retryAt time.Time,
) error {
	head := s.Head()

	if head == nil || head.Sequence != sequence {
		return ErrStateChanged
	}

	if head.Status != BuildStatusFailed {
		return ErrStateChanged
	}

	head.RetryCount++
	head.RetryAt = &retryAt
	head.Status = BuildStatusWaiting
	head.StartedAt = nil

	return nil
}
