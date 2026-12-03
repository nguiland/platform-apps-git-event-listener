package state

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestDiscardFailedBuild_HeadBuildStatusIsFailed_DiscardHead(t *testing.T) {
	repositoryState := &RepositoryState{
		LastSucceededSequence: 3,
		Builds: []Build{
			{
				Sequence: 4,
				Revision: "failed-revision",
				Status:   BuildStatusFailed,
			},
			{
				Sequence: 5,
				Status:   BuildStatusWaiting,
			},
		},
	}

	if err := repositoryState.DiscardFailedBuild(4); err != nil {
		t.Fatalf("DiscardFailedBuild() error = %v", err)
	}

	head := repositoryState.Head()
	if head == nil {
		t.Fatal("Head() = nil, want the next queued build")
	}
	if head.Sequence != 5 {
		t.Errorf("Head().Sequence = %d, want 5", head.Sequence)
	}
	if head.Status != BuildStatusWaiting {
		t.Errorf("Head().Status = %q, want %q", head.Status, BuildStatusWaiting)
	}
	if repositoryState.LastSucceededSequence != 3 {
		t.Errorf("LastSucceededSequence = %d, want 3", repositoryState.LastSucceededSequence)
	}
	if !repositoryState.hasProcessedRevision("failed-revision") {
		t.Error("failed terminal revision was not recorded as processed")
	}
}

func TestDiscardFailedBuild_HeadBuildStatusIsNotFailed_ReturnError(t *testing.T) {
	repositoryState := &RepositoryState{
		Builds: []Build{
			{
				Sequence: 4,
				Status:   BuildStatusWaiting,
			},
		},
	}

	err := repositoryState.DiscardFailedBuild(4)
	if !errors.Is(err, ErrStateChanged) {
		t.Fatalf("DiscardFailedBuild() error = %v, want %v", err, ErrStateChanged)
	}
	if len(repositoryState.Builds) != 1 {
		t.Errorf("len(Builds) = %d, want 1", len(repositoryState.Builds))
	}
}

func TestScheduleRetry_HeadBuildStatusIsFailed_ScheduleNextAttempt(t *testing.T) {
	startedAt := time.Now().UTC()
	retryAt := startedAt.Add(time.Minute)
	repositoryState := &RepositoryState{
		Builds: []Build{
			{
				Sequence:   4,
				Status:     BuildStatusFailed,
				RetryCount: 1,
				StartedAt:  &startedAt,
			},
		},
	}

	if err := repositoryState.ScheduleRetry(4, retryAt); err != nil {
		t.Fatalf("ScheduleRetry() error = %v", err)
	}

	build := repositoryState.Head()
	if build.Status != BuildStatusWaiting {
		t.Errorf("Status = %q, want %q", build.Status, BuildStatusWaiting)
	}
	if build.RetryCount != 2 {
		t.Errorf("RetryCount = %d, want 2", build.RetryCount)
	}
	if build.RetryAt == nil || !build.RetryAt.Equal(retryAt) {
		t.Errorf("RetryAt = %v, want %v", build.RetryAt, retryAt)
	}
	if build.StartedAt != nil {
		t.Errorf("StartedAt = %v, want nil", build.StartedAt)
	}
}

func TestScheduleRetry_HeadBuildStatusIsNotFailed_ReturnError(t *testing.T) {
	repositoryState := &RepositoryState{
		Builds: []Build{
			{
				Sequence: 4,
				Status:   BuildStatusWaiting,
			},
		},
	}

	err := repositoryState.ScheduleRetry(4, time.Now())
	if !errors.Is(err, ErrStateChanged) {
		t.Fatalf("ScheduleRetry() error = %v, want %v", err, ErrStateChanged)
	}
	if repositoryState.Head().RetryCount != 0 {
		t.Errorf("RetryCount = %d, want 0", repositoryState.Head().RetryCount)
	}
}

func TestMarkBuildSucceeded_HeadSequenceMatches_RecordProcessedRevisions(t *testing.T) {
	repositoryState := &RepositoryState{
		LastSucceededSequence: 1,
		LastSucceededRevision: "previous-revision",
		Builds: []Build{
			{
				Sequence: 2,
				Revision: "current-revision",
				Status:   BuildStatusRunning,
			},
		},
	}

	if err := repositoryState.MarkBuildSucceeded(2, "current-revision"); err != nil {
		t.Fatalf("MarkBuildSucceeded() error = %v", err)
	}

	for _, revision := range []string{"previous-revision", "current-revision"} {
		if !repositoryState.hasProcessedRevision(revision) {
			t.Errorf("revision %q was not recorded as processed", revision)
		}
	}
}

func TestRecordProcessedRevision_HistoryExceedsLimit_KeepMostRecent(t *testing.T) {
	repositoryState := &RepositoryState{}

	for revision := 0; revision <= processedRevisionLimit; revision++ {
		repositoryState.recordProcessedRevision(fmt.Sprintf("revision-%d", revision))
	}

	if len(repositoryState.ProcessedRevisions) != processedRevisionLimit {
		t.Fatalf(
			"len(ProcessedRevisions) = %d, want %d",
			len(repositoryState.ProcessedRevisions),
			processedRevisionLimit,
		)
	}
	if repositoryState.hasProcessedRevision("revision-0") {
		t.Error("oldest revision should have been removed from the bounded history")
	}
	if !repositoryState.hasProcessedRevision(fmt.Sprintf("revision-%d", processedRevisionLimit)) {
		t.Error("newest revision is missing from processed history")
	}
}
