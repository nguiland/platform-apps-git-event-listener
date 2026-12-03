package server

import (
	"context"
	"fmt"
	"log"
	"math/rand"
	"time"

	"github.com/nguiland/platform-apps-git-event-listener/internal/dependencygraph"
	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
	"github.com/nguiland/platform-apps-git-event-listener/internal/pipelinerun"
	"github.com/nguiland/platform-apps-git-event-listener/internal/state"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"knative.dev/pkg/apis"
)

const (
	maxBuildRetries   uint32 = 3
	initialRetryDelay        = 30 * time.Second
	maxRetryDelay            = 5 * time.Minute
)

type Scheduler struct {
	interval             time.Duration
	timeout              time.Duration
	buildStateStore      *state.Store
	dependencyGraphStore *dependencygraph.Store
	pipelineRunClient    *pipelinerun.PipelineRunClient
}

func NewScheduler(
	interval time.Duration,
	timeout time.Duration,
	buildStateStore *state.Store,
	dependencyGraphStore *dependencygraph.Store,
	pipelineRunClient *pipelinerun.PipelineRunClient,
) *Scheduler {
	return &Scheduler{
		interval:             interval,
		timeout:              timeout,
		buildStateStore:      buildStateStore,
		dependencyGraphStore: dependencyGraphStore,
		pipelineRunClient:    pipelineRunClient,
	}
}

func (s *Scheduler) start(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(s.interval)
		defer ticker.Stop()

		log.Printf(
			"starting DAG scheduler interval=%s",
			s.interval,
		)

		for {
			select {
			case <-ctx.Done():
				log.Printf(
					"stopping DAG scheduler: %v",
					ctx.Err(),
				)

				return

			case <-ticker.C:
				if err := s.schedule(ctx); err != nil {
					log.Printf(
						"DAG scheduler failed: %v",
						err,
					)
				}
			}
		}
	}()
}

func (s *Scheduler) schedule(ctx context.Context) error {
	timeoutCtx, cancel := context.WithTimeout(
		ctx,
		4*time.Minute,
	)
	defer cancel()

	graphsByNamespace := s.dependencyGraphStore.Snapshot()

	repositories := s.repositories(graphsByNamespace)

	statesByRepository, err := s.buildStateStore.StatesByRepository(
		timeoutCtx,
		repositories,
	)
	if err != nil {
		return fmt.Errorf(
			"failed to load repository states: %w",
			err,
		)
	}

	for namespace, graph := range graphsByNamespace {
		if err := s.scheduleNamespace(
			timeoutCtx,
			namespace,
			graph,
			statesByRepository,
		); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}

			log.Printf(
				"failed to schedule namespace=%s: %v",
				namespace,
				err,
			)
		}
	}

	return nil
}

func (s *Scheduler) scheduleNamespace(
	ctx context.Context,
	namespace string,
	graph *dependencygraph.Graph,
	statesByRepository map[k8s.Resource]*state.RepositoryState,
) error {
	repositories := graph.Repositories()

	for _, repository := range repositories {
		state := statesByRepository[repository]
		build := state.Head()

		if build == nil {
			continue
		}

		if err := s.reconcileRepository(
			ctx,
			repository,
			state,
		); err != nil {
			log.Printf(
				"failed to reconcile namespace=%s repository=%s: %v",
				namespace,
				repository,
				err,
			)
		}
	}

	return nil
}

func (s *Scheduler) reconcileRepository(
	ctx context.Context,
	repository k8s.Resource,
	repositoryState *state.RepositoryState,
) error {
	build := repositoryState.Head()

	if build == nil {
		return nil
	}

	switch build.Status {
	case state.BuildStatusWaiting:
		if build.RetryAt != nil && time.Now().Before(*build.RetryAt) {
			return nil
		}

		dependency, satisfied := s.dependenciesSatisfied(
			ctx,
			build,
		)
		if !satisfied {
			log.Printf(
				"repository=%s sequence=%d revision=%s waiting for dependency=%s requiredSequence=%d",
				repository,
				build.Sequence,
				build.Revision,
				dependency.Repository,
				dependency.Sequence,
			)

			return nil
		}

		return s.startBuild(
			ctx,
			repository,
			build,
		)

	case state.BuildStatusStarting:
		return s.checkStartingBuild(
			ctx,
			repository,
			build,
		)

	case state.BuildStatusRunning:
		return s.checkRunningBuild(
			ctx,
			repository,
			build,
		)

	case state.BuildStatusFailed:
		if build.RetryCount < maxBuildRetries {
			retryCount := build.RetryCount + 1
			retryAt := time.Now().UTC().Add(retryDelay(retryCount))

			log.Printf(
				"retrying failed build repository=%s sequence=%d revision=%s retry=%d/%d at=%s",
				repository,
				build.Sequence,
				build.Revision,
				retryCount,
				maxBuildRetries,
				retryAt.Format(time.RFC3339),
			)

			return s.scheduleBuildRetry(
				ctx,
				repository,
				build.Sequence,
				retryAt,
			)
		}

		log.Printf(
			"build exhausted %d retries; discarding failed build to allow later builds to proceed; repository=%s sequence=%d revision=%s",
			maxBuildRetries,
			repository,
			build.Sequence,
			build.Revision,
		)

		return s.discardFailedBuild(
			ctx,
			repository,
			build.Sequence,
		)

	default:
		return fmt.Errorf(
			"repository=%s has unexpected build status=%q",
			repository,
			build.Status,
		)
	}
}

func (s *Scheduler) dependenciesSatisfied(
	ctx context.Context,
	build *state.Build,
) (state.Dependency, bool) {
	for _, dependency := range build.Dependencies {
		if dependency.Sequence == 0 {
			return dependency, false
		}

		state, err := s.buildStateStore.State(
			ctx,
			dependency.Repository,
		)
		if err != nil {
			log.Printf(
				"failed to get dependency state repository=%s: %v",
				dependency.Repository,
				err,
			)

			return dependency, false
		}

		if state.LastSucceededSequence < dependency.Sequence {
			return dependency, false
		}
	}

	return state.Dependency{}, true
}

func (s *Scheduler) startBuild(
	ctx context.Context,
	repository k8s.Resource,
	build *state.Build,
) error {
	pipelineRunName := buildPipelineRunName(repository, build)

	log.Printf(
		"starting build repository=%s sequence=%d revision=%s attempt=%d/%d pipeline=%s pipelineRun=%s",
		repository,
		build.Sequence,
		build.Revision,
		build.RetryCount+1,
		maxBuildRetries+1,
		build.Pipeline,
		pipelineRunName,
	)

	if err := s.buildStateStore.Update(
		ctx,
		repository,
		func(repositoryState *state.RepositoryState) error {
			return repositoryState.StartBuild(build.Sequence)
		},
	); err != nil {
		return fmt.Errorf(
			"failed to mark build as starting; repository=%s sequence=%d revision=%s: %w",
			repository,
			build.Sequence,
			build.Revision,
			err,
		)
	}

	if err := s.pipelineRunClient.ForwardToEventListener(
		ctx,
		build.Pipeline,
		build.EventListenerAddress,
		pipelineRunName,
		[]byte(build.Payload),
	); err != nil {
		return fmt.Errorf(
			"failed to start build; repository=%s sequence=%d revision=%s: %w",
			repository,
			build.Sequence,
			build.Revision,
			err,
		)
	}

	return s.buildStateStore.Update(
		ctx,
		repository,
		func(repositoryState *state.RepositoryState) error {
			return repositoryState.MarkBuildRunning(build.Sequence)
		},
	)
}

func (s *Scheduler) checkStartingBuild(
	ctx context.Context,
	repository k8s.Resource,
	build *state.Build,
) error {
	pipelineRunName := buildPipelineRunName(repository, build)

	_, err := s.pipelineRunClient.Get(
		ctx,
		build.Pipeline.Namespace,
		pipelineRunName,
	)

	if err == nil {
		log.Printf(
			"found PipelineRun=%s for starting build; marking build as running; repository=%s sequence=%d revision=%s",
			pipelineRunName,
			repository,
			build.Sequence,
			build.Revision,
		)

		return s.buildStateStore.Update(
			ctx,
			repository,
			func(repositoryState *state.RepositoryState) error {
				return repositoryState.MarkBuildRunning(build.Sequence)
			},
		)
	}

	if !apierrors.IsNotFound(err) {
		return fmt.Errorf(
			"failed to get PipelineRun %q: %w",
			pipelineRunName,
			err,
		)
	}

	if build.StartedAt == nil {
		return nil
	}

	if time.Since(*build.StartedAt) < s.timeout {
		return nil
	}

	return s.handleMissingPipelineRun(
		ctx,
		repository,
		build,
	)
}

func (s *Scheduler) checkRunningBuild(
	ctx context.Context,
	repository k8s.Resource,
	build *state.Build,
) error {
	pipelineRunName := buildPipelineRunName(repository, build)

	pipelineRun, err := s.pipelineRunClient.Get(
		ctx,
		build.Pipeline.Namespace,
		pipelineRunName,
	)

	if apierrors.IsNotFound(err) {
		return s.handleMissingPipelineRun(
			ctx,
			repository,
			build,
		)
	}

	if err != nil {
		return fmt.Errorf(
			"failed to get PipelineRun %q: %w",
			pipelineRunName,
			err,
		)
	}

	condition := pipelineRun.Status.GetCondition(
		apis.ConditionSucceeded,
	)

	if condition == nil {
		return nil
	}

	switch condition.Status {
	case corev1.ConditionTrue:
		return s.markBuildSucceeded(
			ctx,
			repository,
			build.Sequence,
			build.Revision,
		)

	case corev1.ConditionFalse:
		return s.handleFailedBuild(
			ctx,
			repository,
			build,
			pipelineRunName,
		)

	default:
		return nil
	}
}

func (s *Scheduler) handleMissingPipelineRun(
	ctx context.Context,
	repository k8s.Resource,
	build *state.Build,
) error {
	if build.StartedAt == nil {
		return nil
	}

	if time.Since(*build.StartedAt) < s.timeout {
		return nil
	}

	pipelineRunName := buildPipelineRunName(repository, build)

	log.Printf(
		"PipelineRun=%s was not found after start timeout; marking build as failed; repository=%s sequence=%d revision=%s",
		pipelineRunName,
		repository,
		build.Sequence,
		build.Revision,
	)

	return s.markBuildFailed(
		ctx,
		repository,
		build.Sequence,
	)
}

func (s *Scheduler) handleFailedBuild(
	ctx context.Context,
	repository k8s.Resource,
	build *state.Build,
	pipelineRunName string,
) error {
	log.Printf(
		"PipelineRun=%s failed; marking build as failed; repository=%s sequence=%d revision=%s",
		pipelineRunName,
		repository,
		build.Sequence,
		build.Revision,
	)

	return s.markBuildFailed(
		ctx,
		repository,
		build.Sequence,
	)
}

func (s *Scheduler) markBuildSucceeded(
	ctx context.Context,
	repository k8s.Resource,
	sequence uint64,
	revision string,
) error {
	log.Printf(
		"build succeeded repository=%s sequence=%d revision=%s",
		repository,
		sequence,
		revision,
	)

	return s.buildStateStore.Update(
		ctx,
		repository,
		func(repositoryState *state.RepositoryState) error {
			return repositoryState.MarkBuildSucceeded(
				sequence,
				revision,
			)
		},
	)
}

func (s *Scheduler) markBuildFailed(
	ctx context.Context,
	repository k8s.Resource,
	sequence uint64,
) error {
	return s.buildStateStore.Update(
		ctx,
		repository,
		func(repositoryState *state.RepositoryState) error {
			return repositoryState.MarkBuildFailed(
				sequence,
			)
		},
	)
}

func (s *Scheduler) discardFailedBuild(
	ctx context.Context,
	repository k8s.Resource,
	sequence uint64,
) error {
	return s.buildStateStore.Update(
		ctx,
		repository,
		func(repositoryState *state.RepositoryState) error {
			return repositoryState.DiscardFailedBuild(sequence)
		},
	)
}

func (s *Scheduler) scheduleBuildRetry(
	ctx context.Context,
	repository k8s.Resource,
	sequence uint64,
	retryAt time.Time,
) error {
	return s.buildStateStore.Update(
		ctx,
		repository,
		func(repositoryState *state.RepositoryState) error {
			return repositoryState.ScheduleRetry(sequence, retryAt)
		},
	)
}

func buildPipelineRunName(
	repository k8s.Resource,
	build *state.Build,
) string {
	return pipelinerun.Name(
		pipelinerun.NameArgs{
			Repository: repository,
			Pipeline:   build.Pipeline,
			Revision:   build.Revision,
			Sequence:   build.Sequence,
			RetryCount: build.RetryCount,
		})
}

func retryDelay(retryCount uint32) time.Duration {
	ceiling := initialRetryDelay

	for attempt := uint32(1); attempt < retryCount && ceiling < maxRetryDelay; attempt++ {
		ceiling *= 2
	}

	if ceiling > maxRetryDelay {
		ceiling = maxRetryDelay
	}

	minimum := ceiling / 2
	return minimum + time.Duration(rand.Int63n(int64(ceiling-minimum)))
}

func (*Scheduler) repositories(
	graphsByNamespace map[string]*dependencygraph.Graph,
) []k8s.Resource {
	repositorySet := make(map[k8s.Resource]struct{})

	for _, graph := range graphsByNamespace {
		for _, repository := range graph.Repositories() {
			repositorySet[repository] = struct{}{}

			for _, dependency := range graph.Parents(repository) {
				repositorySet[dependency] = struct{}{}
			}
		}
	}

	repositories := make(
		[]k8s.Resource,
		0,
		len(repositorySet),
	)

	for repository := range repositorySet {
		repositories = append(
			repositories,
			repository,
		)
	}

	return repositories
}
