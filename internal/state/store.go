package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/nguiland/platform-apps-git-event-listener/internal/dependencygraph"
	"github.com/nguiland/platform-apps-git-event-listener/internal/events"
	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
	"github.com/nguiland/platform-apps-git-event-listener/internal/pipelinerun"
)

const (
	buildStateBucket = "BUILD_STATE"

	maxEnqueueAttempts = 5
	maxUpdateAttempts  = 5
)

type Store struct {
	kv jetstream.KeyValue
}

func NewStore(
	ctx context.Context,
	js jetstream.JetStream,
) (*Store, error) {
	kv, err := js.CreateOrUpdateKeyValue(
		ctx,
		jetstream.KeyValueConfig{
			Bucket:  buildStateBucket,
			History: 1,
		},
	)
	if err != nil {
		return nil, fmt.Errorf(
			"failed to create build state KV bucket %q: %w",
			buildStateBucket,
			err,
		)
	}

	log.Printf(
		"using NATS KV bucket=%s",
		buildStateBucket,
	)

	return &Store{
		kv: kv,
	}, nil
}

func (s *Store) get(
	ctx context.Context,
	repository k8s.Resource,
) (*RepositoryState, uint64, error) {
	entry, err := s.kv.Get(ctx, repository.String())

	if err != nil {
		if errors.Is(err, jetstream.ErrKeyNotFound) {
			return &RepositoryState{
				NextSequence: 1,
				Builds:       []Build{},
			}, 0, nil
		}

		return nil, 0, fmt.Errorf(
			"failed to get build state for %q: %w",
			repository,
			err,
		)
	}

	var state RepositoryState

	if err := json.Unmarshal(entry.Value(), &state); err != nil {
		return nil, 0, fmt.Errorf(
			"failed to decode build state for %q: %w",
			repository,
			err,
		)
	}

	if state.NextSequence == 0 {
		state.NextSequence = 1
	}

	if state.Builds == nil {
		state.Builds = []Build{}
	}

	return &state, entry.Revision(), nil
}

func (s *Store) State(
	ctx context.Context,
	repository k8s.Resource,
) (*RepositoryState, error) {
	state, _, err := s.get(ctx, repository)
	if err != nil {
		return nil, err
	}

	return state, nil
}

func (s *Store) put(
	ctx context.Context,
	repository k8s.Resource,
	state *RepositoryState,
	revision uint64,
) error {
	data, err := json.Marshal(state)
	if err != nil {
		return fmt.Errorf(
			"failed to encode build state for %q: %w",
			repository,
			err,
		)
	}

	if revision == 0 {
		if _, err := s.kv.Create(ctx, repository.String(), data); err != nil {
			return fmt.Errorf(
				"failed to create build state for %q: %w",
				repository,
				err,
			)
		}

		return nil
	}

	if _, err := s.kv.Update(
		ctx,
		repository.String(),
		data,
		revision,
	); err != nil {
		return fmt.Errorf(
			"failed to update build state for %q: %w",
			repository,
			err,
		)
	}

	return nil
}

func (s *Store) Enqueue(
	ctx context.Context,
	event *events.RepositoryEvent,
	payload []byte,
	graph *dependencygraph.Graph,
) error {
	for attempt := 1; attempt <= maxEnqueueAttempts; attempt++ {
		state, revision, err := s.get(ctx, event.Repository)
		if err != nil {
			return err
		}

		if state.hasProcessedRevision(event.Revision) {
			log.Printf(
				"repository=%s revision=%s already processed; ignoring duplicate event",
				event.Repository,
				event.Revision,
			)

			return nil
		}

		if buildExists(state, event.Revision) {
			log.Printf(
				"repository=%s revision=%s already exists in build state; ignoring duplicate event",
				event.Repository,
				event.Revision,
			)

			return nil
		}

		sequence := state.NextSequence

		err = pipelinerun.ValidateName(
			pipelinerun.NameArgs{
				Repository: event.Repository,
				Pipeline:   event.Pipeline,
				Revision:   event.Revision,
				Sequence:   sequence,
			},
		)
		if err != nil {
			return fmt.Errorf(
				"invalid PipelineRun name for repository=%s revision=%s sequence=%d: %w",
				event.Repository,
				event.Revision,
				sequence,
				err,
			)
		}

		dependencies, err := s.buildDependencies(ctx, event.Repository, graph)
		if err != nil {
			return err
		}

		state.NextSequence++

		state.Builds = append(
			state.Builds,
			Build{
				Sequence:             sequence,
				Revision:             event.Revision,
				Pipeline:             event.Pipeline,
				EventListenerAddress: event.EventListenerAddress,
				Payload:              string(payload),
				Status:               BuildStatusWaiting,
				Dependencies:         dependencies,
			},
		)

		if err := s.put(ctx, event.Repository, state, revision); err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}

			if !errors.Is(err, jetstream.ErrKeyRevisionMismatch) && !errors.Is(err, jetstream.ErrKeyExists) {
				return err
			}

			log.Printf(
				"concurrent build enqueue detected; retrying repository=%s attempt=%d/%d",
				event.Repository,
				attempt,
				maxEnqueueAttempts,
			)

			continue
		}

		log.Printf(
			"queued repository=%s sequence=%d revision=%s",
			event.Repository,
			sequence,
			event.Revision,
		)

		return nil
	}

	return fmt.Errorf(
		"failed to enqueue build for repository=%q after %d attempts",
		event.Repository,
		maxEnqueueAttempts,
	)
}

func (s *Store) buildDependencies(
	ctx context.Context,
	repository k8s.Resource,
	graph *dependencygraph.Graph,
) ([]Dependency, error) {
	parents := graph.Parents(repository)

	dependencies := make([]Dependency, 0, len(parents))

	for _, parent := range parents {
		parentState, _, err := s.get(ctx, parent)
		if err != nil {
			return nil, fmt.Errorf(
				"failed to get repository state for dependency=%s of repository=%s: %w",
				parent,
				repository,
				err,
			)
		}

		sequence := parentState.RequiredSequence()

		if sequence == 0 {
			sequence = parentState.NextSequence
		}

		dependencies = append(
			dependencies,
			Dependency{
				Repository: parent,
				Sequence:   sequence,
			},
		)
	}

	return dependencies, nil
}

func buildExists(
	state *RepositoryState,
	revision string,
) bool {
	for _, build := range state.Builds {
		if build.Revision == revision {
			return true
		}
	}

	return false
}

func (s *Store) StatesByRepository(
	ctx context.Context,
	repositories []k8s.Resource,
) (map[k8s.Resource]*RepositoryState, error) {
	statesByRepository := make(map[k8s.Resource]*RepositoryState, len(repositories))

	for _, repository := range repositories {
		state, _, err := s.get(ctx, repository)
		if err != nil {
			return nil, err
		}

		statesByRepository[repository] = state
	}

	return statesByRepository, nil
}

func (s *Store) Update(
	ctx context.Context,
	repository k8s.Resource,
	update func(*RepositoryState) error,
) error {
	for attempt := 1; attempt <= maxUpdateAttempts; attempt++ {
		state, revision, err := s.get(ctx, repository)
		if err != nil {
			return err
		}

		if err := update(state); err != nil {
			if errors.Is(err, ErrStateChanged) {
				continue
			}

			return err
		}

		err = s.put(ctx, repository, state, revision)
		if err == nil {
			return nil
		}

		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}

		if !errors.Is(err, jetstream.ErrKeyRevisionMismatch) &&
			!errors.Is(err, jetstream.ErrKeyExists) {
			return err
		}

		log.Printf(
			"concurrent build state update detected; retrying repository=%s attempt=%d/%d",
			repository,
			attempt,
			maxUpdateAttempts,
		)
	}

	return fmt.Errorf(
		"failed to update build state for %q after %d attempts",
		repository,
		maxUpdateAttempts,
	)
}
