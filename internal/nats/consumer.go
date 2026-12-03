package nats

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/nguiland/platform-apps-git-event-listener/internal/dependencygraph"
	"github.com/nguiland/platform-apps-git-event-listener/internal/events"
	"github.com/nguiland/platform-apps-git-event-listener/internal/state"
)

const (
	streamName   = "FLUX_GITREPOSITORY_EVENTS"
	subject      = "flux.gitrepository.events"
	consumerName = "git-event-listener"

	maxEventDeliveries = 5
	eventRetryDelay    = time.Minute
)

type Consumer struct {
	jetStream            jetstream.JetStream
	buildStateStore      *state.Store
	dependencyGraphStore *dependencygraph.Store
}

func NewConsumer(
	jetStream jetstream.JetStream,
	buildStateStore *state.Store,
	dependencyGraphStore *dependencygraph.Store,
) *Consumer {
	return &Consumer{
		jetStream:            jetStream,
		buildStateStore:      buildStateStore,
		dependencyGraphStore: dependencyGraphStore,
	}
}

func (c *Consumer) Start(
	ctx context.Context,
) error {
	consumer, err := c.jetStream.CreateOrUpdateConsumer(
		ctx,
		streamName,
		jetstream.ConsumerConfig{
			Durable:       consumerName,
			AckPolicy:     jetstream.AckExplicitPolicy,
			AckWait:       10 * time.Minute,
			MaxDeliver:    maxEventDeliveries,
			FilterSubject: subject,
			MaxAckPending: 1,
		},
	)
	if err != nil {
		return fmt.Errorf("failed to configure NATS consumer: %w", err)
	}

	log.Printf(
		"starting NATS consumer stream=%s subject=%s consumer=%s",
		streamName,
		subject,
		consumerName,
	)

	consumeContext, err := consumer.Consume(func(msg jetstream.Msg) {
		c.consume(ctx, msg)
	})
	if err != nil {
		return fmt.Errorf("failed to start NATS consumer: %w", err)
	}
	defer consumeContext.Stop()

	<-ctx.Done()

	log.Printf(
		"stopping NATS consumer: %v",
		ctx.Err(),
	)

	return nil
}

func (c *Consumer) consume(
	ctx context.Context,
	msg jetstream.Msg,
) {
	payload := msg.Data()

	event, err := events.ParseEventPayload(payload)
	if err != nil {
		log.Printf("discarding invalid NATS event: %v", err)

		if ackErr := msg.Ack(); ackErr != nil {
			log.Printf(
				"failed to acknowledge invalid NATS event: %v",
				ackErr,
			)
		}

		return
	}

	event, err = events.ValidateEvent(event)
	if err != nil {
		log.Printf("discarding invalid Flux event: %v", err)

		if ackErr := msg.Ack(); ackErr != nil {
			log.Printf(
				"failed to acknowledge invalid Flux event: %v",
				ackErr,
			)
		}

		return
	}

	metadata, err := msg.Metadata()
	if err != nil {
		log.Printf("failed to get NATS message metadata: %v", err)

		if nakErr := msg.NakWithDelay(eventRetryDelay); nakErr != nil {
			log.Printf("failed to schedule NATS event redelivery: %v", nakErr)
		}

		return
	}

	log.Printf(
		"received NATS event stream=%s sequence=%d delivery=%d repository=%s/%s revision=%s pipeline=%s",
		metadata.Stream,
		metadata.Sequence.Stream,
		metadata.NumDelivered,
		event.Repository.Namespace,
		event.Repository.Name,
		event.Revision,
		event.Pipeline,
	)

	timeoutCtx, cancel := context.WithTimeout(
		ctx,
		30*time.Second,
	)
	defer cancel()

	if err := c.process(timeoutCtx, event, payload); err != nil {
		c.handleProcessingFailure(msg, metadata, err)
		return
	}

	if err := msg.Ack(); err != nil {
		log.Printf(
			"failed to acknowledge NATS event stream=%s sequence=%d: %v",
			metadata.Stream,
			metadata.Sequence.Stream,
			err,
		)

		return
	}

	log.Printf(
		"processed and acknowledged NATS event stream=%s sequence=%d repository=%s revision=%s",
		metadata.Stream,
		metadata.Sequence.Stream,
		event.Repository,
		event.Revision,
	)
}

func (*Consumer) handleProcessingFailure(
	msg jetstream.Msg,
	metadata *jetstream.MsgMetadata,
	processErr error,
) {
	if metadata.NumDelivered >= maxEventDeliveries {
		log.Printf(
			"terminating NATS event after %d deliveries stream=%s sequence=%d: %v",
			metadata.NumDelivered,
			metadata.Stream,
			metadata.Sequence.Stream,
			processErr,
		)

		if err := msg.Term(); err != nil {
			log.Printf(
				"failed to terminate NATS event stream=%s sequence=%d: %v",
				metadata.Stream,
				metadata.Sequence.Stream,
				err,
			)
		}

		return
	}

	log.Printf(
		"retrying NATS event delivery=%d/%d stream=%s sequence=%d after=%s: %v",
		metadata.NumDelivered,
		maxEventDeliveries,
		metadata.Stream,
		metadata.Sequence.Stream,
		eventRetryDelay,
		processErr,
	)

	if err := msg.NakWithDelay(eventRetryDelay); err != nil {
		log.Printf(
			"failed to schedule NATS event redelivery stream=%s sequence=%d: %v",
			metadata.Stream,
			metadata.Sequence.Stream,
			err,
		)
	}
}

func (c *Consumer) process(
	timeoutCtx context.Context,
	event *events.RepositoryEvent,
	payload []byte) error {
	c.resolvePipelineNamespace(event)

	namespace := event.Repository.Namespace
	graph, exists := c.dependencyGraphStore.Get(namespace)
	if !exists {
		return fmt.Errorf(
			"namespace %q does not have a dependency graph",
			namespace,
		)
	}

	if !graph.Contains(event.Repository) {
		return fmt.Errorf(
			"repository %q is not present in dependency graph",
			event.Repository,
		)
	}

	log.Printf(
		"queueing event; repository=%s pipeline=%s revision=%s",
		event.Repository,
		event.Pipeline,
		event.Revision,
	)

	return c.buildStateStore.Enqueue(
		timeoutCtx,
		event,
		payload,
		graph,
	)
}

func (c *Consumer) resolvePipelineNamespace(event *events.RepositoryEvent) {
	if event.Pipeline.Namespace == "" {
		event.Pipeline.Namespace = event.Repository.Namespace
	}
	// Needless to validate event.Pipeline.Namespace at this point because
	// ValidateEvent already requires event.Repository.Namespace to be non-empty.
}
