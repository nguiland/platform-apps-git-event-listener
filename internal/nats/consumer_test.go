package nats

import (
	"context"
	"errors"
	"testing"
	"time"

	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nguiland/platform-apps-git-event-listener/internal/events"
	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
)

func TestResolvePipelineNamespace_PipelineNamespaceIsMissing_UseRepositoryNamespace(t *testing.T) {
	assertPipelineNamespaceResolution(t, "apps", "", "apps")
}

func TestResolvePipelineNamespace_PipelineNamespaceIsPresent_UsePipelineNamespace(t *testing.T) {
	assertPipelineNamespaceResolution(t, "apps", "cicd", "cicd")
}

func assertPipelineNamespaceResolution(
	t *testing.T,
	repositoryNamespace string,
	pipelineNamespace string,
	wantNamespace string,
) {
	t.Helper()

	consumer := &Consumer{}
	event := &events.RepositoryEvent{}
	event.Repository.Namespace = repositoryNamespace
	event.Pipeline = &k8s.Resource{
		Namespace: pipelineNamespace,
	}

	consumer.resolvePipelineNamespace(event)

	if event.Pipeline.Namespace != wantNamespace {
		t.Errorf("PipelineNamespace = %q, want %q", event.Pipeline.Namespace, wantNamespace)
	}
}

func TestHandleProcessingFailure_DeliveryCountIsBelowMaximum_NakWithDelay(t *testing.T) {
	consumer := &Consumer{}
	msg := &fakeJetStreamMsg{}
	metadata := &jetstream.MsgMetadata{
		NumDelivered: maxEventDeliveries - 1,
	}

	consumer.handleProcessingFailure(
		msg,
		metadata,
		errors.New("temporary failure"),
	)

	if msg.nakCalls != 1 {
		t.Errorf("NakWithDelay calls = %d, want 1", msg.nakCalls)
	}
	if msg.nakDelay != eventRetryDelay {
		t.Errorf("NakWithDelay delay = %s, want %s", msg.nakDelay, eventRetryDelay)
	}
	if msg.termCalls != 0 {
		t.Errorf("Term calls = %d, want 0", msg.termCalls)
	}
}

func TestHandleProcessingFailure_MaxDeliveriesIsReached_TermMessage(t *testing.T) {
	consumer := &Consumer{}
	msg := &fakeJetStreamMsg{}
	metadata := &jetstream.MsgMetadata{
		NumDelivered: maxEventDeliveries,
	}

	consumer.handleProcessingFailure(
		msg,
		metadata,
		errors.New("permanent failure"),
	)

	if msg.termCalls != 1 {
		t.Errorf("Term calls = %d, want 1", msg.termCalls)
	}
	if msg.nakCalls != 0 {
		t.Errorf("NakWithDelay calls = %d, want 0", msg.nakCalls)
	}
}

type fakeJetStreamMsg struct {
	nakCalls  int
	nakDelay  time.Duration
	termCalls int
}

func (*fakeJetStreamMsg) Metadata() (*jetstream.MsgMetadata, error) {
	return nil, nil
}

func (*fakeJetStreamMsg) Data() []byte {
	return nil
}

func (*fakeJetStreamMsg) Headers() natsgo.Header {
	return nil
}

func (*fakeJetStreamMsg) Subject() string {
	return ""
}

func (*fakeJetStreamMsg) Reply() string {
	return ""
}

func (*fakeJetStreamMsg) Ack() error {
	return nil
}

func (*fakeJetStreamMsg) DoubleAck(context.Context) error {
	return nil
}

func (*fakeJetStreamMsg) Nak() error {
	return nil
}

func (m *fakeJetStreamMsg) NakWithDelay(delay time.Duration) error {
	m.nakCalls++
	m.nakDelay = delay

	return nil
}

func (*fakeJetStreamMsg) InProgress() error {
	return nil
}

func (m *fakeJetStreamMsg) Term() error {
	m.termCalls++

	return nil
}

func (*fakeJetStreamMsg) TermWithReason(string) error {
	return nil
}
