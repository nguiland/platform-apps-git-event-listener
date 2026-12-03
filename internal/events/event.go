package events

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
)

const PipelineRunNameHeader = "X-Tekton-PipelineRun-Name"

type RepositoryEvent struct {
	Repository           k8s.Resource
	Revision             string
	Pipeline             *k8s.Resource
	EventListenerAddress string
	Message              string
}

func ParseEventPayload(payload []byte) (*RepositoryEvent, error) {
	const maxBodySize = 1 << 20

	if len(payload) > maxBodySize {
		return nil, errors.New("event payload too large")
	}

	var event RepositoryEvent

	if err := json.Unmarshal(payload, &event); err != nil {
		return nil, errors.New("invalid JSON")
	}

	return &event, nil
}

func ValidateEvent(event *RepositoryEvent) (*RepositoryEvent, error) {
	event.Repository.Namespace = strings.TrimSpace(event.Repository.Namespace)
	if event.Repository.Namespace == "" {
		return nil, errors.New("missing repository.namespace")
	}

	event.Repository.Name = strings.TrimSpace(event.Repository.Name)
	if event.Repository.Name == "" {
		return nil, errors.New("missing repository.name")
	}

	event.Revision = strings.TrimSpace(event.Revision)
	if event.Revision == "" {
		return nil, errors.New("missing revision")
	}

	if event.Pipeline == nil {
		return nil, errors.New("missing pipeline")
	}

	event.Pipeline.Name = strings.TrimSpace(event.Pipeline.Name)
	if event.Pipeline.Name == "" {
		return nil, errors.New("missing pipeline.name")
	}

	event.Pipeline.Namespace = strings.TrimSpace(event.Pipeline.Namespace)

	event.EventListenerAddress = strings.TrimSpace(event.EventListenerAddress)
	if event.EventListenerAddress == "" {
		return nil, errors.New("missing eventListenerAddress")
	}

	return event, nil
}

func ForwardEvent(
	ctx context.Context,
	client *http.Client,
	address string,
	payload []byte,
	pipelineRunName string,
) error {
	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodPost,
		address,
		bytes.NewReader(payload),
	)
	if err != nil {
		return fmt.Errorf("failed to create EventListener request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(PipelineRunNameHeader, pipelineRunName)

	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("EventListener request failed: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))

		return fmt.Errorf(
			"EventListener returned HTTP %d: %s",
			resp.StatusCode,
			strings.TrimSpace(string(body)),
		)
	}

	return nil
}

func (e *RepositoryEvent) UnmarshalJSON(data []byte) error {
	type event struct {
		InvolvedObject struct {
			Kind      string `json:"kind"`
			Namespace string `json:"namespace"`
			Name      string `json:"name"`
		} `json:"involvedObject"`

		Metadata struct {
			Revision             string  `json:"revision"`
			PipelineName         *string `json:"pipelineName"`
			PipelineNamespace    string  `json:"pipelineNamespace"`
			EventListenerAddress string  `json:"eventListenerAddress"`
		} `json:"metadata"`

		Message string `json:"message"`
	}

	var value event

	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}

	if value.InvolvedObject.Kind != "GitRepository" {
		return errors.New("unsupported event kind")
	}

	e.Repository = k8s.NewResource(value.InvolvedObject.Namespace, value.InvolvedObject.Name)
	e.Revision = value.Metadata.Revision
	e.EventListenerAddress = value.Metadata.EventListenerAddress
	if value.Metadata.PipelineName != nil {
		e.Pipeline = &k8s.Resource{
			Name:      *value.Metadata.PipelineName,
			Namespace: value.Metadata.PipelineNamespace,
		}
	}
	e.Message = value.Message

	return nil
}

var _ json.Unmarshaler = &RepositoryEvent{}
