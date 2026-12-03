package events

import (
	"testing"

	"github.com/nguiland/platform-apps-git-event-listener/internal/k8s"
)

func TestValidateEvent_RequiredFieldsArePresent_ReturnNoError(t *testing.T) {
	event := &RepositoryEvent{}
	event.Repository.Namespace = "team-a"
	event.Repository.Name = "application"
	event.Revision = "main@sha1:abc123"
	event.Pipeline = &k8s.Resource{
		Name: "build",
	}
	event.EventListenerAddress = "http://el-sample.cicd.svc.cluster.local:8080/"

	if _, err := ValidateEvent(event); err != nil {
		t.Fatalf("ValidateEvent() error = %v", err)
	}
}

func TestValidateEvent_PipelineNamespaceHasSurroundingWhitespace_TrimIt(t *testing.T) {
	event := &RepositoryEvent{}
	event.Repository.Namespace = "team-a"
	event.Repository.Name = "application"
	event.Revision = "main@sha1:abc123"
	event.Pipeline = &k8s.Resource{
		Name:      "build",
		Namespace: " cicd ",
	}
	event.EventListenerAddress = "http://el-sample.cicd.svc.cluster.local:8080/"

	if _, err := ValidateEvent(event); err != nil {
		t.Fatalf("ValidateEvent() error = %v", err)
	}
	if event.Pipeline.Namespace != "cicd" {
		t.Errorf("PipelineNamespace = %q, want cicd", event.Pipeline.Namespace)
	}
}

func TestValidateEvent_RequiredFieldIsInvalid_ReturnError(t *testing.T) {
	tests := []struct {
		name       string
		invalidate func(*RepositoryEvent)
		wantError  string
	}{
		{
			name: "RepositoryNamespaceIsBlank",
			invalidate: func(event *RepositoryEvent) {
				event.Repository.Namespace = " \t"
			},
			wantError: "missing repository.namespace",
		},
		{
			name: "RepositoryNameIsBlank",
			invalidate: func(event *RepositoryEvent) {
				event.Repository.Name = " \t"
			},
			wantError: "missing repository.name",
		},
		{
			name: "RevisionIsBlank",
			invalidate: func(event *RepositoryEvent) {
				event.Revision = " \t"
			},
			wantError: "missing revision",
		},
		{
			name: "PipelineIsNil",
			invalidate: func(event *RepositoryEvent) {
				event.Pipeline = nil
			},
			wantError: "missing pipeline",
		},
		{
			name: "PipelineNameIsBlank",
			invalidate: func(event *RepositoryEvent) {
				event.Pipeline = &k8s.Resource{Name: " \t"}
			},
			wantError: "missing pipeline.name",
		},
		{
			name: "EventListenerAddressIsBlank",
			invalidate: func(event *RepositoryEvent) {
				event.EventListenerAddress = " \t"
			},
			wantError: "missing eventListenerAddress",
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			event := validFluxEvent()
			test.invalidate(event)

			_, err := ValidateEvent(event)
			if err == nil || err.Error() != test.wantError {
				t.Fatalf("ValidateEvent() error = %v, want %q", err, test.wantError)
			}
		})
	}
}

func validFluxEvent() *RepositoryEvent {
	event := &RepositoryEvent{}
	event.Repository.Namespace = "team-a"
	event.Repository.Name = "application"
	event.Revision = "main@sha1:abc123"
	event.Pipeline = &k8s.Resource{
		Name: "build",
	}
	event.EventListenerAddress = "http://el-sample.cicd.svc.cluster.local:8080/"

	return event
}
